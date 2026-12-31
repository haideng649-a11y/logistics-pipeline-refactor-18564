"""Reference event-time wave reducer, whole-waybill 5000 kg First-Fit allocator,
and atomic candidate manifest revision + pointer publisher.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from common.db import (
    ConservationInvariantError,
    DBConnection,
    OversizedWaybillError,
    utc_now_iso,
)
from dispatch_api.schemas import compute_wave_digest

DEFAULT_TRUCK_CAPACITY_KG = 5000


def derive_wave_id(event_ts_iso: str) -> str:
    """Derive wave W00..W23 strictly from UTC event_ts (never processing ingest_ts)."""
    if len(event_ts_iso) < 13 or event_ts_iso[10] != "T":
        raise ValueError(f"Invalid ISO-8601 event_ts: {event_ts_iso!r}")
    hour = int(event_ts_iso[11:13])
    if hour < 0 or hour > 23:
        raise ValueError(f"Hour out of range in event_ts: {event_ts_iso!r}")
    return f"W{hour:02d}"


def reduce_hub_events_by_wave(
    raw_rows: Sequence[Mapping[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Reduce raw immutable ledger rows for one hub into net-positive waybills grouped by event-time wave."""
    by_waybill: dict[str, list[Mapping[str, Any]]] = {}
    for row in raw_rows:
        by_waybill.setdefault(str(row["waybill_id"]), []).append(row)

    waves: dict[str, list[dict[str, Any]]] = {}

    for wb_id, evs in by_waybill.items():
        scan_ins: dict[int, dict[str, Any]] = {}
        voids: list[Mapping[str, Any]] = []

        ordered_evs = sorted(evs, key=lambda r: (str(r["event_ts"]), int(r["scan_seq"])))
        for ev in ordered_evs:
            etype = str(ev["event_type"])
            seq = int(ev["scan_seq"])
            if etype == "SCAN_IN":
                scan_ins[seq] = {
                    "pallets": int(ev["pallet_count"]),
                    "weight_kg": int(ev["weight_kg"]),
                    "voided_pallets": 0,
                    "voided_weight_kg": 0,
                    "event_ts": str(ev["event_ts"]),
                    "route_code": str(ev["route_code"]),
                }
            elif etype == "SCAN_VOID":
                voids.append(ev)

        if not scan_ins:
            # Orphan SCAN_VOID without any SCAN_IN produces zero net cargo
            continue

        for void_ev in voids:
            t_raw = void_ev.get("target_seq")
            if t_raw is None:
                continue
            t_seq = int(t_raw)
            if t_seq not in scan_ins:
                continue
            target_entry = scan_ins[t_seq]
            avail_pallets = target_entry["pallets"] - target_entry["voided_pallets"]
            avail_weight = target_entry["weight_kg"] - target_entry["voided_weight_kg"]
            deduct_pallets = min(avail_pallets, int(void_ev["pallet_count"]))
            deduct_weight = min(avail_weight, int(void_ev["weight_kg"]))
            target_entry["voided_pallets"] += max(0, deduct_pallets)
            target_entry["voided_weight_kg"] += max(0, deduct_weight)

        net_pallets = sum(s["pallets"] - s["voided_pallets"] for s in scan_ins.values())
        net_weight_kg = sum(s["weight_kg"] - s["voided_weight_kg"] for s in scan_ins.values())
        if net_weight_kg <= 0 or net_pallets <= 0:
            continue

        earliest_in = min(scan_ins.values(), key=lambda s: s["event_ts"])
        first_event_ts = str(earliest_in["event_ts"])
        wave_id = derive_wave_id(first_event_ts)

        waves.setdefault(wave_id, []).append(
            {
                "waybill_id": wb_id,
                "route_code": str(earliest_in["route_code"]),
                "net_pallets": net_pallets,
                "net_weight_kg": net_weight_kg,
                "first_event_ts": first_event_ts,
            }
        )

    for wlist in waves.values():
        wlist.sort(key=lambda x: (x["first_event_ts"], x["waybill_id"]))

    return waves


def allocate_whole_waybills_to_trucks(
    waybills: Sequence[Mapping[str, Any]],
    fleet: Sequence[Mapping[str, Any]],
    *,
    default_route_code: str = "HUB-SH->HUB-SZ",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Deterministic First-Fit whole-waybill truck allocation enforcing <= capacity_kg (5000 kg boundary)."""
    trucks_state: list[dict[str, Any]] = [
        {
            "truck_seq": int(t["truck_seq"]),
            "truck_id": str(t["truck_id"]),
            "route_code": str(t["route_code"]),
            "capacity_kg": int(t["capacity_kg"]),
            "loaded_pallets": 0,
            "loaded_weight_kg": 0,
            "remaining_capacity_kg": int(t["capacity_kg"]),
            "waybill_count": 0,
        }
        for t in sorted(fleet, key=lambda r: (int(r["truck_seq"]), str(r["truck_id"])))
    ]

    max_allowed_single = max(
        [t["capacity_kg"] for t in trucks_state] + [DEFAULT_TRUCK_CAPACITY_KG]
    )
    overflow_counter = 0
    assigned_items: list[dict[str, Any]] = []

    ordered_wbs = sorted(waybills, key=lambda w: (str(w["first_event_ts"]), str(w["waybill_id"])))
    for wb in ordered_wbs:
        w_kg = int(wb["net_weight_kg"])
        w_pal = int(wb["net_pallets"])
        if w_kg > max_allowed_single:
            raise OversizedWaybillError(
                f"Unsplittable waybill {wb['waybill_id']} ({w_kg} kg) exceeds max truck capacity ({max_allowed_single} kg)"
            )

        chosen: dict[str, Any] | None = None
        for trk in trucks_state:
            # Exact boundary `<=`: 5000 kg == 5000 kg fits cleanly without premature overflow
            if trk["loaded_weight_kg"] + w_kg <= trk["capacity_kg"]:
                chosen = trk
                break

        if chosen is None:
            if w_kg > DEFAULT_TRUCK_CAPACITY_KG:
                raise OversizedWaybillError(
                    f"Waybill {wb['waybill_id']} ({w_kg} kg) exceeds overflow truck capacity ({DEFAULT_TRUCK_CAPACITY_KG} kg)"
                )
            overflow_counter += 1
            chosen = {
                "truck_seq": 1000 + overflow_counter,
                "truck_id": f"TRK-OVF-{overflow_counter:02d}",
                "route_code": str(wb.get("route_code") or default_route_code),
                "capacity_kg": DEFAULT_TRUCK_CAPACITY_KG,
                "loaded_pallets": 0,
                "loaded_weight_kg": 0,
                "remaining_capacity_kg": DEFAULT_TRUCK_CAPACITY_KG,
                "waybill_count": 0,
            }
            trucks_state.append(chosen)

        chosen["loaded_pallets"] += w_pal
        chosen["loaded_weight_kg"] += w_kg
        chosen["remaining_capacity_kg"] = chosen["capacity_kg"] - chosen["loaded_weight_kg"]
        chosen["waybill_count"] += 1
        assigned_items.append(
            {
                "waybill_id": str(wb["waybill_id"]),
                "truck_id": chosen["truck_id"],
                "route_code": str(wb["route_code"]),
                "net_pallets": w_pal,
                "net_weight_kg": w_kg,
                "first_event_ts": str(wb["first_event_ts"]),
            }
        )

    # Verify conservation & whole-waybill unsplittable invariants before publishing
    unique_wb_ids = {item["waybill_id"] for item in assigned_items}
    if len(unique_wb_ids) != len(assigned_items):
        raise ConservationInvariantError("Whole-waybill unsplittable invariant violated: duplicate waybill assignment")

    truck_weight_sum = sum(t["loaded_weight_kg"] for t in trucks_state)
    waybill_weight_sum = sum(w["net_weight_kg"] for w in assigned_items)
    truck_pallet_sum = sum(t["loaded_pallets"] for t in trucks_state)
    waybill_pallet_sum = sum(w["net_pallets"] for w in assigned_items)

    if truck_weight_sum != waybill_weight_sum or truck_pallet_sum != waybill_pallet_sum:
        raise ConservationInvariantError(
            f"Weight/pallet conservation mismatch: trucks=({truck_weight_sum} kg, {truck_pallet_sum} pal) "
            f"vs waybills=({waybill_weight_sum} kg, {waybill_pallet_sum} pal)"
        )
    for t in trucks_state:
        if t["loaded_weight_kg"] > t["capacity_kg"] or t["remaining_capacity_kg"] < 0:
            raise ConservationInvariantError(
                f"Truck {t['truck_id']} overloaded: {t['loaded_weight_kg']} > {t['capacity_kg']}"
            )

    return trucks_state, assigned_items


def _publish_single_wave_snapshot_in_tx(
    conn: DBConnection,
    hub_id: str,
    wave_id: str,
    waybills_for_wave: Sequence[Mapping[str, Any]],
    fleet_for_wave: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    default_route = str(fleet_for_wave[0]["route_code"]) if fleet_for_wave else f"{hub_id}->DEST"
    trucks_state, assigned_items = allocate_whole_waybills_to_trucks(
        waybills_for_wave,
        fleet_for_wave,
        default_route_code=default_route,
    )
    digest = compute_wave_digest(hub_id, wave_id, trucks_state, assigned_items)
    total_pallets = sum(w["net_pallets"] for w in assigned_items)
    total_weight = sum(w["net_weight_kg"] for w in assigned_items)
    trucks_used = sum(1 for t in trucks_state if t["waybill_count"] > 0)

    lock_clause = " FOR UPDATE" if conn.backend == "postgres" else ""
    cur_ptr = conn.fetchone(
        f"SELECT active_rev, active_rev_num, digest_sha256 FROM active_manifest_pointer "
        f"WHERE hub_id = %s AND wave_id = %s{lock_clause}",
        (hub_id, wave_id),
    )
    if cur_ptr is not None and str(cur_ptr["digest_sha256"]) == digest:
        return {
            "hub_id": hub_id,
            "wave_id": wave_id,
            "manifest_rev": str(cur_ptr["active_rev"]),
            "total_waybills": len(assigned_items),
            "total_pallets": total_pallets,
            "total_weight_kg": total_weight,
            "digest_sha256": digest,
            "advanced": False,
        }

    max_row = conn.fetchone(
        "SELECT MAX(rev_num) AS max_rev FROM manifest_revisions WHERE hub_id = %s AND wave_id = %s",
        (hub_id, wave_id),
    )
    prev_num = int(max_row["max_rev"]) if max_row and max_row["max_rev"] is not None else 0
    next_num = prev_num + 1
    next_rev = f"rev_{next_num:03d}"
    now = utc_now_iso()

    conn.execute(
        "INSERT INTO manifest_revisions ("
        "hub_id, wave_id, manifest_rev, rev_num, total_waybills, total_pallets, "
        "total_weight_kg, total_trucks_used, digest_sha256, created_at_utc"
        ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            hub_id,
            wave_id,
            next_rev,
            next_num,
            len(assigned_items),
            total_pallets,
            total_weight,
            trucks_used,
            digest,
            now,
        ),
    )

    if trucks_state:
        conn.executemany(
            "INSERT INTO manifest_truck_assignments ("
            "hub_id, wave_id, manifest_rev, truck_seq, truck_id, route_code, capacity_kg, "
            "loaded_pallets, loaded_weight_kg, remaining_capacity_kg, waybill_count"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (
                    hub_id,
                    wave_id,
                    next_rev,
                    t["truck_seq"],
                    t["truck_id"],
                    t["route_code"],
                    t["capacity_kg"],
                    t["loaded_pallets"],
                    t["loaded_weight_kg"],
                    t["remaining_capacity_kg"],
                    t["waybill_count"],
                )
                for t in trucks_state
            ],
        )

    if assigned_items:
        conn.executemany(
            "INSERT INTO manifest_waybill_items ("
            "hub_id, wave_id, manifest_rev, waybill_id, truck_id, route_code, "
            "net_pallets, net_weight_kg, first_event_ts"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (
                    hub_id,
                    wave_id,
                    next_rev,
                    w["waybill_id"],
                    w["truck_id"],
                    w["route_code"],
                    w["net_pallets"],
                    w["net_weight_kg"],
                    w["first_event_ts"],
                )
                for w in assigned_items
            ],
        )

    conn.execute(
        "INSERT INTO active_manifest_pointer ("
        "hub_id, wave_id, active_rev, active_rev_num, digest_sha256, updated_at_utc"
        ") VALUES (%s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (hub_id, wave_id) DO UPDATE SET "
        "active_rev = EXCLUDED.active_rev, "
        "active_rev_num = EXCLUDED.active_rev_num, "
        "digest_sha256 = EXCLUDED.digest_sha256, "
        "updated_at_utc = EXCLUDED.updated_at_utc",
        (hub_id, wave_id, next_rev, next_num, digest, now),
    )

    return {
        "hub_id": hub_id,
        "wave_id": wave_id,
        "manifest_rev": next_rev,
        "total_waybills": len(assigned_items),
        "total_pallets": total_pallets,
        "total_weight_kg": total_weight,
        "digest_sha256": digest,
        "advanced": True,
    }


def recompute_wave_manifest(
    conn: DBConnection,
    hub_id: str,
    wave_id: str,
    *,
    simulate_step_delay_ms: int = 0,
) -> dict[str, Any]:
    """Atomically recompute and publish candidate manifest revision for (hub_id, wave_id) in one DB transaction."""
    import time

    with conn.transaction():
        if conn.backend == "postgres":
            conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"wave:{hub_id}:{wave_id}",))
        # Fetch all events for waybills belonging to this hub so cross-hour SCAN_VOIDs link accurately
        raw_rows = conn.fetchall(
            "SELECT waybill_id, scan_seq, event_type, target_seq, route_code, pallet_count, weight_kg, event_ts "
            "FROM raw_scan_events WHERE hub_id = %s",
            (hub_id,),
        )
        waves_map = reduce_hub_events_by_wave(raw_rows)
        waybills_for_wave = waves_map.get(wave_id, [])

        fleet = conn.fetchall(
            "SELECT truck_seq, truck_id, route_code, capacity_kg "
            "FROM fleet_trucks WHERE hub_id = %s AND wave_id = %s ORDER BY truck_seq ASC, truck_id ASC",
            (hub_id, wave_id),
        )
        if simulate_step_delay_ms > 0:
            # Delay occurs inside uncommitted candidate generation while readers remain safely isolated on old pointer
            time.sleep(simulate_step_delay_ms / 1000.0)

        return _publish_single_wave_snapshot_in_tx(conn, hub_id, wave_id, waybills_for_wave, fleet)


def recompute_all_manifests(conn: DBConnection) -> list[dict[str, Any]]:
    """Bulk atomic single-pass recomputation across all hubs and active waves."""
    results: list[dict[str, Any]] = []
    with conn.transaction():
        all_fleet = conn.fetchall(
            "SELECT hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg "
            "FROM fleet_trucks ORDER BY hub_id ASC, wave_id ASC, truck_seq ASC, truck_id ASC"
        )
        fleet_by_hw: dict[tuple[str, str], list[dict[str, Any]]] = {}
        hubs: set[str] = set()
        for f in all_fleet:
            h = str(f["hub_id"])
            w = str(f["wave_id"])
            hubs.add(h)
            fleet_by_hw.setdefault((h, w), []).append(f)

        event_hubs = conn.fetchall("SELECT DISTINCT hub_id FROM raw_scan_events")
        for eh in event_hubs:
            hubs.add(str(eh["hub_id"]))

        for hub_id in sorted(hubs):
            raw_rows = conn.fetchall(
                "SELECT waybill_id, scan_seq, event_type, target_seq, route_code, pallet_count, weight_kg, event_ts "
                "FROM raw_scan_events WHERE hub_id = %s",
                (hub_id,),
            )
            waves_map = reduce_hub_events_by_wave(raw_rows)
            target_waves = sorted(
                {w for (h, w) in fleet_by_hw if h == hub_id} | set(waves_map.keys())
            )
            for wave_id in target_waves:
                res = _publish_single_wave_snapshot_in_tx(
                    conn,
                    hub_id,
                    wave_id,
                    waves_map.get(wave_id, []),
                    fleet_by_hw.get((hub_id, wave_id), []),
                )
                results.append(res)

    return results
