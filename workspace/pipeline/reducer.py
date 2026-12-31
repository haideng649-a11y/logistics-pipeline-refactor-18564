"""Legacy wave reducer & truck allocator (contains intentional starter defects for refactoring).

Starter defects present in baseline workspace:
1. Ignores SCAN_VOID compensations and mixes ingest_ts processing time with event_ts.
2. Uses strict `< capacity_kg` check on boundary trucks (causing exact 5000 kg full load to overflow)
   and dumps remaining cargo onto the last registered truck even when it exceeds 5000 kg capacity.
3. Directly deletes and overwrites `rev_001` rows in-place across multiple transactions instead of
   publishing immutable candidate revisions and flipping `active_manifest_pointer` atomically.
"""

from __future__ import annotations

import time
from typing import Any

from common.db import DBConnection, utc_now_iso
from dispatch_api.schemas import compute_wave_digest

DEFAULT_TRUCK_CAPACITY_KG = 5000


def derive_wave_id(ts_iso: str) -> str:
    """Extract hourly wave code W00..W23 from ISO-8601 timestamp."""
    # Expects YYYY-MM-DDTHH:MM:SSZ
    hour_str = ts_iso[11:13]
    return f"W{hour_str}"


def recompute_wave_manifest(
    conn: DBConnection,
    hub_id: str,
    wave_id: str,
    *,
    simulate_step_delay_ms: int = 0,
) -> dict[str, Any]:
    """Recompute dispatch manifest for (hub_id, wave_id) — legacy non-atomic in-place overwrite."""
    # LEGACY DEFECT 1: filters by ingest_ts hour OR event_ts hour and ignores SCAN_VOID deductions
    rows = conn.fetchall(
        "SELECT waybill_id, scan_seq, event_type, target_seq, route_code, pallet_count, weight_kg, event_ts, ingest_ts "
        "FROM raw_scan_events WHERE hub_id = %s ORDER BY event_ts ASC, scan_seq ASC",
        (hub_id,),
    )

    waybill_map: dict[str, dict[str, Any]] = {}
    for r in rows:
        # Legacy mixes processing time and event time
        ev_wave = derive_wave_id(str(r["event_ts"]))
        ing_wave = derive_wave_id(str(r["ingest_ts"]))
        if ev_wave != wave_id and ing_wave != wave_id:
            continue
        if str(r["event_type"]) != "SCAN_IN":
            # Legacy bug: ignores SCAN_VOID deductions
            continue
        wb = str(r["waybill_id"])
        if wb not in waybill_map:
            waybill_map[wb] = {
                "waybill_id": wb,
                "route_code": str(r["route_code"]),
                "net_pallets": 0,
                "net_weight_kg": 0,
                "first_event_ts": str(r["event_ts"]),
            }
        waybill_map[wb]["net_pallets"] += int(r["pallet_count"])
        waybill_map[wb]["net_weight_kg"] += int(r["weight_kg"])

    ordered_waybills = sorted(
        (w for w in waybill_map.values() if w["net_weight_kg"] > 0),
        key=lambda x: (x["first_event_ts"], x["waybill_id"]),
    )

    fleet = conn.fetchall(
        "SELECT truck_seq, truck_id, route_code, capacity_kg "
        "FROM fleet_trucks WHERE hub_id = %s AND wave_id = %s ORDER BY truck_seq ASC, truck_id ASC",
        (hub_id, wave_id),
    )
    if not fleet:
        fleet = [
            {
                "truck_seq": 1,
                "truck_id": f"TRK-{wave_id}-01",
                "route_code": "HUB-SH->HUB-SZ->HUB-LAX",
                "capacity_kg": DEFAULT_TRUCK_CAPACITY_KG,
            }
        ]

    trucks_state = [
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
        for t in fleet
    ]

    assigned_items: list[dict[str, Any]] = []
    for wb_item in ordered_waybills:
        placed = False
        for trk in trucks_state:
            # LEGACY DEFECT 2: strict `<` causes exact 5000 kg full boundary load to overflow prematurely
            if trk["loaded_weight_kg"] + wb_item["net_weight_kg"] < trk["capacity_kg"]:
                trk["loaded_pallets"] += wb_item["net_pallets"]
                trk["loaded_weight_kg"] += wb_item["net_weight_kg"]
                trk["remaining_capacity_kg"] = trk["capacity_kg"] - trk["loaded_weight_kg"]
                trk["waybill_count"] += 1
                assigned_items.append({**wb_item, "truck_id": trk["truck_id"]})
                placed = True
                break
        if not placed:
            # LEGACY DEFECT 3: forces overflow cargo onto last truck, overloading it past 5000 kg!
            last_trk = trucks_state[-1]
            last_trk["loaded_pallets"] += wb_item["net_pallets"]
            last_trk["loaded_weight_kg"] += wb_item["net_weight_kg"]
            last_trk["remaining_capacity_kg"] = last_trk["capacity_kg"] - last_trk["loaded_weight_kg"]
            last_trk["waybill_count"] += 1
            assigned_items.append({**wb_item, "truck_id": last_trk["truck_id"]})

    # LEGACY DEFECT 4: non-atomic in-place DELETE + separate transactions exposing torn empty/half-written views!
    fixed_rev = "rev_001"
    with conn.transaction():
        conn.execute(
            "DELETE FROM manifest_waybill_items WHERE hub_id = %s AND wave_id = %s",
            (hub_id, wave_id),
        )
        conn.execute(
            "DELETE FROM manifest_truck_assignments WHERE hub_id = %s AND wave_id = %s",
            (hub_id, wave_id),
        )
        conn.execute(
            "DELETE FROM manifest_revisions WHERE hub_id = %s AND wave_id = %s",
            (hub_id, wave_id),
        )

    if simulate_step_delay_ms > 0:
        time.sleep(simulate_step_delay_ms / 1000.0)

    digest = compute_wave_digest(hub_id, wave_id, trucks_state, assigned_items)
    total_pallets = sum(w["net_pallets"] for w in assigned_items)
    total_weight = sum(w["net_weight_kg"] for w in assigned_items)
    trucks_used = sum(1 for t in trucks_state if t["waybill_count"] > 0)
    now = utc_now_iso()

    with conn.transaction():
        conn.execute(
            "INSERT INTO manifest_revisions ("
            "hub_id, wave_id, manifest_rev, rev_num, total_waybills, total_pallets, "
            "total_weight_kg, total_trucks_used, digest_sha256, created_at_utc"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                hub_id,
                wave_id,
                fixed_rev,
                1,
                len(assigned_items),
                total_pallets,
                total_weight,
                trucks_used,
                digest,
                now,
            ),
        )
        for trk in trucks_state:
            conn.execute(
                "INSERT INTO manifest_truck_assignments ("
                "hub_id, wave_id, manifest_rev, truck_seq, truck_id, route_code, capacity_kg, "
                "loaded_pallets, loaded_weight_kg, remaining_capacity_kg, waybill_count"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    hub_id,
                    wave_id,
                    fixed_rev,
                    trk["truck_seq"],
                    trk["truck_id"],
                    trk["route_code"],
                    trk["capacity_kg"],
                    trk["loaded_pallets"],
                    trk["loaded_weight_kg"],
                    trk["remaining_capacity_kg"],
                    trk["waybill_count"],
                ),
            )

    if simulate_step_delay_ms > 0:
        time.sleep(simulate_step_delay_ms / 1000.0)

    with conn.transaction():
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
                        fixed_rev,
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
            "DELETE FROM active_manifest_pointer WHERE hub_id = %s AND wave_id = %s",
            (hub_id, wave_id),
        )
        conn.execute(
            "INSERT INTO active_manifest_pointer ("
            "hub_id, wave_id, active_rev, active_rev_num, digest_sha256, updated_at_utc"
            ") VALUES (%s, %s, %s, %s, %s, %s)",
            (hub_id, wave_id, fixed_rev, 1, digest, now),
        )

    return {
        "hub_id": hub_id,
        "wave_id": wave_id,
        "manifest_rev": fixed_rev,
        "total_waybills": len(assigned_items),
        "total_pallets": total_pallets,
        "total_weight_kg": total_weight,
        "digest_sha256": digest,
    }


def recompute_all_manifests(conn: DBConnection) -> list[dict[str, Any]]:
    pairs = conn.fetchall(
        "SELECT DISTINCT hub_id, wave_id FROM fleet_trucks ORDER BY hub_id ASC, wave_id ASC"
    )
    results: list[dict[str, Any]] = []
    for p in pairs:
        results.append(recompute_wave_manifest(conn, str(p["hub_id"]), str(p["wave_id"])))
    return results
