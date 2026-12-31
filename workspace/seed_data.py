#!/usr/bin/env python3
"""Deterministic synthetic waybill & scanner stream generator (seed=18564).

Generates exact:
- 12,000 unique synthetic waybills across 3-tier hubs (HUB-SH -> HUB-SZ -> HUB-LAX), waves W01..W23
- 36,000 deterministic raw scan event packets (including scanner-jitter duplicate SCAN_IN packets,
  out-of-order arrivals, cross-midnight late backfill shards, tampered payload conflict probes,
  and SCAN_VOID pallet deductions)
- Exact pinned public verification cases:
  * Case 1 (`WB-9551-A` in `HUB-SH` wave `W22`): 4 pallets x 600 kg = 2400 kg @ 22:05Z (seq=101),
    duplicate resend seq=101 @ 22:18Z, SCAN_VOID 1 pallet (600 kg, target_seq=101, seq=102) @ 22:41Z,
    plus tampered conflict probe seq=101 (9999 kg) -> clean net = 3 pallets, 1800 kg.
  * Case 2 (`HUB-SH` wave `W23`, fleet `TRK-07, TRK-08, TRK-09` @ 5000 kg each):
    - Boundary full load on `TRK-07`: `WB-9551-T07A` (3000 kg) + `WB-9551-T07B` (2000 kg) = 5000 kg.
    - Real-time `rev_001` (<= 23:50Z): `WB-9551-B` (2100 kg) + `WB-9551-C` (1900 kg) = 4000 kg on `TRK-08`.
    - Cross-midnight late backfill @ 00:12Z next day (event_ts 23:55Z): `WB-9551-D` (1400 kg) ->
      atomic `rev_002`: `TRK-07=5000 kg`, `TRK-08=4000 kg`, `TRK-09=1400 kg` (rem 3600 kg), B+C+D=5400 kg.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import sys
from pathlib import Path
from typing import Any

WORKSPACE_ROOT = Path(__file__).resolve().parent
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))

from common.db import DBConnection, apply_migrations, connect_db, reset_all_tables  # noqa: E402
from common.streams import StreamBroker  # noqa: E402
from dispatch_api.service import get_published_manifest  # noqa: E402
from ingest.consumer import ingest_batch  # noqa: E402
from pipeline.backfill import BACKFILL_STREAM_KEY, drain_backfill_stream  # noqa: E402
from pipeline.reducer import recompute_all_manifests  # noqa: E402

TOTAL_TARGET_WAYBILLS = 12000
TOTAL_TARGET_EVENTS = 36000
DEFAULT_SEED = 18564

HUB_ROUTES: tuple[tuple[str, str], ...] = (
    ("HUB-SH", "HUB-SH->HUB-SZ"),
    ("HUB-SZ", "HUB-SZ->HUB-LAX"),
    ("HUB-LAX", "HUB-LAX->DEST-NA"),
)


def generate_synthetic_dataset(seed: int = DEFAULT_SEED) -> tuple[list[tuple[Any, ...]], list[dict[str, Any]]]:
    """Deterministically generate fleet_trucks rows and exact 36,000 raw scan packets for 12,000 waybills."""
    rng = random.Random(seed)
    fleet_rows: list[tuple[Any, ...]] = []

    # 1. Register fleet trucks for waves W01..W21 across 3 hubs (plenty of 5000 kg trucks per wave)
    for hub_id, route_code in HUB_ROUTES:
        for hour in range(1, 22):
            wave_id = f"W{hour:02d}"
            for t_idx in range(1, 65):
                fleet_rows.append(
                    (
                        hub_id,
                        wave_id,
                        t_idx,
                        f"TRK-{hub_id[-2:]}-{wave_id}-{t_idx:02d}",
                        route_code,
                        5000,
                    )
                )

    # Register pinned HUB-SH W22 & W23 fleets
    for t_idx in range(1, 7):
        fleet_rows.append(("HUB-SH", "W22", t_idx, f"TRK-0{t_idx}", "HUB-SH->HUB-SZ", 5000))
    fleet_rows.append(("HUB-SH", "W23", 7, "TRK-07", "HUB-SH->HUB-SZ", 5000))
    fleet_rows.append(("HUB-SH", "W23", 8, "TRK-08", "HUB-SH->HUB-SZ", 5000))
    fleet_rows.append(("HUB-SH", "W23", 9, "TRK-09", "HUB-SH->HUB-SZ", 5000))

    packets: list[dict[str, Any]] = []

    def _add_pkt(
        *,
        stream_source: str,
        window_id: str,
        batch_token: str,
        waybill_id: str,
        scan_seq: int,
        event_type: str,
        target_seq: int | None,
        hub_id: str,
        wave_hint: str,
        route_code: str,
        pallet_count: int,
        weight_kg: int,
        event_ts: str,
        ingest_ts: str,
    ) -> None:
        packets.append(
            {
                "packet_seq": len(packets) + 1,
                "stream_source": stream_source,
                "window_id": window_id,
                "batch_token": batch_token,
                "waybill_id": waybill_id,
                "scan_seq": scan_seq,
                "event_type": event_type,
                "target_seq": target_seq,
                "hub_id": hub_id,
                "wave_hint": wave_hint,
                "route_code": route_code,
                "pallet_count": pallet_count,
                "weight_kg": weight_kg,
                "event_ts": event_ts,
                "ingest_ts": ingest_ts,
            }
        )

    # 2. Pinned Public Case 1: WB-9551-A in HUB-SH W22 (4 events: SCAN_IN, duplicate SCAN_IN, tampered conflict, SCAN_VOID)
    _add_pkt(
        stream_source="realtime",
        window_id="WIN-20261230-W22",
        batch_token="RT-W22-001",
        waybill_id="WB-9551-A",
        scan_seq=101,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W22",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=4,
        weight_kg=2400,
        event_ts="2026-12-30T22:05:00Z",
        ingest_ts="2026-12-30T22:05:02Z",
    )
    _add_pkt(
        stream_source="realtime",
        window_id="WIN-20261230-W22",
        batch_token="RT-W22-001",
        waybill_id="WB-9551-A",
        scan_seq=101,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W22",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=4,
        weight_kg=2400,
        event_ts="2026-12-30T22:05:00Z",
        ingest_ts="2026-12-30T22:18:00Z",
    )
    # Tampered conflicting payload with same (WB-9551-A, 101, SCAN_IN) key -> must be quarantined!
    _add_pkt(
        stream_source="realtime",
        window_id="WIN-20261230-W22",
        batch_token="RT-W22-001",
        waybill_id="WB-9551-A",
        scan_seq=101,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W22",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=9,
        weight_kg=9999,
        event_ts="2026-12-30T22:05:00Z",
        ingest_ts="2026-12-30T22:25:00Z",
    )
    _add_pkt(
        stream_source="realtime",
        window_id="WIN-20261230-W22",
        batch_token="RT-W22-001",
        waybill_id="WB-9551-A",
        scan_seq=102,
        event_type="SCAN_VOID",
        target_seq=101,
        hub_id="HUB-SH",
        wave_hint="W22",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=1,
        weight_kg=600,
        event_ts="2026-12-30T22:41:00Z",
        ingest_ts="2026-12-30T22:41:03Z",
    )

    # 3. Pinned Public Case 2: HUB-SH W23 (5 waybills: T07A, T07B on TRK-07=5000kg; B, C on TRK-08=4000kg; late D -> TRK-09=1400kg)
    _add_pkt(
        stream_source="realtime",
        window_id="WIN-20261230-W23",
        batch_token="RT-W23-001",
        waybill_id="WB-9551-T07A",
        scan_seq=201,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W23",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=3,
        weight_kg=3000,
        event_ts="2026-12-30T23:10:00Z",
        ingest_ts="2026-12-30T23:10:01Z",
    )
    _add_pkt(
        stream_source="realtime",
        window_id="WIN-20261230-W23",
        batch_token="RT-W23-001",
        waybill_id="WB-9551-T07B",
        scan_seq=202,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W23",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=2,
        weight_kg=2000,
        event_ts="2026-12-30T23:15:00Z",
        ingest_ts="2026-12-30T23:15:02Z",
    )
    _add_pkt(
        stream_source="realtime",
        window_id="WIN-20261230-W23",
        batch_token="RT-W23-001",
        waybill_id="WB-9551-B",
        scan_seq=203,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W23",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=3,
        weight_kg=2100,
        event_ts="2026-12-30T23:45:00Z",
        ingest_ts="2026-12-30T23:45:02Z",
    )
    _add_pkt(
        stream_source="realtime",
        window_id="WIN-20261230-W23",
        batch_token="RT-W23-001",
        waybill_id="WB-9551-C",
        scan_seq=204,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W23",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=3,
        weight_kg=1900,
        event_ts="2026-12-30T23:50:00Z",
        ingest_ts="2026-12-30T23:50:01Z",
    )
    # Cross-midnight late backfill shard for WB-9551-D + duplicate replay of WB-9551-B to test unified real-time/backfill dedup!
    _add_pkt(
        stream_source="backfill",
        window_id="WIN-20261230-W23",
        batch_token="BF-W23-LATE-001",
        waybill_id="WB-9551-B",
        scan_seq=203,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W23",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=3,
        weight_kg=2100,
        event_ts="2026-12-30T23:45:00Z",
        ingest_ts="2026-12-31T00:12:00Z",
    )
    _add_pkt(
        stream_source="backfill",
        window_id="WIN-20261230-W23",
        batch_token="BF-W23-LATE-001",
        waybill_id="WB-9551-D",
        scan_seq=205,
        event_type="SCAN_IN",
        target_seq=None,
        hub_id="HUB-SH",
        wave_hint="W23",
        route_code="HUB-SH->HUB-SZ",
        pallet_count=2,
        weight_kg=1400,
        event_ts="2026-12-30T23:55:00Z",
        ingest_ts="2026-12-31T00:12:00Z",
    )

    # Already created 6 pinned waybills & 10 packets above.
    # Remaining: 11,994 waybills across W01..W21 and 35,990 packets -> exact 12,000 waybills & 36,000 events!
    remaining_waybills = TOTAL_TARGET_WAYBILLS - 6
    remaining_events_budget = TOTAL_TARGET_EVENTS - len(packets)
    # 3 events per waybill across 11,994 waybills = 35,982, plus a 4th retry event on the first 8 waybills = 35,990!
    four_event_count = remaining_events_budget - (3 * remaining_waybills)

    for idx in range(remaining_waybills):
        wb_id = f"WB-18564-{idx + 1:05d}"
        hub_id, route_code = HUB_ROUTES[idx % len(HUB_ROUTES)]
        hour = (idx % 21) + 1
        wave_id = f"W{hour:02d}"
        minute = (idx * 7) % 55
        second = (idx * 13) % 60
        pallets = rng.randint(2, 5)
        unit_kg = rng.choice((150, 200, 250, 300))
        weight_kg = pallets * unit_kg
        ev_ts = f"2026-12-30T{hour:02d}:{minute:02d}:{second:02d}Z"
        ing_ts = f"2026-12-30T{hour:02d}:{minute:02d}:{(second + 2) % 60:02d}Z"

        is_late_backfill = (idx % 40 == 0)
        src = "backfill" if is_late_backfill else "realtime"
        btok = f"BF-{wave_id}-{idx // 400:03d}" if is_late_backfill else f"RT-{wave_id}-001"
        actual_ing_ts = "2026-12-31T00:15:00Z" if is_late_backfill else ing_ts

        # Primary SCAN_IN
        _add_pkt(
            stream_source=src,
            window_id=f"WIN-20261230-{wave_id}",
            batch_token=btok,
            waybill_id=wb_id,
            scan_seq=1,
            event_type="SCAN_IN",
            target_seq=None,
            hub_id=hub_id,
            wave_hint=wave_id,
            route_code=route_code,
            pallet_count=pallets,
            weight_kg=weight_kg,
            event_ts=ev_ts,
            ingest_ts=actual_ing_ts,
        )

        # Second event: scanner-jitter duplicate resend of scan_seq=1
        dup_ing_ts = f"2026-12-30T{hour:02d}:{min(59, minute + 2):02d}:{second:02d}Z"
        _add_pkt(
            stream_source="realtime",
            window_id=f"WIN-20261230-{wave_id}",
            batch_token=f"RT-{wave_id}-001",
            waybill_id=wb_id,
            scan_seq=1,
            event_type="SCAN_IN",
            target_seq=None,
            hub_id=hub_id,
            wave_hint=wave_id,
            route_code=route_code,
            pallet_count=pallets,
            weight_kg=weight_kg,
            event_ts=ev_ts,
            ingest_ts=dup_ing_ts,
        )

        # Third event: partial SCAN_VOID (1 pallet), conflicting payload quarantine probe, or duplicate resend
        if idx % 5 == 0:
            void_ts = f"2026-12-30T{hour:02d}:{min(59, minute + 4):02d}:{second:02d}Z"
            _add_pkt(
                stream_source="realtime",
                window_id=f"WIN-20261230-{wave_id}",
                batch_token=f"RT-{wave_id}-001",
                waybill_id=wb_id,
                scan_seq=2,
                event_type="SCAN_VOID",
                target_seq=1,
                hub_id=hub_id,
                wave_hint=wave_id,
                route_code=route_code,
                pallet_count=1,
                weight_kg=unit_kg,
                event_ts=void_ts,
                ingest_ts=void_ts,
            )
        elif idx % 17 == 0:
            _add_pkt(
                stream_source="realtime",
                window_id=f"WIN-20261230-{wave_id}",
                batch_token=f"RT-{wave_id}-001",
                waybill_id=wb_id,
                scan_seq=1,
                event_type="SCAN_IN",
                target_seq=None,
                hub_id=hub_id,
                wave_hint=wave_id,
                route_code=route_code,
                pallet_count=pallets + 3,
                weight_kg=weight_kg + 999,
                event_ts=ev_ts,
                ingest_ts=dup_ing_ts,
            )
        else:
            _add_pkt(
                stream_source="realtime",
                window_id=f"WIN-20261230-{wave_id}",
                batch_token=f"RT-{wave_id}-001",
                waybill_id=wb_id,
                scan_seq=1,
                event_type="SCAN_IN",
                target_seq=None,
                hub_id=hub_id,
                wave_hint=wave_id,
                route_code=route_code,
                pallet_count=pallets,
                weight_kg=weight_kg,
                event_ts=ev_ts,
                ingest_ts=dup_ing_ts,
            )

        if idx < four_event_count:
            _add_pkt(
                stream_source="realtime",
                window_id=f"WIN-20261230-{wave_id}",
                batch_token=f"RT-{wave_id}-001",
                waybill_id=wb_id,
                scan_seq=1,
                event_type="SCAN_IN",
                target_seq=None,
                hub_id=hub_id,
                wave_hint=wave_id,
                route_code=route_code,
                pallet_count=pallets,
                weight_kg=weight_kg,
                event_ts=ev_ts,
                ingest_ts=dup_ing_ts,
            )

    assert len(packets) == TOTAL_TARGET_EVENTS, f"Expected {TOTAL_TARGET_EVENTS} events, got {len(packets)}"
    unique_wbs = {p["waybill_id"] for p in packets}
    assert len(unique_wbs) == TOTAL_TARGET_WAYBILLS, f"Expected {TOTAL_TARGET_WAYBILLS} waybills, got {len(unique_wbs)}"
    return fleet_rows, packets


def compute_dataset_sha256(packets: list[dict[str, Any]]) -> str:
    h = hashlib.sha256()
    for p in packets:
        h.update(json.dumps(p, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def seed_and_run_pipeline(
    conn: DBConnection,
    broker: StreamBroker,
    *,
    seed: int = DEFAULT_SEED,
    include_backfill: bool = True,
) -> dict[str, Any]:
    """Reset DB & Stream, load 12,000 waybills / 36,000 packets, run real-time ingest + backfill."""
    apply_migrations(conn, WORKSPACE_ROOT / "migrations")
    reset_all_tables(conn)
    broker.reset_stream(BACKFILL_STREAM_KEY)

    fleet_rows, packets = generate_synthetic_dataset(seed=seed)
    dataset_sha = compute_dataset_sha256(packets)

    with conn.transaction():
        conn.executemany(
            "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            fleet_rows,
        )
        conn.executemany(
            "INSERT INTO inbound_packet_tape ("
            "packet_seq, stream_source, window_id, batch_token, waybill_id, scan_seq, event_type, "
            "target_seq, hub_id, wave_hint, route_code, pallet_count, weight_kg, event_ts, ingest_ts"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (
                    p["packet_seq"],
                    p["stream_source"],
                    p["window_id"],
                    p["batch_token"],
                    p["waybill_id"],
                    p["scan_seq"],
                    p["event_type"],
                    p["target_seq"],
                    p["hub_id"],
                    p["wave_hint"],
                    p["route_code"],
                    p["pallet_count"],
                    p["weight_kg"],
                    p["event_ts"],
                    p["ingest_ts"],
                )
                for p in packets
            ],
        )

    realtime_packets = [p for p in packets if p["stream_source"] == "realtime"]
    backfill_packets = [p for p in packets if p["stream_source"] == "backfill"]

    rt_stats = ingest_batch(conn, realtime_packets)
    recompute_all_manifests(conn)

    # Group backfill packets into deterministic shards by (window_id, batch_token) and push to StreamBroker
    shards_by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for bp in backfill_packets:
        shards_by_key.setdefault((str(bp["window_id"]), str(bp["batch_token"])), []).append(bp)

    for (win_id, btok), evs in sorted(shards_by_key.items()):
        broker.xadd(
            BACKFILL_STREAM_KEY,
            {
                "window_id": win_id,
                "batch_token": btok,
                "events": evs,
            },
        )

    bf_results: list[dict[str, Any]] = []
    if include_backfill:
        bf_results = drain_backfill_stream(conn, broker, max_batches=len(shards_by_key) + 10)

    return {
        "seed": seed,
        "total_waybills": TOTAL_TARGET_WAYBILLS,
        "total_scan_packets": TOTAL_TARGET_EVENTS,
        "realtime_packets": len(realtime_packets),
        "backfill_packets": len(backfill_packets),
        "backfill_shards_queued": len(shards_by_key),
        "backfill_shards_drained": len(bf_results),
        "realtime_ingest_stats": rt_stats,
        "canonical_seed_sha256": dataset_sha,
    }


def write_s0_snapshot(conn: DBConnection, s0_dir: Path, seed_summary: dict[str, Any]) -> None:
    s0_dir.mkdir(parents=True, exist_ok=True)
    w22 = get_published_manifest(conn, "HUB-SH", "W22")
    w23 = get_published_manifest(conn, "HUB-SH", "W23")
    s0_payload = {
        "snapshot_id": "S0_BROKEN_BASELINE",
        "seed": seed_summary["seed"],
        "canonical_seed_sha256": seed_summary["canonical_seed_sha256"],
        "total_waybills": seed_summary["total_waybills"],
        "total_scan_packets": seed_summary["total_scan_packets"],
        "hub_sh_w22": w22,
        "hub_sh_w23": w23,
    }
    (s0_dir / "s0_corrupted_manifest.json").write_text(
        json.dumps(s0_payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Seed synthetic logistics dispatch dataset (seed=18564)")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--skip-backfill", action="store_true", help="Leave backfill shards queued in stream without draining")
    parser.add_argument("--write-s0", action="store_true", help="Materialize initial S0 snapshot JSON under workspace/S0/")
    args = parser.parse_args()

    db_url = os.environ.get("DATABASE_URL")
    with connect_db(db_url) as conn:
        broker = StreamBroker(db_url=db_url)
        summary = seed_and_run_pipeline(
            conn,
            broker,
            seed=args.seed,
            include_backfill=not args.skip_backfill,
        )
        if args.write_s0:
            write_s0_snapshot(conn, WORKSPACE_ROOT / "S0", summary)

    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
