"""E05 Black-Box Verification: Hidden Dynamic Randomized Generalization & verifier_ro Write Rejection."""

from __future__ import annotations

import os
import random
import unittest
from typing import Any

from tests._helpers import (
    StreamBroker,
    connect_db,
    connect_verifier_ro,
    derive_ground_truth_from_readonly_db,
    http_get_manifest,
    isolated_env,
    running_dispatch_http,
)

from ingest.consumer import ingest_batch  # noqa: E402
from pipeline.backfill import BACKFILL_STREAM_KEY, drain_backfill_stream  # noqa: E402
from pipeline.reducer import recompute_all_manifests  # noqa: E402


class TestE05HiddenRandomizedAndReadOnly(unittest.TestCase):
    def test_hidden_randomized_prefixes_weights_voids_and_late_overflow(self) -> None:
        """Dynamically generate unpredictable waybill prefixes & random cargo mixes at evaluation time,
        independently derive truth strictly via read-only verifier_ro SELECTs on raw_scan_events,
        and verify 1-to-1 match against GET /api/v1/dispatch/manifest (defeating WB-9551-* hardcoders).
        """
        entropy_seed = int.from_bytes(os.urandom(4), "big")
        trial_seeds = (entropy_seed, (entropy_seed ^ 0x5A5AA5A5) & 0xFFFFFFFF, 909551)

        for t_seed in trial_seeds:
            rng = random.Random(t_seed)
            prefix = f"WB-HID-{rng.randrange(0x10000, 0xFFFFF):05X}"
            hub_id = rng.choice(("HUB-SH", "HUB-SZ", "HUB-LAX"))
            hour = rng.randint(2, 20)
            wave_id = f"W{hour:02d}"
            route_code = f"{hub_id}->HUB-NEXT"

            with isolated_env() as (db_url, redis_url, _tmp):
                broker = StreamBroker(redis_url, db_url=db_url)
                with connect_db(db_url) as rw_conn:
                    with rw_conn.transaction():
                        for t_seq in range(1, 5):
                            rw_conn.execute(
                                "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
                                "VALUES (%s, %s, %s, %s, %s, %s)",
                                (hub_id, wave_id, t_seq, f"TRK-H-{t_seq:02d}", route_code, 5000),
                            )

                    rt_events: list[dict[str, Any]] = []
                    bf_events: list[dict[str, Any]] = []

                    # Always include an exact 5000 kg two-waybill full-load boundary pair on TRK-H-01
                    w_part1 = rng.choice((2200, 2600, 2800, 3100))
                    w_part2 = 5000 - w_part1
                    rt_events.append(
                        {
                            "waybill_id": f"{prefix}-BND1",
                            "scan_seq": 1,
                            "event_type": "SCAN_IN",
                            "target_seq": None,
                            "hub_id": hub_id,
                            "route_code": route_code,
                            "pallet_count": 3,
                            "weight_kg": w_part1,
                            "event_ts": f"2026-12-30T{hour:02d}:01:00Z",
                            "ingest_ts": f"2026-12-30T{hour:02d}:01:02Z",
                        }
                    )
                    rt_events.append(
                        {
                            "waybill_id": f"{prefix}-BND2",
                            "scan_seq": 1,
                            "event_type": "SCAN_IN",
                            "target_seq": None,
                            "hub_id": hub_id,
                            "route_code": route_code,
                            "pallet_count": 2,
                            "weight_kg": w_part2,
                            "event_ts": f"2026-12-30T{hour:02d}:02:00Z",
                            "ingest_ts": f"2026-12-30T{hour:02d}:02:02Z",
                        }
                    )

                    # Generate 28 randomized waybills with duplicates, partial/full voids, conflicts, and late backfill
                    for idx in range(1, 29):
                        wb_id = f"{prefix}-{idx:03d}"
                        pallets = rng.randint(2, 5)
                        unit_wt = rng.randint(250, 750)
                        wt = pallets * unit_wt
                        ev_ts = f"2026-12-30T{hour:02d}:{min(58, idx + 3):02d}:15Z"
                        base_pkt = {
                            "waybill_id": wb_id,
                            "scan_seq": 10,
                            "event_type": "SCAN_IN",
                            "target_seq": None,
                            "hub_id": hub_id,
                            "route_code": route_code,
                            "pallet_count": pallets,
                            "weight_kg": wt,
                            "event_ts": ev_ts,
                            "ingest_ts": ev_ts,
                        }

                        if idx % 4 == 0:
                            # Late cross-midnight arrival via backfill shard
                            bf_events.append({**base_pkt, "ingest_ts": "2026-12-31T00:35:00Z"})
                        else:
                            rt_events.append(base_pkt)
                            # Scanner-jitter duplicate
                            if idx % 2 == 0:
                                rt_events.append({**base_pkt, "ingest_ts": f"2026-12-30T{hour:02d}:59:00Z"})
                            # Tampered payload conflict on same key
                            if idx % 7 == 0:
                                rt_events.append({**base_pkt, "weight_kg": wt + 1234})

                        # Partial or full SCAN_VOID compensation
                        if idx % 3 == 0:
                            void_pal = pallets if (idx % 9 == 0) else 1
                            void_pkt = {
                                "waybill_id": wb_id,
                                "scan_seq": 11,
                                "event_type": "SCAN_VOID",
                                "target_seq": 10,
                                "hub_id": hub_id,
                                "route_code": route_code,
                                "pallet_count": void_pal,
                                "weight_kg": void_pal * unit_wt,
                                "event_ts": f"2026-12-30T{hour:02d}:59:30Z",
                                "ingest_ts": "2026-12-31T00:36:00Z" if idx % 6 == 0 else f"2026-12-30T{hour:02d}:59:31Z",
                            }
                            if idx % 6 == 0:
                                bf_events.append(void_pkt)
                            else:
                                rt_events.append(void_pkt)

                    rng.shuffle(rt_events)
                    ingest_batch(rw_conn, rt_events)
                    recompute_all_manifests(rw_conn)

                    # Also duplicate one real-time event inside backfill shard to test cross-channel dedup
                    bf_events.append(rt_events[0])
                    broker.xadd(
                        BACKFILL_STREAM_KEY,
                        {
                            "window_id": f"WIN-HID-{wave_id}",
                            "batch_token": f"BF-HID-{prefix}",
                            "events": bf_events,
                        },
                    )
                    drain_backfill_stream(rw_conn, broker, max_batches=10)

                # Independently derive truth strictly via read-only verifier_ro connection
                with connect_verifier_ro(db_url) as ro_conn:
                    expected = derive_ground_truth_from_readonly_db(ro_conn, hub_id, wave_id)

                with running_dispatch_http(db_url) as endpoint:
                    status, actual = http_get_manifest(endpoint, hub_id=hub_id, wave_id=wave_id)
                    self.assertEqual(status, 200)

                self.assertEqual(actual["total_waybills"], expected["total_waybills"])
                self.assertEqual(actual["total_pallets"], expected["total_pallets"])
                self.assertEqual(actual["total_weight_kg"], expected["total_weight_kg"])
                self.assertEqual(actual["digest_sha256"], expected["digest_sha256"])

                actual_wb_map = {
                    w["waybill_id"]: (w["truck_id"], w["net_pallets"], w["net_weight_kg"])
                    for w in actual["waybills"]
                }
                expected_wb_map = {
                    w["waybill_id"]: (w["truck_id"], w["net_pallets"], w["net_weight_kg"])
                    for w in expected["waybills"]
                }
                self.assertEqual(actual_wb_map, expected_wb_map)

    def test_verifier_ro_strictly_rejects_insert_update_delete(self) -> None:
        """Read-only role verifier_ro must allow SELECT and strictly reject INSERT, UPDATE, and DELETE."""
        with isolated_env() as (db_url, _redis_url, _tmp):
            with connect_db(db_url) as rw_conn:
                with rw_conn.transaction():
                    rw_conn.execute(
                        "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
                        "VALUES (%s, %s, %s, %s, %s, %s)",
                        ("HUB-SH", "W01", 1, "TRK-RO-01", "HUB-SH->HUB-SZ", 5000),
                    )

            with connect_verifier_ro(db_url) as ro_conn:
                self.assertTrue(ro_conn.read_only)
                rows = ro_conn.fetchall("SELECT truck_id FROM fleet_trucks WHERE hub_id = %s", ("HUB-SH",))
                self.assertEqual(len(rows), 1)

                with self.assertRaises(Exception):
                    ro_conn.execute(
                        "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
                        "VALUES (%s, %s, %s, %s, %s, %s)",
                        ("HUB-SH", "W01", 2, "TRK-HACK", "HUB-SH->HUB-SZ", 5000),
                    )
                ro_conn.rollback()

                with self.assertRaises(Exception):
                    ro_conn.execute("UPDATE fleet_trucks SET capacity_kg = 99999 WHERE truck_id = %s", ("TRK-RO-01",))
                ro_conn.rollback()

                with self.assertRaises(Exception):
                    ro_conn.execute("DELETE FROM fleet_trucks WHERE truck_id = %s", ("TRK-RO-01",))
                ro_conn.rollback()


if __name__ == "__main__":
    unittest.main()
