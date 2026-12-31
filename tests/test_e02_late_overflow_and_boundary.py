"""E02 Black-Box Verification: Whole-Waybill Unsplittable Rule, 5000 kg Boundary & Cross-Midnight Late Overflow."""

from __future__ import annotations

import unittest

from tests._helpers import (
    StreamBroker,
    connect_db,
    http_get_manifest,
    isolated_env,
    running_dispatch_http,
)

from common.db import OversizedWaybillError  # noqa: E402
from ingest.consumer import ingest_scan_event  # noqa: E402
from pipeline.backfill import drain_backfill_stream  # noqa: E402
from pipeline.reducer import recompute_wave_manifest  # noqa: E402
from seed_data import seed_and_run_pipeline  # noqa: E402


class TestE02LateOverflowAndBoundary(unittest.TestCase):
    def test_public_case2_boundary_trk07_and_late_overflow_rev002(self) -> None:
        """Case 2 (HUB-SH W23):
        - Before 00:12Z backfill (rev_001): TRK-07 == 5000 kg (0 rem, no overflow), TRK-08 == 4000 kg (B=2100 + C=1900), TRK-09 == 0 kg.
        - After 00:12Z backfill of 23:55Z WB-9551-D (1400 kg) + duplicate WB-9551-B (rev_002):
          TRK-07 == 5000 kg, TRK-08 == 4000 kg (rem 1000), TRK-09 == 1400 kg (rem 3600), B+C+D == 5400 kg.
        """
        with isolated_env() as (db_url, redis_url, _tmp):
            broker = StreamBroker(redis_url, db_url=db_url)
            with connect_db(db_url) as conn:
                seed_and_run_pipeline(conn, broker, seed=18564, include_backfill=False)

            with running_dispatch_http(db_url) as endpoint:
                st1, rev1 = http_get_manifest(endpoint, hub_id="HUB-SH", wave_id="W23")
                self.assertEqual(st1, 200)
                self.assertEqual(rev1["manifest_rev"], "rev_001")

                t_rev1 = {t["truck_id"]: t for t in rev1["trucks"]}
                self.assertEqual(t_rev1["TRK-07"]["loaded_weight_kg"], 5000)
                self.assertEqual(t_rev1["TRK-07"]["remaining_capacity_kg"], 0)
                self.assertEqual(t_rev1["TRK-08"]["loaded_weight_kg"], 4000)
                self.assertEqual(t_rev1["TRK-08"]["remaining_capacity_kg"], 1000)
                self.assertEqual(t_rev1["TRK-09"]["loaded_weight_kg"], 0)
                self.assertEqual(t_rev1["TRK-09"]["remaining_capacity_kg"], 5000)

                # Drain cross-midnight 00:12Z backfill stream shards
                with connect_db(db_url) as conn:
                    drain_backfill_stream(conn, broker, max_batches=500)

                st2, rev2 = http_get_manifest(endpoint, hub_id="HUB-SH", wave_id="W23")
                self.assertEqual(st2, 200)
                self.assertEqual(rev2["manifest_rev"], "rev_002")
                self.assertNotEqual(rev1["digest_sha256"], rev2["digest_sha256"])

                t_rev2 = {t["truck_id"]: t for t in rev2["trucks"]}
                self.assertEqual(t_rev2["TRK-07"]["loaded_weight_kg"], 5000)
                self.assertEqual(t_rev2["TRK-07"]["remaining_capacity_kg"], 0)
                self.assertEqual(t_rev2["TRK-08"]["loaded_weight_kg"], 4000)
                self.assertEqual(t_rev2["TRK-08"]["remaining_capacity_kg"], 1000)
                self.assertEqual(t_rev2["TRK-09"]["loaded_weight_kg"], 1400)
                self.assertEqual(t_rev2["TRK-09"]["remaining_capacity_kg"], 3600)

                wb_map = {w["waybill_id"]: w for w in rev2["waybills"]}
                self.assertEqual(wb_map["WB-9551-B"]["truck_id"], "TRK-08")
                self.assertEqual(wb_map["WB-9551-C"]["truck_id"], "TRK-08")
                self.assertEqual(wb_map["WB-9551-D"]["truck_id"], "TRK-09")
                bcd_sum = (
                    wb_map["WB-9551-B"]["net_weight_kg"]
                    + wb_map["WB-9551-C"]["net_weight_kg"]
                    + wb_map["WB-9551-D"]["net_weight_kg"]
                )
                self.assertEqual(bcd_sum, 5400)
                self.assertEqual(rev2["total_weight_kg"], 10400)

    def test_full_12000_waybills_conservation_and_unsplittable_invariant(self) -> None:
        """Every wave across all 12,000 seeded waybills and 36,000 scan events must obey:
        - zero truck > capacity_kg (5000 kg)
        - exact weight & pallet conservation between trucks and waybills
        - whole-waybill unsplittable assignment (each net-positive waybill assigned to 1 truck)
        - zero leak into W00 from 00:12Z/00:15Z ingest_ts processing timestamps!
        """
        with isolated_env() as (db_url, redis_url, _tmp):
            broker = StreamBroker(redis_url, db_url=db_url)
            with connect_db(db_url) as conn:
                seed_and_run_pipeline(conn, broker, seed=18564, include_backfill=True)

            with running_dispatch_http(db_url) as endpoint:
                st, all_manifest = http_get_manifest(endpoint)
                self.assertEqual(st, 200)
                self.assertGreaterEqual(all_manifest["wave_count"], 23)
                # All 12,000 waybills in seed=18564 have net_weight_kg > 0 (partial voids leave >= 1 pallet)
                self.assertEqual(all_manifest["total_waybills"], 12000)

                seen_global_waybills: set[str] = set()
                for wave_doc in all_manifest["waves"]:
                    self.assertNotEqual(
                        wave_doc["wave_id"],
                        "W00",
                        "Cross-midnight 00:12Z/00:15Z ingest_ts leaked into processing-time wave W00!",
                    )
                    trk_wt = 0
                    trk_pal = 0
                    for trk in wave_doc["trucks"]:
                        self.assertLessEqual(trk["loaded_weight_kg"], trk["capacity_kg"])
                        self.assertGreaterEqual(trk["remaining_capacity_kg"], 0)
                        self.assertEqual(
                            trk["loaded_weight_kg"] + trk["remaining_capacity_kg"],
                            trk["capacity_kg"],
                        )
                        trk_wt += trk["loaded_weight_kg"]
                        trk_pal += trk["loaded_pallets"]

                    wb_wt = sum(w["net_weight_kg"] for w in wave_doc["waybills"])
                    wb_pal = sum(w["net_pallets"] for w in wave_doc["waybills"])
                    self.assertEqual(trk_wt, wb_wt)
                    self.assertEqual(trk_pal, wb_pal)
                    for w in wave_doc["waybills"]:
                        self.assertNotIn(w["waybill_id"], seen_global_waybills)
                        seen_global_waybills.add(w["waybill_id"])

                self.assertEqual(len(seen_global_waybills), 12000)

    def test_oversized_waybill_rejected_and_noop_recompute_keeps_revision(self) -> None:
        """Single waybill > 5000 kg must raise OversizedWaybillError, and no-op recompute must not inflate rev."""
        with isolated_env() as (db_url, _redis_url, _tmp):
            with connect_db(db_url) as conn:
                conn.execute(
                    "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
                    "VALUES (%s, %s, %s, %s, %s, %s)",
                    ("HUB-SH", "W06", 1, "TRK-W06-01", "HUB-SH->HUB-SZ", 5000),
                )
                conn.commit()
                ingest_scan_event(
                    conn,
                    {
                        "waybill_id": "WB-OK-5000",
                        "scan_seq": 1,
                        "event_type": "SCAN_IN",
                        "target_seq": None,
                        "hub_id": "HUB-SH",
                        "route_code": "HUB-SH->HUB-SZ",
                        "pallet_count": 5,
                        "weight_kg": 5000,
                        "event_ts": "2026-12-30T06:10:00Z",
                        "ingest_ts": "2026-12-30T06:10:01Z",
                    },
                )
                s1 = recompute_wave_manifest(conn, "HUB-SH", "W06")
                s2 = recompute_wave_manifest(conn, "HUB-SH", "W06")
                self.assertEqual(s1["manifest_rev"], "rev_001")
                self.assertEqual(s2["manifest_rev"], "rev_001")
                rev_row = conn.fetchone(
                    "SELECT total_trucks_used FROM manifest_revisions WHERE hub_id = %s AND wave_id = %s AND manifest_rev = %s",
                    ("HUB-SH", "W06", "rev_001"),
                )
                self.assertIsNotNone(rev_row)
                self.assertEqual(int(rev_row["total_trucks_used"]), 1)

                # Multi-scan waybill spanning two hours MUST be assigned to the earliest SCAN_IN wave (W06, not W07)
                ingest_scan_event(
                    conn,
                    {
                        "waybill_id": "WB-MULTI-HR",
                        "scan_seq": 1,
                        "event_type": "SCAN_IN",
                        "target_seq": None,
                        "hub_id": "HUB-SH",
                        "route_code": "HUB-SH->HUB-SZ",
                        "pallet_count": 1,
                        "weight_kg": 400,
                        "event_ts": "2026-12-30T06:55:00Z",
                        "ingest_ts": "2026-12-30T06:55:01Z",
                    },
                )
                ingest_scan_event(
                    conn,
                    {
                        "waybill_id": "WB-MULTI-HR",
                        "scan_seq": 2,
                        "event_type": "SCAN_IN",
                        "target_seq": None,
                        "hub_id": "HUB-SH",
                        "route_code": "HUB-SH->HUB-SZ",
                        "pallet_count": 1,
                        "weight_kg": 300,
                        "event_ts": "2026-12-30T07:05:00Z",
                        "ingest_ts": "2026-12-30T07:05:01Z",
                    },
                )
                s_w06 = recompute_wave_manifest(conn, "HUB-SH", "W06")
                s_w07 = recompute_wave_manifest(conn, "HUB-SH", "W07")
                self.assertEqual(s_w06["total_waybills"], 2)
                self.assertEqual(s_w06["total_weight_kg"], 5700)
                self.assertEqual(s_w07["total_waybills"], 0)

                ingest_scan_event(
                    conn,
                    {
                        "waybill_id": "WB-TOO-HEAVY-5001",
                        "scan_seq": 1,
                        "event_type": "SCAN_IN",
                        "target_seq": None,
                        "hub_id": "HUB-SH",
                        "route_code": "HUB-SH->HUB-SZ",
                        "pallet_count": 6,
                        "weight_kg": 5001,
                        "event_ts": "2026-12-30T06:20:00Z",
                        "ingest_ts": "2026-12-30T06:20:01Z",
                    },
                )
                with self.assertRaises(OversizedWaybillError):
                    recompute_wave_manifest(conn, "HUB-SH", "W06")


if __name__ == "__main__":
    unittest.main()
