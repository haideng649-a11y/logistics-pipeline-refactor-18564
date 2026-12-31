"""E01 Black-Box Verification: Immutable Event Ledger, Idempotent Dedup, Conflict Quarantine & SCAN_VOID."""

from __future__ import annotations

import unittest

from tests._helpers import (
    StreamBroker,
    connect_db,
    connect_verifier_ro,
    http_get_manifest,
    isolated_env,
    running_dispatch_http,
)

from ingest.consumer import ingest_batch, ingest_scan_event  # noqa: E402
from pipeline.reducer import recompute_wave_manifest  # noqa: E402
from seed_data import seed_and_run_pipeline  # noqa: E402


class TestE01DedupAndVoid(unittest.TestCase):
    def test_public_case1_wb_9551_a_dedup_and_void_1800kg(self) -> None:
        """Case 1 (WB-9551-A): 4x600=2400kg SCAN_IN (seq 101) + dup seq 101 + tampered 9999kg conflict
        + SCAN_VOID 1x600kg (seq 102 -> target 101) must reduce to exact 3 pallets & 1800 kg.
        """
        with isolated_env() as (db_url, redis_url, _tmp):
            with connect_db(db_url) as rw_conn:
                broker = StreamBroker(redis_url, db_url=db_url)
                summary = seed_and_run_pipeline(rw_conn, broker, seed=18564, include_backfill=True)
                self.assertEqual(summary["total_waybills"], 12000)
                self.assertEqual(summary["total_scan_packets"], 36000)

            with running_dispatch_http(db_url) as endpoint:
                status, data = http_get_manifest(endpoint, hub_id="HUB-SH", wave_id="W22")
                self.assertEqual(status, 200)

            wb_by_id = {w["waybill_id"]: w for w in data["waybills"]}
            self.assertIn("WB-9551-A", wb_by_id)
            wb_a = wb_by_id["WB-9551-A"]
            self.assertNotIn(wb_a["net_weight_kg"], (2400, 4200, 4800, 9999))
            self.assertEqual(wb_a["net_pallets"], 3)
            self.assertEqual(wb_a["net_weight_kg"], 1800)
            self.assertEqual(data["total_pallets"], 3)
            self.assertEqual(data["total_weight_kg"], 1800)

            # Verify via read-only verifier_ro that tampered 9999kg conflict was quarantined, not merged
            with connect_verifier_ro(db_url) as ro_conn:
                q_rows = ro_conn.fetchall(
                    "SELECT waybill_id, scan_seq, weight_kg, reason "
                    "FROM quarantined_scan_events WHERE waybill_id = %s",
                    ("WB-9551-A",),
                )
                self.assertEqual(len(q_rows), 1)
                self.assertEqual(int(q_rows[0]["weight_kg"]), 9999)

                ledger_rows = ro_conn.fetchall(
                    "SELECT event_type, scan_seq, weight_kg FROM raw_scan_events "
                    "WHERE waybill_id = %s ORDER BY scan_seq ASC",
                    ("WB-9551-A",),
                )
                self.assertEqual(
                    [(r["event_type"], int(r["scan_seq"]), int(r["weight_kg"])) for r in ledger_rows],
                    [("SCAN_IN", 101, 2400), ("SCAN_VOID", 102, 600)],
                )

    def test_idempotent_duplicate_scan_in_and_duplicate_scan_void(self) -> None:
        """Retrying both SCAN_IN and SCAN_VOID with identical payloads must be strictly idempotent."""
        with isolated_env() as (db_url, _redis_url, _tmp):
            with connect_db(db_url) as conn:
                conn.execute(
                    "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
                    "VALUES (%s, %s, %s, %s, %s, %s)",
                    ("HUB-SH", "W10", 1, "TRK-W10-01", "HUB-SH->HUB-SZ", 5000),
                )
                conn.commit()

                ev_in = {
                    "waybill_id": "WB-DUP-VOID-01",
                    "scan_seq": 10,
                    "event_type": "SCAN_IN",
                    "target_seq": None,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 5,
                    "weight_kg": 2500,
                    "event_ts": "2026-12-30T10:05:00Z",
                    "ingest_ts": "2026-12-30T10:05:01Z",
                }
                ev_void = {
                    "waybill_id": "WB-DUP-VOID-01",
                    "scan_seq": 11,
                    "event_type": "SCAN_VOID",
                    "target_seq": 10,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 2,
                    "weight_kg": 1000,
                    "event_ts": "2026-12-30T10:15:00Z",
                    "ingest_ts": "2026-12-30T10:15:02Z",
                }

                r1 = ingest_scan_event(conn, ev_in)
                r2 = ingest_scan_event(conn, {**ev_in, "ingest_ts": "2026-12-30T10:06:00Z"})
                r3 = ingest_scan_event(conn, ev_void)
                r4 = ingest_scan_event(conn, {**ev_void, "ingest_ts": "2026-12-30T10:18:00Z"})

                self.assertEqual(r1["status"], "ACCEPTED")
                self.assertEqual(r2["status"], "DUPLICATE_IGNORED")
                self.assertEqual(r3["status"], "ACCEPTED")
                self.assertEqual(r4["status"], "DUPLICATE_IGNORED")

                snap = recompute_wave_manifest(conn, "HUB-SH", "W10")
                self.assertEqual(snap["total_pallets"], 3)
                self.assertEqual(snap["total_weight_kg"], 1500)

    def test_out_of_order_void_cross_hour_void_full_void_and_orphan_void(self) -> None:
        """Out-of-order SCAN_VOID arriving before SCAN_IN, cross-hour SCAN_VOID, full 100% void,
        and orphan target_seq void must all reduce without negative weights or ghost cargo.
        """
        with isolated_env() as (db_url, _redis_url, _tmp):
            with connect_db(db_url) as conn:
                conn.execute(
                    "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
                    "VALUES (%s, %s, %s, %s, %s, %s)",
                    ("HUB-SZ", "W14", 1, "TRK-SZ-01", "HUB-SZ->HUB-LAX", 5000),
                )
                conn.commit()

                events = [
                    # 1. SCAN_VOID arrives BEFORE SCAN_IN in ingestion order, and event_ts is in next hour 15:02Z!
                    {
                        "waybill_id": "WB-OOO-01",
                        "scan_seq": 2,
                        "event_type": "SCAN_VOID",
                        "target_seq": 1,
                        "hub_id": "HUB-SZ",
                        "route_code": "HUB-SZ->HUB-LAX",
                        "pallet_count": 1,
                        "weight_kg": 400,
                        "event_ts": "2026-12-30T15:02:00Z",
                        "ingest_ts": "2026-12-30T15:02:01Z",
                    },
                    {
                        "waybill_id": "WB-OOO-01",
                        "scan_seq": 1,
                        "event_type": "SCAN_IN",
                        "target_seq": None,
                        "hub_id": "HUB-SZ",
                        "route_code": "HUB-SZ->HUB-LAX",
                        "pallet_count": 3,
                        "weight_kg": 1200,
                        "event_ts": "2026-12-30T14:55:00Z",
                        "ingest_ts": "2026-12-30T15:03:00Z",
                    },
                    # 2. Full 100% voided waybill -> must disappear from truck assignments
                    {
                        "waybill_id": "WB-FULL-VOID",
                        "scan_seq": 1,
                        "event_type": "SCAN_IN",
                        "target_seq": None,
                        "hub_id": "HUB-SZ",
                        "route_code": "HUB-SZ->HUB-LAX",
                        "pallet_count": 2,
                        "weight_kg": 800,
                        "event_ts": "2026-12-30T14:10:00Z",
                        "ingest_ts": "2026-12-30T14:10:01Z",
                    },
                    {
                        "waybill_id": "WB-FULL-VOID",
                        "scan_seq": 2,
                        "event_type": "SCAN_VOID",
                        "target_seq": 1,
                        "hub_id": "HUB-SZ",
                        "route_code": "HUB-SZ->HUB-LAX",
                        "pallet_count": 2,
                        "weight_kg": 800,
                        "event_ts": "2026-12-30T14:20:00Z",
                        "ingest_ts": "2026-12-30T14:20:01Z",
                    },
                    # 3. Orphan void pointing to nonexistent target_seq=999
                    {
                        "waybill_id": "WB-OOO-01",
                        "scan_seq": 3,
                        "event_type": "SCAN_VOID",
                        "target_seq": 999,
                        "hub_id": "HUB-SZ",
                        "route_code": "HUB-SZ->HUB-LAX",
                        "pallet_count": 1,
                        "weight_kg": 400,
                        "event_ts": "2026-12-30T15:05:00Z",
                        "ingest_ts": "2026-12-30T15:05:01Z",
                    },
                ]
                ingest_batch(conn, events)
                recompute_wave_manifest(conn, "HUB-SZ", "W14")

            with running_dispatch_http(db_url) as endpoint:
                status, manifest = http_get_manifest(endpoint, hub_id="HUB-SZ", wave_id="W14")
                self.assertEqual(status, 200)
                self.assertEqual(manifest["total_waybills"], 1)
                self.assertEqual(manifest["waybills"][0]["waybill_id"], "WB-OOO-01")
                self.assertEqual(manifest["waybills"][0]["net_pallets"], 2)
                self.assertEqual(manifest["waybills"][0]["net_weight_kg"], 800)

    def test_same_key_conflicting_payload_quarantine_and_input_validation(self) -> None:
        """Conflicting payload on same (waybill_id, scan_seq, event_type) must be quarantined;
        invalid float/zero/missing-target_seq packets must raise ValueError.
        """
        with isolated_env() as (db_url, _redis_url, _tmp):
            with connect_db(db_url) as conn:
                base_ev = {
                    "waybill_id": "WB-CONF-01",
                    "scan_seq": 1,
                    "event_type": "SCAN_IN",
                    "target_seq": None,
                    "hub_id": "HUB-LAX",
                    "route_code": "HUB-LAX->DEST-NA",
                    "pallet_count": 2,
                    "weight_kg": 900,
                    "event_ts": "2026-12-30T08:00:00Z",
                    "ingest_ts": "2026-12-30T08:00:01Z",
                }
                self.assertEqual(ingest_scan_event(conn, base_ev)["status"], "ACCEPTED")
                conflict_res = ingest_scan_event(conn, {**base_ev, "weight_kg": 1900})
                self.assertEqual(conflict_res["status"], "CONFLICT_QUARANTINED")
                q_rows = conn.fetchall(
                    "SELECT quarantine_id, waybill_id, weight_kg, reason "
                    "FROM quarantined_scan_events WHERE waybill_id = %s",
                    ("WB-CONF-01",),
                )
                self.assertEqual(len(q_rows), 1)
                self.assertEqual(int(q_rows[0]["weight_kg"]), 1900)
                self.assertEqual(q_rows[0]["reason"], "CONFLICTING_PAYLOAD_SAME_KEY")

                with self.assertRaises(ValueError):
                    ingest_scan_event(conn, {**base_ev, "scan_seq": 2, "weight_kg": 120.5})
                with self.assertRaises(ValueError):
                    ingest_scan_event(conn, {**base_ev, "scan_seq": 3, "weight_kg": 0})
                with self.assertRaises(ValueError):
                    ingest_scan_event(
                        conn,
                        {**base_ev, "scan_seq": 4, "event_type": "SCAN_VOID", "target_seq": None},
                    )
                with self.assertRaises(ValueError):
                    ingest_scan_event(
                        conn,
                        {**base_ev, "scan_seq": 5, "event_type": "SCAN_UNKNOWN"},
                    )


if __name__ == "__main__":
    unittest.main()
