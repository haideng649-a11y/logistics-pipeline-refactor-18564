"""E03 Black-Box Verification: Atomic Snapshot Pointer & 20-Thread Concurrent HTTP Polling."""

from __future__ import annotations

import threading
import time
import unittest
from typing import Any

from tests._helpers import (
    StreamBroker,
    connect_db,
    http_get_manifest,
    isolated_env,
    running_dispatch_http,
)

from dispatch_api.schemas import compute_wave_digest  # noqa: E402
from pipeline.backfill import process_backfill_shard  # noqa: E402
from seed_data import seed_and_run_pipeline  # noqa: E402


def _extract_signature(doc: dict[str, Any]) -> tuple[frozenset[tuple[str, str, int]], tuple[tuple[str, int, int], ...], str]:
    wb_set = frozenset(
        (str(w["waybill_id"]), str(w["truck_id"]), int(w["net_weight_kg"]))
        for w in doc["waybills"]
    )
    trk_tuple = tuple(
        (str(t["truck_id"]), int(t["loaded_weight_kg"]), int(t["remaining_capacity_kg"]))
        for t in sorted(doc["trucks"], key=lambda x: (int(x["truck_seq"]), str(x["truck_id"])))
    )
    return wb_set, trk_tuple, str(doc["digest_sha256"])


class TestE03AtomicPointerConcurrency(unittest.TestCase):
    def test_20_concurrent_http_pollers_observe_only_atomic_rev001_or_rev002(self) -> None:
        """During active backfill recomputation (rev_001 -> rev_002), 20 concurrent HTTP polling
        clients querying GET /api/v1/dispatch/manifest must observe:
        - 100% HTTP 200 responses
        - monotonic non-decreasing manifest_rev per polling thread
        - (waybill_set, truck_assignments, digest_sha256) strictly equal to exact rev_001 or rev_002
          (never 0 items, partial trucks, or torn intermediate states).
        """
        with isolated_env() as (db_url, redis_url, _tmp):
            broker = StreamBroker(redis_url, db_url=db_url)
            with connect_db(db_url) as conn:
                seed_and_run_pipeline(conn, broker, seed=18564, include_backfill=False)

            # Precompute exact expected canonical signatures for rev_001 and rev_002
            expected_rev1_trucks = [
                {
                    "truck_seq": 7,
                    "truck_id": "TRK-07",
                    "route_code": "HUB-SH->HUB-SZ",
                    "capacity_kg": 5000,
                    "loaded_pallets": 5,
                    "loaded_weight_kg": 5000,
                    "remaining_capacity_kg": 0,
                    "waybill_count": 2,
                },
                {
                    "truck_seq": 8,
                    "truck_id": "TRK-08",
                    "route_code": "HUB-SH->HUB-SZ",
                    "capacity_kg": 5000,
                    "loaded_pallets": 6,
                    "loaded_weight_kg": 4000,
                    "remaining_capacity_kg": 1000,
                    "waybill_count": 2,
                },
                {
                    "truck_seq": 9,
                    "truck_id": "TRK-09",
                    "route_code": "HUB-SH->HUB-SZ",
                    "capacity_kg": 5000,
                    "loaded_pallets": 0,
                    "loaded_weight_kg": 0,
                    "remaining_capacity_kg": 5000,
                    "waybill_count": 0,
                },
            ]
            expected_rev1_wbs = [
                {
                    "waybill_id": "WB-9551-T07A",
                    "truck_id": "TRK-07",
                    "route_code": "HUB-SH->HUB-SZ",
                    "net_pallets": 3,
                    "net_weight_kg": 3000,
                },
                {
                    "waybill_id": "WB-9551-T07B",
                    "truck_id": "TRK-07",
                    "route_code": "HUB-SH->HUB-SZ",
                    "net_pallets": 2,
                    "net_weight_kg": 2000,
                },
                {
                    "waybill_id": "WB-9551-B",
                    "truck_id": "TRK-08",
                    "route_code": "HUB-SH->HUB-SZ",
                    "net_pallets": 3,
                    "net_weight_kg": 2100,
                },
                {
                    "waybill_id": "WB-9551-C",
                    "truck_id": "TRK-08",
                    "route_code": "HUB-SH->HUB-SZ",
                    "net_pallets": 3,
                    "net_weight_kg": 1900,
                },
            ]
            rev1_digest = compute_wave_digest("HUB-SH", "W23", expected_rev1_trucks, expected_rev1_wbs)
            sig_rev1 = _extract_signature(
                {"trucks": expected_rev1_trucks, "waybills": expected_rev1_wbs, "digest_sha256": rev1_digest}
            )

            expected_rev2_trucks = [
                expected_rev1_trucks[0],
                expected_rev1_trucks[1],
                {
                    "truck_seq": 9,
                    "truck_id": "TRK-09",
                    "route_code": "HUB-SH->HUB-SZ",
                    "capacity_kg": 5000,
                    "loaded_pallets": 2,
                    "loaded_weight_kg": 1400,
                    "remaining_capacity_kg": 3600,
                    "waybill_count": 1,
                },
            ]
            expected_rev2_wbs = expected_rev1_wbs + [
                {
                    "waybill_id": "WB-9551-D",
                    "truck_id": "TRK-09",
                    "route_code": "HUB-SH->HUB-SZ",
                    "net_pallets": 2,
                    "net_weight_kg": 1400,
                }
            ]
            rev2_digest = compute_wave_digest("HUB-SH", "W23", expected_rev2_trucks, expected_rev2_wbs)
            sig_rev2 = _extract_signature(
                {"trucks": expected_rev2_trucks, "waybills": expected_rev2_wbs, "digest_sha256": rev2_digest}
            )

            allowed_by_rev = {
                "rev_001": sig_rev1,
                "rev_002": sig_rev2,
            }

            with running_dispatch_http(db_url) as endpoint:
                stop_event = threading.Event()
                start_barrier = threading.Barrier(21)
                thread_records: list[list[tuple[int, str, Any]]] = [[] for _ in range(20)]
                thread_errors: list[str] = []
                err_lock = threading.Lock()

                def _poller(tid: int) -> None:
                    start_barrier.wait()
                    while not stop_event.is_set():
                        try:
                            st, doc = http_get_manifest(endpoint, hub_id="HUB-SH", wave_id="W23")
                            if st != 200:
                                with err_lock:
                                    thread_errors.append(f"Thread {tid} got HTTP {st}: {doc}")
                                break
                            sig = _extract_signature(doc)
                            thread_records[tid].append((st, str(doc["manifest_rev"]), sig))
                        except Exception as exc:
                            with err_lock:
                                thread_errors.append(f"Thread {tid} exception: {exc}")
                            break
                        time.sleep(0.004)

                threads = [threading.Thread(target=_poller, args=(i,), daemon=True) for i in range(20)]
                for t in threads:
                    t.start()

                start_barrier.wait()
                # Let pollers observe rev_001 first
                time.sleep(0.04)

                # Concurrently trigger late backfill shard with simulated processing window inside recompute
                late_events = [
                    {
                        "waybill_id": "WB-9551-B",
                        "scan_seq": 203,
                        "event_type": "SCAN_IN",
                        "target_seq": None,
                        "hub_id": "HUB-SH",
                        "route_code": "HUB-SH->HUB-SZ",
                        "pallet_count": 3,
                        "weight_kg": 2100,
                        "event_ts": "2026-12-30T23:45:00Z",
                        "ingest_ts": "2026-12-31T00:12:00Z",
                    },
                    {
                        "waybill_id": "WB-9551-D",
                        "scan_seq": 205,
                        "event_type": "SCAN_IN",
                        "target_seq": None,
                        "hub_id": "HUB-SH",
                        "route_code": "HUB-SH->HUB-SZ",
                        "pallet_count": 2,
                        "weight_kg": 1400,
                        "event_ts": "2026-12-30T23:55:00Z",
                        "ingest_ts": "2026-12-31T00:12:00Z",
                    },
                ]
                with connect_db(db_url) as writer_conn:
                    process_backfill_shard(
                        writer_conn,
                        "WIN-20261230-W23",
                        "BF-CONC-E03",
                        late_events,
                        simulate_step_delay_ms=60,
                    )

                # Let pollers observe rev_002 after atomic cutover and gather >= 80 samples deterministically
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline and sum(len(recs) for recs in thread_records) < 80:
                    time.sleep(0.02)
                stop_event.set()
                for t in threads:
                    t.join(timeout=5.0)

                self.assertEqual(thread_errors, [], f"Concurrent HTTP polling errors: {thread_errors}")
                total_polls = sum(len(recs) for recs in thread_records)
                self.assertGreaterEqual(total_polls, 60)

                observed_revs: set[str] = set()
                for tid, recs in enumerate(thread_records):
                    self.assertGreater(len(recs), 0, f"Poller thread {tid} recorded 0 HTTP responses")
                    prev_rev = ""
                    for _st, rev_str, sig in recs:
                        self.assertIn(
                            rev_str,
                            allowed_by_rev,
                            f"Thread {tid} observed unexpected revision {rev_str}",
                        )
                        self.assertEqual(
                            sig,
                            allowed_by_rev[rev_str],
                            f"Thread {tid} observed torn/corrupted snapshot for {rev_str}",
                        )
                        if prev_rev:
                            self.assertGreaterEqual(
                                rev_str,
                                prev_rev,
                                f"Thread {tid} observed non-monotonic revision regression {prev_rev} -> {rev_str}",
                            )
                        prev_rev = rev_str
                        observed_revs.add(rev_str)

                self.assertIn("rev_002", observed_revs)

    def test_tampered_manifest_row_detected_against_pointer_digest(self) -> None:
        """Out-of-band tampering with manifest_waybill_items must fail pointer digest verification."""
        with isolated_env() as (db_url, redis_url, _tmp):
            broker = StreamBroker(redis_url, db_url=db_url)
            with connect_db(db_url) as conn:
                seed_and_run_pipeline(conn, broker, seed=18564, include_backfill=True)
                with conn.transaction():
                    conn.execute(
                        "UPDATE manifest_waybill_items SET net_weight_kg = 9999 "
                        "WHERE hub_id = %s AND wave_id = %s AND waybill_id = %s",
                        ("HUB-SH", "W23", "WB-9551-B"),
                    )

            with running_dispatch_http(db_url) as endpoint:
                status, _body = http_get_manifest(endpoint, hub_id="HUB-SH", wave_id="W23")
                self.assertEqual(status, 500, "Tampered manifest row was served without verifying pointer digest_sha256!")


if __name__ == "__main__":
    unittest.main()
