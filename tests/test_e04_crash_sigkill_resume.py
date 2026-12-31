"""E04 Black-Box Verification: Transactional Backfill Checkpoints & Real OS SIGKILL Crash-Resume."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
import unittest
from pathlib import Path
from typing import Any

from tests._helpers import (
    ACTIVE_WORKSPACE,
    StreamBroker,
    connect_db,
    connect_verifier_ro,
    http_get_manifest,
    isolated_env,
    running_dispatch_http,
)

from pipeline.backfill import BACKFILL_STREAM_KEY, drain_backfill_stream, process_backfill_shard  # noqa: E402


def _build_four_crash_test_shards() -> list[tuple[str, str, list[dict[str, Any]]]]:
    """Build 4 deterministic backfill shards containing SCAN_IN, duplicates, and SCAN_VOID deductions."""
    return [
        (
            "WIN-CRASH-W19",
            "SHARD-01",
            [
                {
                    "waybill_id": "WB-CR-101",
                    "scan_seq": 1,
                    "event_type": "SCAN_IN",
                    "target_seq": None,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 4,
                    "weight_kg": 2000,
                    "event_ts": "2026-12-30T19:05:00Z",
                    "ingest_ts": "2026-12-31T00:20:00Z",
                },
                {
                    "waybill_id": "WB-CR-102",
                    "scan_seq": 1,
                    "event_type": "SCAN_IN",
                    "target_seq": None,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 3,
                    "weight_kg": 1800,
                    "event_ts": "2026-12-30T19:10:00Z",
                    "ingest_ts": "2026-12-31T00:20:01Z",
                },
            ],
        ),
        (
            "WIN-CRASH-W19",
            "SHARD-02",
            [
                {
                    "waybill_id": "WB-CR-103",
                    "scan_seq": 1,
                    "event_type": "SCAN_IN",
                    "target_seq": None,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 4,
                    "weight_kg": 2200,
                    "event_ts": "2026-12-30T19:15:00Z",
                    "ingest_ts": "2026-12-31T00:21:00Z",
                },
                {
                    "waybill_id": "WB-CR-101",
                    "scan_seq": 2,
                    "event_type": "SCAN_VOID",
                    "target_seq": 1,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 1,
                    "weight_kg": 500,
                    "event_ts": "2026-12-30T19:18:00Z",
                    "ingest_ts": "2026-12-31T00:21:02Z",
                },
            ],
        ),
        (
            "WIN-CRASH-W19",
            "SHARD-03",
            [
                {
                    "waybill_id": "WB-CR-104",
                    "scan_seq": 1,
                    "event_type": "SCAN_IN",
                    "target_seq": None,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 2,
                    "weight_kg": 1500,
                    "event_ts": "2026-12-30T19:25:00Z",
                    "ingest_ts": "2026-12-31T00:22:00Z",
                },
                {
                    "waybill_id": "WB-CR-102",
                    "scan_seq": 2,
                    "event_type": "SCAN_VOID",
                    "target_seq": 1,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 1,
                    "weight_kg": 600,
                    "event_ts": "2026-12-30T19:30:00Z",
                    "ingest_ts": "2026-12-31T00:22:01Z",
                },
            ],
        ),
        (
            "WIN-CRASH-W19",
            "SHARD-04",
            [
                {
                    "waybill_id": "WB-CR-105",
                    "scan_seq": 1,
                    "event_type": "SCAN_IN",
                    "target_seq": None,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 2,
                    "weight_kg": 1100,
                    "event_ts": "2026-12-30T19:40:00Z",
                    "ingest_ts": "2026-12-31T00:23:00Z",
                },
                # Duplicate resend of WB-CR-103 scan_seq=1
                {
                    "waybill_id": "WB-CR-103",
                    "scan_seq": 1,
                    "event_type": "SCAN_IN",
                    "target_seq": None,
                    "hub_id": "HUB-SH",
                    "route_code": "HUB-SH->HUB-SZ",
                    "pallet_count": 4,
                    "weight_kg": 2200,
                    "event_ts": "2026-12-30T19:15:00Z",
                    "ingest_ts": "2026-12-31T00:23:05Z",
                },
            ],
        ),
    ]


def _setup_fleet_and_shards(db_url: str, redis_url: str) -> StreamBroker:
    broker = StreamBroker(redis_url, db_url=db_url)
    broker.reset_stream(BACKFILL_STREAM_KEY)
    with connect_db(db_url) as conn:
        with conn.transaction():
            for seq in (1, 2, 3):
                conn.execute(
                    "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
                    "VALUES (%s, %s, %s, %s, %s, %s)",
                    ("HUB-SH", "W19", seq, f"TRK-W19-0{seq}", "HUB-SH->HUB-SZ", 5000),
                )
    for win_id, btok, evs in _build_four_crash_test_shards():
        broker.xadd(BACKFILL_STREAM_KEY, {"window_id": win_id, "batch_token": btok, "events": evs})
    return broker


def _spawn_worker_and_sigkill_at(
    db_url: str,
    redis_url: str,
    sync_dir: Path,
    hook_stage: str,
    batch_token: str,
) -> int:
    flag_file = sync_dir / f"reached_{hook_stage}_{batch_token}.flag"
    if flag_file.exists():
        flag_file.unlink()

    env = dict(os.environ)
    env["HARBOR_WORKSPACE_DIR"] = str(ACTIVE_WORKSPACE)
    env["PYTHONPATH"] = str(ACTIVE_WORKSPACE)
    env["DATABASE_URL"] = db_url
    env["REDIS_URL"] = redis_url
    env["HARBOR_CRASH_SYNC_DIR"] = str(sync_dir)
    env["HARBOR_CRASH_POINT"] = f"{hook_stage}:{batch_token}"

    proc = subprocess.Popen(
        [sys.executable, "-m", "pipeline.worker", "--once"],
        cwd=str(ACTIVE_WORKSPACE),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    deadline = time.monotonic() + 8.0
    reached = False
    while time.monotonic() < deadline:
        if flag_file.exists():
            reached = True
            break
        if proc.poll() is not None:
            break
        time.sleep(0.015)

    if reached and proc.poll() is None:
        os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=5.0)
    return int(proc.returncode)


class TestE04CrashSigkillResume(unittest.TestCase):
    def test_sigkill_pre_commit_shard2_and_post_commit_pre_ack_shard3_exact_idempotency(self) -> None:
        """Send real OS SIGKILL (-9) to worker subprocess:
        1. Before DB commit of SHARD-02 -> uncommitted shard must roll back 100% cleanly (zero partial events).
        2. After DB commit of SHARD-03 + backfill_checkpoint, BEFORE stream XACK -> redelivered SHARD-03 on
           restart must be skipped via backfill_checkpoint with zero duplicate events or double deductions.
        Final state must match fault-free execution 100%.
        """
        # 1. Fault-free control run
        with isolated_env() as (ctrl_db_url, ctrl_redis_url, _ctrl_tmp):
            ctrl_broker = _setup_fleet_and_shards(ctrl_db_url, ctrl_redis_url)
            with connect_db(ctrl_db_url) as conn:
                drain_backfill_stream(conn, ctrl_broker, max_batches=10)
            with running_dispatch_http(ctrl_db_url) as ctrl_ep:
                st_ctrl, ctrl_manifest = http_get_manifest(ctrl_ep, hub_id="HUB-SH", wave_id="W19")
                self.assertEqual(st_ctrl, 200)

        # 2. Fault-injected real SIGKILL run
        with isolated_env() as (db_url, redis_url, tmp_dir):
            _setup_fleet_and_shards(db_url, redis_url)

            # Crash 1: SIGKILL right before SHARD-02 DB commit
            rc1 = _spawn_worker_and_sigkill_at(db_url, redis_url, tmp_dir, "pre_commit", "SHARD-02")
            self.assertEqual(rc1, -int(signal.SIGKILL), f"Expected SIGKILL (-9) on SHARD-02 pre_commit, got {rc1}")

            # Verify SHARD-01 committed cleanly, while SHARD-02 rolled back completely (zero partial events!)
            with connect_verifier_ro(db_url) as ro_conn:
                ckpts_after_c1 = [
                    r["batch_token"]
                    for r in ro_conn.fetchall("SELECT batch_token FROM backfill_checkpoint ORDER BY batch_token ASC")
                ]
                self.assertEqual(ckpts_after_c1, ["SHARD-01"])
                partial_s2 = ro_conn.fetchall(
                    "SELECT waybill_id FROM raw_scan_events WHERE waybill_id = %s",
                    ("WB-CR-103",),
                )
                self.assertEqual(
                    partial_s2,
                    [],
                    "Pre-commit SIGKILL leaked partial uncommitted events from SHARD-02 into raw_scan_events!",
                )

            # Crash 2: Restart worker; it replays SHARD-02 cleanly, commits SHARD-03 + checkpoint, then gets SIGKILL before XACK!
            rc2 = _spawn_worker_and_sigkill_at(db_url, redis_url, tmp_dir, "post_commit_pre_ack", "SHARD-03")
            self.assertEqual(
                rc2,
                -int(signal.SIGKILL),
                f"Expected SIGKILL (-9) on SHARD-03 post_commit_pre_ack, got {rc2}",
            )

            with connect_verifier_ro(db_url) as ro_conn:
                ckpts_after_c2 = [
                    r["batch_token"]
                    for r in ro_conn.fetchall("SELECT batch_token FROM backfill_checkpoint ORDER BY batch_token ASC")
                ]
                self.assertEqual(ckpts_after_c2, ["SHARD-01", "SHARD-02", "SHARD-03"])

            # Final clean restart: redelivers un-XACKed SHARD-03 (must skip via checkpoint!) and commits SHARD-04
            clean_env = dict(os.environ)
            clean_env["HARBOR_WORKSPACE_DIR"] = str(ACTIVE_WORKSPACE)
            clean_env["PYTHONPATH"] = str(ACTIVE_WORKSPACE)
            clean_env["DATABASE_URL"] = db_url
            clean_env["REDIS_URL"] = redis_url
            clean_env.pop("HARBOR_CRASH_POINT", None)
            clean_env.pop("HARBOR_CRASH_SYNC_DIR", None)

            res_final = subprocess.run(
                [sys.executable, "-m", "pipeline.worker", "--once"],
                cwd=str(ACTIVE_WORKSPACE),
                env=clean_env,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(res_final.returncode, 0, res_final.stderr)

            # Verify final checkpoints, ledger row count, and manifest match fault-free control 100%
            with connect_verifier_ro(db_url) as ro_conn:
                final_ckpts = [
                    r["batch_token"]
                    for r in ro_conn.fetchall("SELECT batch_token FROM backfill_checkpoint ORDER BY batch_token ASC")
                ]
                self.assertEqual(final_ckpts, ["SHARD-01", "SHARD-02", "SHARD-03", "SHARD-04"])
                total_ledger = ro_conn.fetchone("SELECT COUNT(*) AS cnt FROM raw_scan_events")
                # 5 unique SCAN_IN (101..105) + 2 unique SCAN_VOID (101, 102) = 7 immutable rows!
                self.assertEqual(int(total_ledger["cnt"]), 7)

            with running_dispatch_http(db_url) as ep:
                st, crash_manifest = http_get_manifest(ep, hub_id="HUB-SH", wave_id="W19")
                self.assertEqual(st, 200)
                # Expected net: 101(2000-500=1500) + 102(1800-600=1200) + 103(2200) + 104(1500) + 105(1100) = 7500 kg
                self.assertEqual(crash_manifest["total_weight_kg"], 7500)
                self.assertEqual(crash_manifest["total_weight_kg"], ctrl_manifest["total_weight_kg"])
                self.assertEqual(crash_manifest["total_pallets"], ctrl_manifest["total_pallets"])
                self.assertEqual(crash_manifest["digest_sha256"], ctrl_manifest["digest_sha256"])

    def test_cross_hour_scan_void_backfill_recomputes_origin_wave(self) -> None:
        """A SCAN_VOID arriving in a later hour (W20) for a W19 SCAN_IN must recompute origin wave W19."""
        with isolated_env() as (db_url, _redis_url, _tmp):
            with connect_db(db_url) as conn:
                conn.execute(
                    "INSERT INTO fleet_trucks (hub_id, wave_id, truck_seq, truck_id, route_code, capacity_kg) "
                    "VALUES (%s, %s, %s, %s, %s, %s)",
                    ("HUB-SH", "W19", 1, "TRK-W19-X1", "HUB-SH->HUB-SZ", 5000),
                )
                conn.commit()
                process_backfill_shard(
                    conn,
                    "WIN-XHR",
                    "SHARD-X1",
                    [
                        {
                            "waybill_id": "WB-XHR-01",
                            "scan_seq": 1,
                            "event_type": "SCAN_IN",
                            "target_seq": None,
                            "hub_id": "HUB-SH",
                            "route_code": "HUB-SH->HUB-SZ",
                            "pallet_count": 3,
                            "weight_kg": 1500,
                            "event_ts": "2026-12-30T19:50:00Z",
                            "ingest_ts": "2026-12-30T19:50:01Z",
                        }
                    ],
                )
                process_backfill_shard(
                    conn,
                    "WIN-XHR",
                    "SHARD-X2",
                    [
                        {
                            "waybill_id": "WB-XHR-01",
                            "scan_seq": 2,
                            "event_type": "SCAN_VOID",
                            "target_seq": 1,
                            "hub_id": "HUB-SH",
                            "route_code": "HUB-SH->HUB-SZ",
                            "pallet_count": 1,
                            "weight_kg": 500,
                            "event_ts": "2026-12-30T20:10:00Z",
                            "ingest_ts": "2026-12-30T20:10:01Z",
                        }
                    ],
                )
            with running_dispatch_http(db_url) as ep:
                st, m = http_get_manifest(ep, hub_id="HUB-SH", wave_id="W19")
                self.assertEqual(st, 200)
                self.assertEqual(m["total_weight_kg"], 1000)
                self.assertEqual(m["total_pallets"], 2)


if __name__ == "__main__":
    unittest.main()
