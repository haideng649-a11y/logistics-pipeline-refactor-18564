"""Legacy night backfill shard processor (contains intentional starter defects for refactoring).

Starter defects present in baseline workspace:
1. Bypasses unified event ledger deduplication during backfill by generating synthetic backfill event IDs
   and appending duplicate rows on replay/late backfill, causing real-time + backfill double counting.
2. Commits per-event without an atomic transactional `backfill_checkpoint(window_id, batch_token)`, so
   SIGKILL before shard completion or after DB commit (before stream XACK) causes partial or duplicate state.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

from common.db import DBConnection
from common.streams import StreamBroker
from dispatch_api.schemas import compute_payload_fingerprint
from pipeline.reducer import derive_wave_id, recompute_wave_manifest

BACKFILL_STREAM_KEY = "logistics:backfill:shards"
BACKFILL_GROUP_NAME = "pipeline_backfill_workers"


def _maybe_Wait_for_external_sigkill(hook_stage: str, batch_token: str) -> None:
    """Deterministic synchronization barrier used ONLY when host test harness sets HARBOR_CRASH_POINT."""
    target = os.environ.get("HARBOR_CRASH_POINT", "").strip()
    sync_dir = os.environ.get("HARBOR_CRASH_SYNC_DIR", "").strip()
    if not target or not sync_dir:
        return
    if target == f"{hook_stage}:{batch_token}":
        flag_path = Path(sync_dir) / f"reached_{hook_stage}_{batch_token}.flag"
        flag_path.parent.mkdir(parents=True, exist_ok=True)
        flag_path.write_text("READY_FOR_SIGKILL\n", encoding="utf-8")
        # Wait for external test controller to send OS SIGKILL (-9)
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            time.sleep(0.02)


def process_backfill_shard(
    conn: DBConnection,
    window_id: str,
    batch_token: str,
    events: Sequence[Mapping[str, Any]],
    *,
    simulate_step_delay_ms: int = 0,
) -> dict[str, Any]:
    """Process one backfill shard (legacy non-transactional, non-idempotent implementation)."""
    touched_waves: set[tuple[str, str]] = set()
    accepted = 0

    for idx, ev in enumerate(events):
        wb = str(ev["waybill_id"])
        # LEGACY DEFECT: commits partial events before crash barrier and fabricates unique IDs/seq offsets
        # bypassing deduplication against real-time ledger & retries!
        synthetic_seq = int(ev["scan_seq"]) + 100000 + int(time.time() * 1000) % 90000 + idx
        event_type = str(ev["event_type"])
        t_raw = ev.get("target_seq")
        t_seq = int(t_raw) if t_raw is not None and str(t_raw) != "" else None
        hub_id = str(ev["hub_id"])
        event_ts = str(ev["event_ts"])
        ingest_ts = str(ev["ingest_ts"])

        with conn.transaction():
            conn.execute(
                "INSERT INTO raw_scan_events ("
                "event_id, waybill_id, scan_seq, event_type, target_seq, hub_id, route_code, "
                "pallet_count, weight_kg, event_ts, ingest_ts, payload_sha256"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    f"bf:{batch_token}:{idx}:{wb}:{synthetic_seq}",
                    wb,
                    synthetic_seq,
                    event_type,
                    t_seq,
                    hub_id,
                    str(ev["route_code"]),
                    int(ev["pallet_count"]),
                    int(ev["weight_kg"]),
                    event_ts,
                    ingest_ts,
                    compute_payload_fingerprint(ev),
                ),
            )
        accepted += 1
        touched_waves.add((hub_id, derive_wave_id(event_ts)))
        if idx == max(0, len(events) // 2 - 1):
            _maybe_Wait_for_external_sigkill("pre_commit", batch_token)

    for hub_id, wave_id in sorted(touched_waves):
        recompute_wave_manifest(conn, hub_id, wave_id, simulate_step_delay_ms=simulate_step_delay_ms)

    # Note: legacy code never writes backfill_checkpoint atomically, so crash after commit before XACK duplicates!
    return {
        "status": "APPLIED_LEGACY",
        "window_id": window_id,
        "batch_token": batch_token,
        "events_processed": len(events),
        "events_accepted": accepted,
        "events_deduped": 0,
        "events_quarantined": 0,
    }


def drain_backfill_stream(
    conn: DBConnection,
    broker: StreamBroker,
    *,
    stream_key: str = BACKFILL_STREAM_KEY,
    group_name: str = BACKFILL_GROUP_NAME,
    consumer_name: str = "worker-1",
    max_batches: int = 100,
    simulate_step_delay_ms: int = 0,
) -> list[dict[str, Any]]:
    """Consume pending + new backfill shards from StreamBroker and XACK after DB processing."""
    results: list[dict[str, Any]] = []
    for _ in range(max_batches):
        entries = broker.xreadgroup(group_name, consumer_name, stream_key, count=1, reclaim_pending=True)
        if not entries:
            break
        entry = entries[0]
        window_id = str(entry.fields["window_id"])
        batch_token = str(entry.fields["batch_token"])
        raw_events = entry.fields["events"]
        events = json.loads(raw_events) if isinstance(raw_events, str) else list(raw_events)

        res = process_backfill_shard(
            conn,
            window_id,
            batch_token,
            events,
            simulate_step_delay_ms=simulate_step_delay_ms,
        )
        # Crash barrier AFTER DB commit and BEFORE external stream XACK
        _maybe_Wait_for_external_sigkill("post_commit_pre_ack", batch_token)
        broker.xack(stream_key, group_name, entry.msg_id)
        results.append(res)
    return results
