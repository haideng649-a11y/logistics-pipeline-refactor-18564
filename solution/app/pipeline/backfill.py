"""Reference transactional backfill shard processor with atomic backfill_checkpoint(window_id, batch_token)
and SIGKILL-resilient idempotent stream recovery.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

from common.db import DBConnection, utc_now_iso
from common.streams import StreamBroker
from ingest.consumer import ingest_scan_event
from pipeline.reducer import derive_wave_id, recompute_wave_manifest

BACKFILL_STREAM_KEY = "logistics:backfill:shards"
BACKFILL_GROUP_NAME = "pipeline_backfill_workers"


def _maybe_wait_for_external_sigkill(hook_stage: str, batch_token: str) -> None:
    """Deterministic test synchronization barrier active ONLY when HARBOR_CRASH_POINT is set."""
    target = os.environ.get("HARBOR_CRASH_POINT", "").strip()
    sync_dir = os.environ.get("HARBOR_CRASH_SYNC_DIR", "").strip()
    if not target or not sync_dir:
        return
    if target == f"{hook_stage}:{batch_token}":
        flag_path = Path(sync_dir) / f"reached_{hook_stage}_{batch_token}.flag"
        flag_path.parent.mkdir(parents=True, exist_ok=True)
        flag_path.write_text("READY_FOR_SIGKILL\n", encoding="utf-8")
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            time.sleep(0.02)


def _resolve_affected_waves(
    conn: DBConnection,
    events: Sequence[Mapping[str, Any]],
) -> set[tuple[str, str]]:
    touched: set[tuple[str, str]] = set()
    waybills_by_hub: dict[str, set[str]] = {}
    for ev in events:
        hub_id = str(ev["hub_id"])
        touched.add((hub_id, derive_wave_id(str(ev["event_ts"]))))
        waybills_by_hub.setdefault(hub_id, set()).add(str(ev["waybill_id"]))

    # Include ALL existing SCAN_IN waves for every touched waybill (handles both cross-hour SCAN_VOID
    # and late-arriving earlier SCAN_IN migrating a waybill from a later wave to an earlier wave)
    for hub_id, wb_ids in waybills_by_hub.items():
        for wb_id in wb_ids:
            rows = conn.fetchall(
                "SELECT DISTINCT event_ts FROM raw_scan_events "
                "WHERE hub_id = %s AND waybill_id = %s AND event_type = 'SCAN_IN'",
                (hub_id, wb_id),
            )
            for r in rows:
                if r and r["event_ts"]:
                    touched.add((hub_id, derive_wave_id(str(r["event_ts"]))))
    return touched


def process_backfill_shard(
    conn: DBConnection,
    window_id: str,
    batch_token: str,
    events: Sequence[Mapping[str, Any]],
    *,
    simulate_step_delay_ms: int = 0,
) -> dict[str, Any]:
    """Atomically ingest backfill shard, publish affected wave revisions, and record backfill_checkpoint
    inside ONE single DB transaction (eliminating any intra-transaction commit gap).
    """
    with conn.transaction():
        lock_clause = " FOR UPDATE" if conn.backend == "postgres" else ""
        existing = conn.fetchone(
            f"SELECT window_id, batch_token, events_processed, events_accepted, "
            f"events_deduped, events_quarantined "
            f"FROM backfill_checkpoint WHERE window_id = %s AND batch_token = %s{lock_clause}",
            (window_id, batch_token),
        )
        if existing is not None:
            return {
                "status": "SKIPPED_ALREADY_COMMITTED",
                "window_id": window_id,
                "batch_token": batch_token,
                "events_processed": int(existing["events_processed"]),
                "events_accepted": int(existing["events_accepted"]),
                "events_deduped": int(existing["events_deduped"]),
                "events_quarantined": int(existing["events_quarantined"]),
            }

        accepted = 0
        deduped = 0
        quarantined = 0
        for ev in events:
            res = ingest_scan_event(conn, ev)
            st = res["status"]
            if st == "ACCEPTED":
                accepted += 1
            elif st == "DUPLICATE_IGNORED":
                deduped += 1
            elif st == "CONFLICT_QUARANTINED":
                quarantined += 1

        touched_waves = _resolve_affected_waves(conn, events)
        for hub_id, wave_id in sorted(touched_waves):
            recompute_wave_manifest(
                conn,
                hub_id,
                wave_id,
                simulate_step_delay_ms=simulate_step_delay_ms,
            )

        conn.execute(
            "INSERT INTO backfill_checkpoint ("
            "window_id, batch_token, events_processed, events_accepted, "
            "events_deduped, events_quarantined, committed_at_utc"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (
                window_id,
                batch_token,
                len(events),
                accepted,
                deduped,
                quarantined,
                utc_now_iso(),
            ),
        )

        # Pre-commit crash barrier: any SIGKILL here rolls back the entire shard + checkpoint atomically
        _maybe_wait_for_external_sigkill("pre_commit", batch_token)

    return {
        "status": "COMMITTED",
        "window_id": window_id,
        "batch_token": batch_token,
        "events_processed": len(events),
        "events_accepted": accepted,
        "events_deduped": deduped,
        "events_quarantined": quarantined,
    }


def drain_backfill_stream(
    conn: DBConnection,
    broker: StreamBroker,
    *,
    stream_key: str = BACKFILL_STREAM_KEY,
    group_name: str = BACKFILL_GROUP_NAME,
    consumer_name: str = "worker-1",
    max_batches: int = 1000,
    simulate_step_delay_ms: int = 0,
) -> list[dict[str, Any]]:
    """Drain pending + new backfill shards; XACK external stream strictly AFTER DB transaction commits."""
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
        # Post-commit / pre-XACK crash barrier: SIGKILL here causes redelivery on restart, safely skipped via backfill_checkpoint
        _maybe_wait_for_external_sigkill("post_commit_pre_ack", batch_token)
        broker.xack(stream_key, group_name, entry.msg_id)
        results.append(res)
    return results
