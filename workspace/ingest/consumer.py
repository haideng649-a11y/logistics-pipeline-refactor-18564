"""Legacy scanner event ingestion module (contains intentional starter defects for refactoring).

Starter defects present in baseline workspace:
1. Coarsely deduplicates by waybill_id alone, swallowing legitimate subsequent SCAN_VOID events
   for an already-ingested waybill.
2. Does not verify payload fingerprints on duplicate keys or isolate conflicting payloads into
   quarantined_scan_events.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from common.db import DBConnection
from dispatch_api.schemas import compute_payload_fingerprint


def ingest_scan_event(conn: DBConnection, event: Mapping[str, Any]) -> dict[str, Any]:
    """Ingest a single raw scanner packet into raw_scan_events (legacy buggy implementation)."""
    waybill_id = str(event["waybill_id"])
    scan_seq = int(event["scan_seq"])
    event_type = str(event["event_type"])
    target_seq_raw = event.get("target_seq")
    target_seq = int(target_seq_raw) if target_seq_raw is not None and str(target_seq_raw) != "" else None
    hub_id = str(event["hub_id"])
    route_code = str(event["route_code"])
    pallet_count = int(event["pallet_count"])
    weight_kg = int(event["weight_kg"])
    event_ts = str(event["event_ts"])
    ingest_ts = str(event["ingest_ts"])
    payload_sha = compute_payload_fingerprint(event)

    # LEGACY DEFECT: deduplicating coarsely by waybill_id alone drops valid SCAN_VOID compensations
    # and ignores conflicting payloads on the same (waybill_id, scan_seq, event_type) key.
    existing = conn.fetchone(
        "SELECT event_id FROM raw_scan_events WHERE waybill_id = %s LIMIT 1",
        (waybill_id,),
    )
    if existing is not None:
        return {"status": "SKIPPED_WAYBILL_SEEN", "waybill_id": waybill_id}

    event_id = f"{waybill_id}:{scan_seq}:{event_type}"
    conn.execute(
        "INSERT INTO raw_scan_events ("
        "event_id, waybill_id, scan_seq, event_type, target_seq, hub_id, route_code, "
        "pallet_count, weight_kg, event_ts, ingest_ts, payload_sha256"
        ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            event_id,
            waybill_id,
            scan_seq,
            event_type,
            target_seq,
            hub_id,
            route_code,
            pallet_count,
            weight_kg,
            event_ts,
            ingest_ts,
            payload_sha,
        ),
    )
    return {"status": "ACCEPTED", "waybill_id": waybill_id, "event_id": event_id}


def ingest_batch(conn: DBConnection, events: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """Ingest a batch of scanner packets (legacy bulk wrapper preserving waybill_id-only bug)."""
    if not events:
        return {"accepted": 0, "deduped": 0, "quarantined": 0}

    accepted = 0
    deduped = 0
    with conn.transaction():
        seen_waybills = {
            str(r["waybill_id"])
            for r in conn.fetchall("SELECT DISTINCT waybill_id FROM raw_scan_events")
        }
        to_insert: list[tuple[Any, ...]] = []
        for ev in events:
            wb = str(ev["waybill_id"])
            if wb in seen_waybills:
                deduped += 1
                continue
            seen_waybills.add(wb)
            scan_seq = int(ev["scan_seq"])
            event_type = str(ev["event_type"])
            t_raw = ev.get("target_seq")
            t_seq = int(t_raw) if t_raw is not None and str(t_raw) != "" else None
            to_insert.append(
                (
                    f"{wb}:{scan_seq}:{event_type}",
                    wb,
                    scan_seq,
                    event_type,
                    t_seq,
                    str(ev["hub_id"]),
                    str(ev["route_code"]),
                    int(ev["pallet_count"]),
                    int(ev["weight_kg"]),
                    str(ev["event_ts"]),
                    str(ev["ingest_ts"]),
                    compute_payload_fingerprint(ev),
                )
            )
            accepted += 1

        if to_insert:
            conn.executemany(
                "INSERT INTO raw_scan_events ("
                "event_id, waybill_id, scan_seq, event_type, target_seq, hub_id, route_code, "
                "pallet_count, weight_kg, event_ts, ingest_ts, payload_sha256"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                to_insert,
            )

    return {"accepted": accepted, "deduped": deduped, "quarantined": 0}
