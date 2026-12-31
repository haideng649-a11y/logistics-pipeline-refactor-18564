"""Reference immutable event ledger ingestion with (waybill_id, scan_seq, event_type) idempotency
and conflicting-payload quarantine isolation.
"""

from __future__ import annotations

import hashlib
from typing import Any, Mapping, Sequence

from common.db import DBConnection
from dispatch_api.schemas import compute_payload_fingerprint

VALID_EVENT_TYPES = {"SCAN_IN", "SCAN_VOID"}


def _validate_and_normalize_event(event: Mapping[str, Any]) -> dict[str, Any]:
    waybill_id = str(event["waybill_id"]).strip()
    if not waybill_id:
        raise ValueError("waybill_id must be non-empty")

    raw_seq = event["scan_seq"]
    if isinstance(raw_seq, bool) or not isinstance(raw_seq, int) and not str(raw_seq).isdigit():
        raise ValueError(f"Invalid scan_seq: {raw_seq!r}")
    scan_seq = int(raw_seq)

    event_type = str(event["event_type"]).strip()
    if event_type not in VALID_EVENT_TYPES:
        raise ValueError(f"Unsupported event_type: {event_type!r}")

    target_raw = event.get("target_seq")
    target_seq = int(target_raw) if target_raw is not None and str(target_raw) != "" else None
    if event_type == "SCAN_VOID" and target_seq is None:
        raise ValueError("SCAN_VOID requires non-null target_seq")

    raw_pallets = event["pallet_count"]
    raw_weight = event["weight_kg"]
    if isinstance(raw_pallets, (bool, float)) or isinstance(raw_weight, (bool, float)):
        raise ValueError("pallet_count and weight_kg must be strict integers")
    pallet_count = int(raw_pallets)
    weight_kg = int(raw_weight)
    if pallet_count <= 0 or weight_kg <= 0:
        raise ValueError("pallet_count and weight_kg must be positive integers")

    norm = {
        "waybill_id": waybill_id,
        "scan_seq": scan_seq,
        "event_type": event_type,
        "target_seq": target_seq,
        "hub_id": str(event["hub_id"]).strip(),
        "route_code": str(event["route_code"]).strip(),
        "pallet_count": pallet_count,
        "weight_kg": weight_kg,
        "event_ts": str(event["event_ts"]).strip(),
        "ingest_ts": str(event["ingest_ts"]).strip(),
    }
    norm["payload_sha256"] = compute_payload_fingerprint(norm)
    return norm


def _quarantine_id_for(norm: Mapping[str, Any], existing_sha: str) -> str:
    seed_str = f"{norm['waybill_id']}:{norm['scan_seq']}:{norm['event_type']}:{norm['payload_sha256']}:{existing_sha}"
    return hashlib.sha256(seed_str.encode("utf-8")).hexdigest()[:32]


def ingest_scan_event(conn: DBConnection, event: Mapping[str, Any]) -> dict[str, Any]:
    """Append event to immutable raw_scan_events ledger, deduplicating identical retries and quarantining conflicts."""
    norm = _validate_and_normalize_event(event)
    wb = norm["waybill_id"]
    seq = norm["scan_seq"]
    etype = norm["event_type"]
    payload_sha = norm["payload_sha256"]

    with conn.transaction():
        existing = conn.fetchone(
            "SELECT event_id, payload_sha256 FROM raw_scan_events "
            "WHERE waybill_id = %s AND scan_seq = %s AND event_type = %s",
            (wb, seq, etype),
        )
        if existing is not None:
            existing_sha = str(existing["payload_sha256"])
            if existing_sha == payload_sha:
                return {
                    "status": "DUPLICATE_IGNORED",
                    "waybill_id": wb,
                    "event_id": str(existing["event_id"]),
                }
            qid = _quarantine_id_for(norm, existing_sha)
            already_q = conn.fetchone(
                "SELECT quarantine_id FROM quarantined_scan_events WHERE quarantine_id = %s",
                (qid,),
            )
            if already_q is None:
                conn.execute(
                    "INSERT INTO quarantined_scan_events ("
                    "quarantine_id, waybill_id, scan_seq, event_type, target_seq, hub_id, route_code, "
                    "pallet_count, weight_kg, event_ts, ingest_ts, payload_sha256, existing_payload_sha256, reason"
                    ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        qid,
                        wb,
                        seq,
                        etype,
                        norm["target_seq"],
                        norm["hub_id"],
                        norm["route_code"],
                        norm["pallet_count"],
                        norm["weight_kg"],
                        norm["event_ts"],
                        norm["ingest_ts"],
                        payload_sha,
                        existing_sha,
                        "CONFLICTING_PAYLOAD_SAME_KEY",
                    ),
                )
            return {
                "status": "CONFLICT_QUARANTINED",
                "waybill_id": wb,
                "quarantine_id": qid,
            }

        event_id = f"{wb}:{seq}:{etype}"
        conn.execute(
            "INSERT INTO raw_scan_events ("
            "event_id, waybill_id, scan_seq, event_type, target_seq, hub_id, route_code, "
            "pallet_count, weight_kg, event_ts, ingest_ts, payload_sha256"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                event_id,
                wb,
                seq,
                etype,
                norm["target_seq"],
                norm["hub_id"],
                norm["route_code"],
                norm["pallet_count"],
                norm["weight_kg"],
                norm["event_ts"],
                norm["ingest_ts"],
                payload_sha,
            ),
        )
        return {"status": "ACCEPTED", "waybill_id": wb, "event_id": event_id}


def ingest_batch(conn: DBConnection, events: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """Fast bulk transactional ingestion with exact (waybill_id, scan_seq, event_type) idempotency & conflict quarantine."""
    if not events:
        return {"accepted": 0, "deduped": 0, "quarantined": 0}

    normalized = [_validate_and_normalize_event(ev) for ev in events]
    accepted = 0
    deduped = 0
    quarantined = 0

    with conn.transaction():
        existing_map: dict[tuple[str, int, str], str] = {
            (str(r["waybill_id"]), int(r["scan_seq"]), str(r["event_type"])): str(r["payload_sha256"])
            for r in conn.fetchall("SELECT waybill_id, scan_seq, event_type, payload_sha256 FROM raw_scan_events")
        }
        existing_qids: set[str] = {
            str(r["quarantine_id"])
            for r in conn.fetchall("SELECT quarantine_id FROM quarantined_scan_events")
        }

        to_insert: list[tuple[Any, ...]] = []
        to_quarantine: list[tuple[Any, ...]] = []

        for norm in normalized:
            key = (norm["waybill_id"], norm["scan_seq"], norm["event_type"])
            psha = norm["payload_sha256"]
            if key in existing_map:
                prev_sha = existing_map[key]
                if prev_sha == psha:
                    deduped += 1
                else:
                    qid = _quarantine_id_for(norm, prev_sha)
                    if qid not in existing_qids:
                        existing_qids.add(qid)
                        to_quarantine.append(
                            (
                                qid,
                                norm["waybill_id"],
                                norm["scan_seq"],
                                norm["event_type"],
                                norm["target_seq"],
                                norm["hub_id"],
                                norm["route_code"],
                                norm["pallet_count"],
                                norm["weight_kg"],
                                norm["event_ts"],
                                norm["ingest_ts"],
                                psha,
                                prev_sha,
                                "CONFLICTING_PAYLOAD_SAME_KEY",
                            )
                        )
                    quarantined += 1
                continue

            existing_map[key] = psha
            event_id = f"{norm['waybill_id']}:{norm['scan_seq']}:{norm['event_type']}"
            to_insert.append(
                (
                    event_id,
                    norm["waybill_id"],
                    norm["scan_seq"],
                    norm["event_type"],
                    norm["target_seq"],
                    norm["hub_id"],
                    norm["route_code"],
                    norm["pallet_count"],
                    norm["weight_kg"],
                    norm["event_ts"],
                    norm["ingest_ts"],
                    psha,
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
        if to_quarantine:
            conn.executemany(
                "INSERT INTO quarantined_scan_events ("
                "quarantine_id, waybill_id, scan_seq, event_type, target_seq, hub_id, route_code, "
                "pallet_count, weight_kg, event_ts, ingest_ts, payload_sha256, existing_payload_sha256, reason"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                to_quarantine,
            )

    return {"accepted": accepted, "deduped": deduped, "quarantined": quarantined}
