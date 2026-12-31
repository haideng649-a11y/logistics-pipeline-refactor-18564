"""Canonical Dispatch Manifest JSON contract and deterministic SHA-256 digest function."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Mapping, Sequence


def compute_wave_digest(
    hub_id: str,
    wave_id: str,
    trucks: Sequence[Mapping[str, Any]],
    waybills: Sequence[Mapping[str, Any]],
) -> str:
    """Compute canonical SHA-256 digest over a (hub_id, wave_id) dispatch manifest snapshot.

    Excludes volatile runtime timestamps so 3x cold starts and independent verifier_ro
    re-derivations produce identical digests.
    """
    norm_trucks = sorted(
        (
            {
                "truck_id": str(t["truck_id"]),
                "truck_seq": int(t["truck_seq"]),
                "route_code": str(t["route_code"]),
                "capacity_kg": int(t["capacity_kg"]),
                "loaded_pallets": int(t["loaded_pallets"]),
                "loaded_weight_kg": int(t["loaded_weight_kg"]),
                "remaining_capacity_kg": int(t["remaining_capacity_kg"]),
                "waybill_count": int(t["waybill_count"]),
            }
            for t in trucks
            if int(t.get("loaded_weight_kg", 0)) > 0 or int(t.get("waybill_count", 0)) > 0 or int(t.get("truck_seq", 0)) <= 999
        ),
        key=lambda x: (x["truck_seq"], x["truck_id"]),
    )
    norm_waybills = sorted(
        (
            {
                "waybill_id": str(w["waybill_id"]),
                "truck_id": str(w["truck_id"]),
                "route_code": str(w["route_code"]),
                "net_pallets": int(w["net_pallets"]),
                "net_weight_kg": int(w["net_weight_kg"]),
            }
            for w in waybills
        ),
        key=lambda x: x["waybill_id"],
    )
    canonical_obj = {
        "hub_id": str(hub_id),
        "wave_id": str(wave_id),
        "trucks": norm_trucks,
        "waybills": norm_waybills,
    }
    raw = json.dumps(canonical_obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def compute_payload_fingerprint(event: Mapping[str, Any]) -> str:
    """Canonical payload fingerprint for detecting idempotent scanner duplicates vs tampered payload conflicts."""
    target_seq = event.get("target_seq")
    canonical = {
        "waybill_id": str(event["waybill_id"]),
        "scan_seq": int(event["scan_seq"]),
        "event_type": str(event["event_type"]),
        "target_seq": int(target_seq) if target_seq is not None and str(target_seq) != "" else None,
        "hub_id": str(event["hub_id"]),
        "route_code": str(event["route_code"]),
        "pallet_count": int(event["pallet_count"]),
        "weight_kg": int(event["weight_kg"]),
        "event_ts": str(event["event_ts"]),
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()
