"""Reference Dispatch Manifest read service strictly pinned to active_manifest_pointer."""

from __future__ import annotations

from typing import Any

from common.db import ConservationInvariantError, DBConnection
from dispatch_api.schemas import compute_wave_digest


class ManifestTamperedError(ConservationInvariantError):
    """Raised when stored manifest rows diverge from active_manifest_pointer digest_sha256."""


def _read_single_wave_in_tx(
    conn: DBConnection,
    hub_id: str,
    wave_id: str,
    ptr_row: dict[str, Any] | None = None,
) -> dict[str, Any]:
    ptr = ptr_row or conn.fetchone(
        "SELECT active_rev, active_rev_num, digest_sha256 FROM active_manifest_pointer "
        "WHERE hub_id = %s AND wave_id = %s",
        (hub_id, wave_id),
    )
    if ptr is None:
        empty_digest = compute_wave_digest(hub_id, wave_id, [], [])
        return {
            "hub_id": hub_id,
            "wave_id": wave_id,
            "manifest_rev": "rev_000",
            "total_waybills": 0,
            "total_pallets": 0,
            "total_weight_kg": 0,
            "trucks": [],
            "waybills": [],
            "digest_sha256": empty_digest,
        }

    active_rev = str(ptr["active_rev"])
    expected_digest = str(ptr["digest_sha256"])

    trucks = conn.fetchall(
        "SELECT truck_seq, truck_id, route_code, capacity_kg, loaded_pallets, "
        "loaded_weight_kg, remaining_capacity_kg, waybill_count "
        "FROM manifest_truck_assignments "
        "WHERE hub_id = %s AND wave_id = %s AND manifest_rev = %s "
        "ORDER BY truck_seq ASC, truck_id ASC",
        (hub_id, wave_id, active_rev),
    )
    waybills = conn.fetchall(
        "SELECT waybill_id, truck_id, route_code, net_pallets, net_weight_kg, first_event_ts "
        "FROM manifest_waybill_items "
        "WHERE hub_id = %s AND wave_id = %s AND manifest_rev = %s "
        "ORDER BY first_event_ts ASC, waybill_id ASC",
        (hub_id, wave_id, active_rev),
    )
    actual_digest = compute_wave_digest(hub_id, wave_id, trucks, waybills)
    if actual_digest != expected_digest:
        raise ManifestTamperedError(
            f"Manifest integrity check failed for ({hub_id}, {wave_id}, {active_rev}): "
            f"expected {expected_digest}, computed {actual_digest}"
        )

    return {
        "hub_id": hub_id,
        "wave_id": wave_id,
        "manifest_rev": active_rev,
        "total_waybills": len(waybills),
        "total_pallets": sum(int(w["net_pallets"]) for w in waybills),
        "total_weight_kg": sum(int(w["net_weight_kg"]) for w in waybills),
        "trucks": trucks,
        "waybills": waybills,
        "digest_sha256": actual_digest,
    }


def get_published_manifest(
    conn: DBConnection,
    hub_id: str | None = None,
    wave_id: str | None = None,
) -> dict[str, Any]:
    """Read published dispatch manifest atomically via active_manifest_pointer."""
    with conn.transaction():
        if hub_id and wave_id:
            return _read_single_wave_in_tx(conn, hub_id, wave_id)

        clauses: list[str] = []
        params: list[Any] = []
        if hub_id:
            clauses.append("hub_id = %s")
            params.append(hub_id)
        if wave_id:
            clauses.append("wave_id = %s")
            params.append(wave_id)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        ptrs = conn.fetchall(
            f"SELECT hub_id, wave_id, active_rev, active_rev_num, digest_sha256 "
            f"FROM active_manifest_pointer {where_sql} ORDER BY hub_id ASC, wave_id ASC",
            params,
        )
        waves_out = [
            _read_single_wave_in_tx(conn, str(p["hub_id"]), str(p["wave_id"]), ptr_row=p)
            for p in ptrs
        ]
        return {
            "wave_count": len(waves_out),
            "total_waybills": sum(w["total_waybills"] for w in waves_out),
            "total_pallets": sum(w["total_pallets"] for w in waves_out),
            "total_weight_kg": sum(w["total_weight_kg"] for w in waves_out),
            "waves": waves_out,
        }
