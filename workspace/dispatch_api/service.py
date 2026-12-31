"""Legacy Dispatch Manifest query service (contains intentional non-atomic read defect).

Starter defect present in baseline workspace:
Reads `manifest_revisions`, `manifest_truck_assignments`, and `manifest_waybill_items` directly
across separate queries without joining on `active_manifest_pointer` inside a single snapshot
transaction, exposing empty/partial manifests during concurrent backfill overwrites.
"""

from __future__ import annotations

from typing import Any

from common.db import DBConnection
from dispatch_api.schemas import compute_wave_digest


def get_published_manifest(
    conn: DBConnection,
    hub_id: str | None = None,
    wave_id: str | None = None,
) -> dict[str, Any]:
    """Return dispatch manifest JSON payload for GET /api/v1/dispatch/manifest."""
    if hub_id and wave_id:
        # LEGACY DEFECT: queries mutable rows directly across separate reads without atomic pointer isolation
        rev_row = conn.fetchone(
            "SELECT hub_id, wave_id, manifest_rev, rev_num FROM manifest_revisions "
            "WHERE hub_id = %s AND wave_id = %s ORDER BY rev_num DESC LIMIT 1",
            (hub_id, wave_id),
        )
        manifest_rev = str(rev_row["manifest_rev"]) if rev_row else "rev_000"
        trucks = conn.fetchall(
            "SELECT truck_seq, truck_id, route_code, capacity_kg, loaded_pallets, "
            "loaded_weight_kg, remaining_capacity_kg, waybill_count "
            "FROM manifest_truck_assignments WHERE hub_id = %s AND wave_id = %s "
            "ORDER BY truck_seq ASC, truck_id ASC",
            (hub_id, wave_id),
        )
        waybills = conn.fetchall(
            "SELECT waybill_id, truck_id, route_code, net_pallets, net_weight_kg, first_event_ts "
            "FROM manifest_waybill_items WHERE hub_id = %s AND wave_id = %s "
            "ORDER BY first_event_ts ASC, waybill_id ASC",
            (hub_id, wave_id),
        )
        live_digest = compute_wave_digest(hub_id, wave_id, trucks, waybills)
        return {
            "hub_id": hub_id,
            "wave_id": wave_id,
            "manifest_rev": manifest_rev,
            "total_waybills": len(waybills),
            "total_pallets": sum(int(w["net_pallets"]) for w in waybills),
            "total_weight_kg": sum(int(w["net_weight_kg"]) for w in waybills),
            "trucks": trucks,
            "waybills": waybills,
            "digest_sha256": live_digest,
        }

    # Multi-wave summary response
    clauses: list[str] = []
    params: list[Any] = []
    if hub_id:
        clauses.append("hub_id = %s")
        params.append(hub_id)
    if wave_id:
        clauses.append("wave_id = %s")
        params.append(wave_id)
    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    pairs = conn.fetchall(
        f"SELECT DISTINCT hub_id, wave_id FROM manifest_revisions {where_sql} ORDER BY hub_id ASC, wave_id ASC",
        params,
    )
    waves_out = [get_published_manifest(conn, str(p["hub_id"]), str(p["wave_id"])) for p in pairs]
    return {
        "wave_count": len(waves_out),
        "total_waybills": sum(w["total_waybills"] for w in waves_out),
        "total_pallets": sum(w["total_pallets"] for w in waves_out),
        "total_weight_kg": sum(w["total_weight_kg"] for w in waves_out),
        "waves": waves_out,
    }
