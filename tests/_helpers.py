"""Shared black-box grading helpers (strictly read-only verifier_ro derivation & HTTP client).

Zero imports from solution/: interacts exclusively with the candidate workspace modules,
HTTP GET /api/v1/dispatch/manifest, and read-only verifier_ro DB queries.
"""

from __future__ import annotations

import contextlib
import http.client
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any, Iterator, Mapping, Sequence
from urllib.parse import urlencode

REPO_ROOT = Path(__file__).resolve().parent.parent
ACTIVE_WORKSPACE = Path(os.environ.get("HARBOR_WORKSPACE_DIR", REPO_ROOT / "workspace")).resolve()
if str(ACTIVE_WORKSPACE) not in sys.path:
    sys.path.insert(0, str(ACTIVE_WORKSPACE))

from common.db import DBConnection, apply_migrations, connect_db, reset_all_tables  # noqa: E402
from common.streams import StreamBroker  # noqa: E402
from dispatch_api.schemas import compute_wave_digest  # noqa: E402
from dispatch_api.server import start_background_http_server  # noqa: E402


@contextlib.contextmanager
def isolated_env() -> Iterator[tuple[str, str, Path]]:
    """Provide an isolated temporary SQLite DB + Stream DB (or clean external PG/Redis if HARBOR_USE_EXTERNAL_SERVICES=1)."""
    if os.environ.get("HARBOR_USE_EXTERNAL_SERVICES") == "1" and os.environ.get("DATABASE_URL", "").startswith("postgres"):
        db_url = os.environ["DATABASE_URL"]
        redis_url = os.environ.get("REDIS_URL", "redis://redis:6379/0")
        with tempfile.TemporaryDirectory(prefix="harbor_sync_") as tmp:
            with connect_db(db_url) as conn:
                apply_migrations(conn, ACTIVE_WORKSPACE / "migrations")
                reset_all_tables(conn)
            try:
                import redis as redis_lib
                rclient = redis_lib.Redis.from_url(redis_url, decode_responses=True)
                rclient.delete("logistics:backfill:shards")
            except Exception:
                pass
            yield db_url, redis_url, Path(tmp)
        return

    with tempfile.TemporaryDirectory(prefix="harbor_18564_") as tmp:
        tpath = Path(tmp)
        db_url = f"sqlite:///{tpath / 'dispatch.sqlite3'}"
        redis_url = f"sqlite:///{tpath / 'streams.sqlite3'}"
        with connect_db(db_url) as conn:
            apply_migrations(conn, ACTIVE_WORKSPACE / "migrations")
        yield db_url, redis_url, tpath


def http_get_manifest(
    endpoint: str,
    *,
    hub_id: str | None = None,
    wave_id: str | None = None,
    timeout: float = 5.0,
) -> tuple[int, dict[str, Any]]:
    """Perform real TCP HTTP GET /api/v1/dispatch/manifest against endpoint ('host:port')."""
    host, port_s = endpoint.rsplit(":", 1)
    params: dict[str, str] = {}
    if hub_id is not None:
        params["hub_id"] = hub_id
    if wave_id is not None:
        params["wave_id"] = wave_id
    path = "/api/v1/dispatch/manifest"
    if params:
        path = f"{path}?{urlencode(params)}"

    conn = http.client.HTTPConnection(host, int(port_s), timeout=timeout)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8")
        data = json.loads(raw) if raw else {}
        return resp.status, data
    finally:
        conn.close()


@contextlib.contextmanager
def running_dispatch_http(db_url: str) -> Iterator[str]:
    """Connect to container dispatch-api when configured on external PG, else start local multi-threaded server."""
    if (
        os.environ.get("HARBOR_USE_EXTERNAL_SERVICES") == "1"
        and os.environ.get("DISPATCH_API_HOST")
        and os.environ.get("DISPATCH_API_PORT")
    ):
        yield f"{os.environ['DISPATCH_API_HOST']}:{os.environ['DISPATCH_API_PORT']}"
        return

    httpd, endpoint = start_background_http_server(db_url)
    try:
        yield endpoint
    finally:
        httpd.shutdown()
        httpd.server_close()


def connect_verifier_ro(db_url: str) -> DBConnection:
    """Open strictly read-only verifier_ro connection."""
    if db_url.startswith("postgres") and os.environ.get("VERIFIER_DATABASE_URL"):
        return connect_db(os.environ["VERIFIER_DATABASE_URL"], read_only=True)
    return connect_db(db_url, read_only=True)


def derive_ground_truth_from_readonly_db(
    ro_conn: DBConnection,
    hub_id: str,
    wave_id: str,
) -> dict[str, Any]:
    """Independently derive expected wave manifest strictly using read-only SELECTs on raw_scan_events & fleet_trucks."""
    assert ro_conn.read_only, "Verifier ground-truth derivation must execute on a read-only connection"
    rows = ro_conn.fetchall(
        "SELECT waybill_id, scan_seq, event_type, target_seq, route_code, pallet_count, weight_kg, event_ts "
        "FROM raw_scan_events WHERE hub_id = %s",
        (hub_id,),
    )
    fleet = ro_conn.fetchall(
        "SELECT truck_seq, truck_id, route_code, capacity_kg "
        "FROM fleet_trucks WHERE hub_id = %s AND wave_id = %s ORDER BY truck_seq ASC, truck_id ASC",
        (hub_id, wave_id),
    )

    by_wb: dict[str, list[Mapping[str, Any]]] = {}
    for r in rows:
        by_wb.setdefault(str(r["waybill_id"]), []).append(r)

    wave_waybills: list[dict[str, Any]] = []
    for wb_id, evs in by_wb.items():
        ins: dict[int, dict[str, Any]] = {}
        voids: list[Mapping[str, Any]] = []
        for ev in sorted(evs, key=lambda e: (str(e["event_ts"]), int(e["scan_seq"]))):
            if str(ev["event_type"]) == "SCAN_IN":
                ins[int(ev["scan_seq"])] = {
                    "pallets": int(ev["pallet_count"]),
                    "weight": int(ev["weight_kg"]),
                    "v_pal": 0,
                    "v_wt": 0,
                    "ts": str(ev["event_ts"]),
                    "route": str(ev["route_code"]),
                }
            elif str(ev["event_type"]) == "SCAN_VOID":
                voids.append(ev)
        if not ins:
            continue
        for v in voids:
            tseq = v.get("target_seq")
            if tseq is not None and int(tseq) in ins:
                slot = ins[int(tseq)]
                slot["v_pal"] += max(0, min(slot["pallets"] - slot["v_pal"], int(v["pallet_count"])))
                slot["v_wt"] += max(0, min(slot["weight"] - slot["v_wt"], int(v["weight_kg"])))

        net_pal = sum(s["pallets"] - s["v_pal"] for s in ins.values())
        net_wt = sum(s["weight"] - s["v_wt"] for s in ins.values())
        if net_pal <= 0 or net_wt <= 0:
            continue
        first_in = min(ins.values(), key=lambda s: s["ts"])
        w_code = f"W{first_in['ts'][11:13]}"
        if w_code == wave_id:
            wave_waybills.append(
                {
                    "waybill_id": wb_id,
                    "route_code": first_in["route"],
                    "net_pallets": net_pal,
                    "net_weight_kg": net_wt,
                    "first_event_ts": first_in["ts"],
                }
            )

    wave_waybills.sort(key=lambda x: (x["first_event_ts"], x["waybill_id"]))

    trucks = [
        {
            "truck_seq": int(t["truck_seq"]),
            "truck_id": str(t["truck_id"]),
            "route_code": str(t["route_code"]),
            "capacity_kg": int(t["capacity_kg"]),
            "loaded_pallets": 0,
            "loaded_weight_kg": 0,
            "remaining_capacity_kg": int(t["capacity_kg"]),
            "waybill_count": 0,
        }
        for t in fleet
    ]
    ovf = 0
    assigned: list[dict[str, Any]] = []
    for wb in wave_waybills:
        target_trk = None
        for trk in trucks:
            if trk["loaded_weight_kg"] + wb["net_weight_kg"] <= trk["capacity_kg"]:
                target_trk = trk
                break
        if target_trk is None:
            ovf += 1
            target_trk = {
                "truck_seq": 1000 + ovf,
                "truck_id": f"TRK-OVF-{ovf:02d}",
                "route_code": wb["route_code"],
                "capacity_kg": 5000,
                "loaded_pallets": 0,
                "loaded_weight_kg": 0,
                "remaining_capacity_kg": 5000,
                "waybill_count": 0,
            }
            trucks.append(target_trk)
        target_trk["loaded_pallets"] += wb["net_pallets"]
        target_trk["loaded_weight_kg"] += wb["net_weight_kg"]
        target_trk["remaining_capacity_kg"] = target_trk["capacity_kg"] - target_trk["loaded_weight_kg"]
        target_trk["waybill_count"] += 1
        assigned.append({**wb, "truck_id": target_trk["truck_id"]})

    digest = compute_wave_digest(hub_id, wave_id, trucks, assigned)
    return {
        "hub_id": hub_id,
        "wave_id": wave_id,
        "total_waybills": len(assigned),
        "total_pallets": sum(w["net_pallets"] for w in assigned),
        "total_weight_kg": sum(w["net_weight_kg"] for w in assigned),
        "trucks": trucks,
        "waybills": assigned,
        "digest_sha256": digest,
    }


__all__ = [
    "ACTIVE_WORKSPACE",
    "REPO_ROOT",
    "StreamBroker",
    "connect_db",
    "connect_verifier_ro",
    "derive_ground_truth_from_readonly_db",
    "http_get_manifest",
    "isolated_env",
    "running_dispatch_http",
]
