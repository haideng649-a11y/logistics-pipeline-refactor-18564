"""FastAPI application factory for Dispatch API (with graceful metadata export when FastAPI is absent)."""

from __future__ import annotations

from typing import Any

from common.db import connect_db
from dispatch_api.service import get_published_manifest


def query_manifest_payload(
    hub_id: str | None = None,
    wave_id: str | None = None,
    *,
    db_url: str | None = None,
) -> dict[str, Any]:
    with connect_db(db_url) as conn:
        return get_published_manifest(conn, hub_id=hub_id, wave_id=wave_id)


def create_fastapi_app(db_url: str | None = None) -> Any:
    from fastapi import FastAPI, Query

    api = FastAPI(title="Logistics Dispatch Manifest API", version="1.0.0")

    @api.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @api.get("/api/v1/dispatch/manifest")
    def get_manifest(
        hub_id: str | None = Query(default=None),
        wave_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return query_manifest_payload(hub_id=hub_id, wave_id=wave_id, db_url=db_url)

    return api
