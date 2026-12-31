-- 001_fleet_and_raw_events.sql: Fleet registry, deterministic inbound packet tape & immutable event ledger
CREATE TABLE IF NOT EXISTS schema_migrations (
    migration_name TEXT PRIMARY KEY,
    applied_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fleet_trucks (
    hub_id TEXT NOT NULL,
    wave_id TEXT NOT NULL,
    truck_seq INTEGER NOT NULL,
    truck_id TEXT NOT NULL,
    route_code TEXT NOT NULL,
    capacity_kg INTEGER NOT NULL,
    PRIMARY KEY (hub_id, wave_id, truck_id)
);

CREATE TABLE IF NOT EXISTS inbound_packet_tape (
    packet_seq INTEGER PRIMARY KEY,
    stream_source TEXT NOT NULL,
    window_id TEXT NOT NULL,
    batch_token TEXT NOT NULL,
    waybill_id TEXT NOT NULL,
    scan_seq INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    target_seq INTEGER,
    hub_id TEXT NOT NULL,
    wave_hint TEXT NOT NULL,
    route_code TEXT NOT NULL,
    pallet_count INTEGER NOT NULL,
    weight_kg INTEGER NOT NULL,
    event_ts TEXT NOT NULL,
    ingest_ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_scan_events (
    event_id TEXT PRIMARY KEY,
    waybill_id TEXT NOT NULL,
    scan_seq INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    target_seq INTEGER,
    hub_id TEXT NOT NULL,
    route_code TEXT NOT NULL,
    pallet_count INTEGER NOT NULL,
    weight_kg INTEGER NOT NULL,
    event_ts TEXT NOT NULL,
    ingest_ts TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    UNIQUE (waybill_id, scan_seq, event_type)
);

CREATE INDEX IF NOT EXISTS idx_raw_scan_hub_event_ts
    ON raw_scan_events (hub_id, event_ts);

CREATE INDEX IF NOT EXISTS idx_raw_scan_waybill
    ON raw_scan_events (waybill_id, scan_seq);

CREATE TABLE IF NOT EXISTS quarantined_scan_events (
    quarantine_id TEXT PRIMARY KEY,
    waybill_id TEXT NOT NULL,
    scan_seq INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    target_seq INTEGER,
    hub_id TEXT NOT NULL,
    route_code TEXT NOT NULL,
    pallet_count INTEGER NOT NULL,
    weight_kg INTEGER NOT NULL,
    event_ts TEXT NOT NULL,
    ingest_ts TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    existing_payload_sha256 TEXT NOT NULL,
    reason TEXT NOT NULL
);
