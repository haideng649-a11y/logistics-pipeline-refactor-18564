-- 002_manifest_snapshots.sql: Versioned dispatch manifest revisions & atomic active pointer
CREATE TABLE IF NOT EXISTS manifest_revisions (
    hub_id TEXT NOT NULL,
    wave_id TEXT NOT NULL,
    manifest_rev TEXT NOT NULL,
    rev_num INTEGER NOT NULL,
    total_waybills INTEGER NOT NULL,
    total_pallets INTEGER NOT NULL,
    total_weight_kg INTEGER NOT NULL,
    total_trucks_used INTEGER NOT NULL,
    digest_sha256 TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    PRIMARY KEY (hub_id, wave_id, manifest_rev)
);

CREATE TABLE IF NOT EXISTS manifest_truck_assignments (
    hub_id TEXT NOT NULL,
    wave_id TEXT NOT NULL,
    manifest_rev TEXT NOT NULL,
    truck_seq INTEGER NOT NULL,
    truck_id TEXT NOT NULL,
    route_code TEXT NOT NULL,
    capacity_kg INTEGER NOT NULL,
    loaded_pallets INTEGER NOT NULL,
    loaded_weight_kg INTEGER NOT NULL,
    remaining_capacity_kg INTEGER NOT NULL,
    waybill_count INTEGER NOT NULL,
    PRIMARY KEY (hub_id, wave_id, manifest_rev, truck_id)
);

CREATE TABLE IF NOT EXISTS manifest_waybill_items (
    hub_id TEXT NOT NULL,
    wave_id TEXT NOT NULL,
    manifest_rev TEXT NOT NULL,
    waybill_id TEXT NOT NULL,
    truck_id TEXT NOT NULL,
    route_code TEXT NOT NULL,
    net_pallets INTEGER NOT NULL,
    net_weight_kg INTEGER NOT NULL,
    first_event_ts TEXT NOT NULL,
    PRIMARY KEY (hub_id, wave_id, manifest_rev, waybill_id)
);

CREATE INDEX IF NOT EXISTS idx_manifest_waybill_rev
    ON manifest_waybill_items (hub_id, wave_id, manifest_rev);

CREATE TABLE IF NOT EXISTS active_manifest_pointer (
    hub_id TEXT NOT NULL,
    wave_id TEXT NOT NULL,
    active_rev TEXT NOT NULL,
    active_rev_num INTEGER NOT NULL,
    digest_sha256 TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    PRIMARY KEY (hub_id, wave_id)
);
