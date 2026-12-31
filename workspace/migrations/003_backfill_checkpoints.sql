-- 003_backfill_checkpoints.sql: Transactional shard checkpoint ledger for crash-safe backfill resume
CREATE TABLE IF NOT EXISTS backfill_checkpoint (
    window_id TEXT NOT NULL,
    batch_token TEXT NOT NULL,
    events_processed INTEGER NOT NULL,
    events_accepted INTEGER NOT NULL,
    events_deduped INTEGER NOT NULL,
    events_quarantined INTEGER NOT NULL,
    committed_at_utc TEXT NOT NULL,
    PRIMARY KEY (window_id, batch_token)
);
