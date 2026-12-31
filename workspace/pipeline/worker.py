"""CLI worker entrypoint for draining Redis/SQLite backfill stream shards."""

from __future__ import annotations

import argparse
import json

from common.db import apply_migrations, connect_db
from common.streams import StreamBroker
from pipeline.backfill import BACKFILL_GROUP_NAME, BACKFILL_STREAM_KEY, drain_backfill_stream


def main() -> int:
    parser = argparse.ArgumentParser(description="Logistics backfill stream worker")
    parser.add_argument("--stream", default=BACKFILL_STREAM_KEY)
    parser.add_argument("--group", default=BACKFILL_GROUP_NAME)
    parser.add_argument("--consumer", default="worker-1")
    parser.add_argument("--max-batches", type=int, default=100)
    parser.add_argument("--step-delay-ms", type=int, default=0)
    parser.add_argument("--once", action="store_true", help="Drain currently queued shards and exit")
    args = parser.parse_args()

    with connect_db() as conn:
        apply_migrations(conn)
        broker = StreamBroker()
        processed = drain_backfill_stream(
            conn,
            broker,
            stream_key=args.stream,
            group_name=args.group,
            consumer_name=args.consumer,
            max_batches=args.max_batches,
            simulate_step_delay_ms=args.step_delay_ms,
        )
    print(json.dumps({"processed_shards": len(processed), "shards": processed}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
