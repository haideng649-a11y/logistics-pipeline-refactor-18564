"""Dual-backend Stream Broker (Redis 7.2 Streams + SQLite cross-process persistent fallback).

Implements XADD, XGROUP CREATE, XREADGROUP (with pending un-XACKed message redelivery on restart
after SIGKILL), XACK, and stream reset so backfill crash-and-resume works identically against
live Redis 7.2 in Docker and airgapped local Python subprocess tests.
"""

from __future__ import annotations

import json
import os
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse


@dataclass(frozen=True)
class StreamEntry:
    msg_id: str
    fields: dict[str, Any]


def resolve_redis_url(redis_url: str | None = None, db_url: str | None = None) -> str:
    if redis_url:
        return redis_url
    if os.environ.get("REDIS_URL"):
        return os.environ["REDIS_URL"]
    resolved_db = db_url or os.environ.get("DATABASE_URL", "")
    if resolved_db.startswith("sqlite:///") and resolved_db != "sqlite:///:memory:":
        db_file = urlparse(resolved_db).path
        return f"sqlite:///{db_file}.streams.sqlite3"
    default_path = Path(os.environ.get("HARBOR_WORKSPACE_DIR", Path(__file__).resolve().parent.parent)) / ".runtime_streams.sqlite3"
    return f"sqlite:///{default_path}"


class StreamBroker:
    """Unified Redis Streams / SQLite persistent stream consumer-group client."""

    def __init__(self, url: str | None = None, *, db_url: str | None = None) -> None:
        self.url = resolve_redis_url(url, db_url=db_url)
        self._redis: Any = None
        self._sqlite_path: str | None = None

        if self.url.startswith("redis://"):
            import redis

            self._redis = redis.Redis.from_url(self.url, decode_responses=True)
        elif self.url.startswith("sqlite:///"):
            self._sqlite_path = ":memory:" if self.url == "sqlite:///:memory:" else urlparse(self.url).path
            self._mem_conn: sqlite3.Connection | None = None
            self._init_sqlite()
        else:
            raise ValueError(f"Unsupported REDIS_URL scheme: {self.url}")

    def _get_sqlite(self) -> sqlite3.Connection:
        assert self._sqlite_path is not None
        if self._sqlite_path == ":memory:":
            if self._mem_conn is None:
                self._mem_conn = sqlite3.connect(":memory:", timeout=30.0, isolation_level=None, check_same_thread=False)
            return self._mem_conn
        Path(self._sqlite_path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self._sqlite_path, timeout=30.0, isolation_level=None, check_same_thread=False)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 30000")
        return conn

    def _init_sqlite(self) -> None:
        conn = self._get_sqlite()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stream_messages ("
                "seq INTEGER PRIMARY KEY AUTOINCREMENT, "
                "stream_name TEXT NOT NULL, "
                "payload_json TEXT NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stream_groups ("
                "stream_name TEXT NOT NULL, "
                "group_name TEXT NOT NULL, "
                "last_delivered_seq INTEGER NOT NULL DEFAULT 0, "
                "PRIMARY KEY (stream_name, group_name))"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS stream_pel ("
                "stream_name TEXT NOT NULL, "
                "group_name TEXT NOT NULL, "
                "seq INTEGER NOT NULL, "
                "consumer_name TEXT NOT NULL, "
                "PRIMARY KEY (stream_name, group_name, seq))"
            )
            conn.commit()
        finally:
            if self._sqlite_path != ":memory:":
                conn.close()

    def reset_stream(self, stream: str) -> None:
        if self._redis is not None:
            self._redis.delete(stream)
            return
        conn = self._get_sqlite()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("DELETE FROM stream_pel WHERE stream_name = ?", (stream,))
            conn.execute("DELETE FROM stream_groups WHERE stream_name = ?", (stream,))
            conn.execute("DELETE FROM stream_messages WHERE stream_name = ?", (stream,))
            conn.commit()
        finally:
            if self._sqlite_path != ":memory:":
                conn.close()

    def xadd(self, stream: str, fields: dict[str, Any]) -> str:
        encoded = {k: (json.dumps(v) if isinstance(v, (dict, list)) else str(v)) for k, v in fields.items()}
        if self._redis is not None:
            return str(self._redis.xadd(stream, encoded))
        conn = self._get_sqlite()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "INSERT INTO stream_messages (stream_name, payload_json) VALUES (?, ?)",
                (stream, json.dumps(encoded, sort_keys=True)),
            )
            seq = int(cur.lastrowid)
            conn.commit()
            return f"{seq}-0"
        finally:
            if self._sqlite_path != ":memory:":
                conn.close()

    def xgroup_create(self, stream: str, group: str) -> None:
        if self._redis is not None:
            try:
                self._redis.xgroup_create(stream, group, id="0", mkstream=True)
            except Exception as exc:
                if "BUSYGROUP" not in str(exc):
                    raise
            return
        conn = self._get_sqlite()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT OR IGNORE INTO stream_groups (stream_name, group_name, last_delivered_seq) VALUES (?, ?, 0)",
                (stream, group),
            )
            conn.commit()
        finally:
            if self._sqlite_path != ":memory:":
                conn.close()

    def xreadgroup(
        self,
        group: str,
        consumer: str,
        stream: str,
        *,
        count: int = 1,
        reclaim_pending: bool = True,
    ) -> list[StreamEntry]:
        self.xgroup_create(stream, group)
        if self._redis is not None:
            entries: list[StreamEntry] = []
            if reclaim_pending:
                # Re-deliver unacknowledged PEL messages (e.g. after worker SIGKILL before XACK)
                try:
                    _next_id, claimed, *_ = self._redis.xautoclaim(stream, group, consumer, min_idle_time=0, start_id="0-0", count=count)
                    for mid, fdict in claimed:
                        entries.append(StreamEntry(msg_id=str(mid), fields=dict(fdict)))
                except Exception:
                    pending_res = self._redis.xreadgroup(group, consumer, {stream: "0"}, count=count)
                    for _sname, msgs in pending_res:
                        for mid, fdict in msgs:
                            if fdict:
                                entries.append(StreamEntry(msg_id=str(mid), fields=dict(fdict)))
                if entries:
                    return entries[:count]

            new_res = self._redis.xreadgroup(group, consumer, {stream: ">"}, count=count)
            for _sname, msgs in new_res:
                for mid, fdict in msgs:
                    entries.append(StreamEntry(msg_id=str(mid), fields=dict(fdict)))
            return entries

        conn = self._get_sqlite()
        try:
            conn.execute("BEGIN IMMEDIATE")
            entries = []
            if reclaim_pending:
                pel_rows = conn.execute(
                    "SELECT m.seq, m.payload_json "
                    "FROM stream_pel p JOIN stream_messages m ON m.seq = p.seq AND m.stream_name = p.stream_name "
                    "WHERE p.stream_name = ? AND p.group_name = ? "
                    "ORDER BY m.seq ASC LIMIT ?",
                    (stream, group, count),
                ).fetchall()
                for seq, pjson in pel_rows:
                    conn.execute(
                        "UPDATE stream_pel SET consumer_name = ? WHERE stream_name = ? AND group_name = ? AND seq = ?",
                        (consumer, stream, group, seq),
                    )
                    entries.append(StreamEntry(msg_id=f"{seq}-0", fields=json.loads(pjson)))
                if entries:
                    conn.commit()
                    return entries

            grp_row = conn.execute(
                "SELECT last_delivered_seq FROM stream_groups WHERE stream_name = ? AND group_name = ?",
                (stream, group),
            ).fetchone()
            last_seq = int(grp_row[0]) if grp_row else 0
            new_rows = conn.execute(
                "SELECT seq, payload_json FROM stream_messages "
                "WHERE stream_name = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
                (stream, last_seq, count),
            ).fetchall()
            max_seq = last_seq
            for seq, pjson in new_rows:
                seq_i = int(seq)
                max_seq = max(max_seq, seq_i)
                conn.execute(
                    "INSERT OR REPLACE INTO stream_pel (stream_name, group_name, seq, consumer_name) VALUES (?, ?, ?, ?)",
                    (stream, group, seq_i, consumer),
                )
                entries.append(StreamEntry(msg_id=f"{seq_i}-0", fields=json.loads(pjson)))
            if new_rows:
                conn.execute(
                    "UPDATE stream_groups SET last_delivered_seq = ? WHERE stream_name = ? AND group_name = ?",
                    (max_seq, stream, group),
                )
            conn.commit()
            return entries
        finally:
            if self._sqlite_path != ":memory:":
                conn.close()

    def xack(self, stream: str, group: str, msg_id: str) -> int:
        if self._redis is not None:
            return int(self._redis.xack(stream, group, msg_id))
        seq = int(str(msg_id).split("-", 1)[0])
        conn = self._get_sqlite()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "DELETE FROM stream_pel WHERE stream_name = ? AND group_name = ? AND seq = ?",
                (stream, group, seq),
            )
            deleted = int(cur.rowcount or 0)
            conn.commit()
            return deleted
        finally:
            if self._sqlite_path != ":memory:":
                conn.close()
