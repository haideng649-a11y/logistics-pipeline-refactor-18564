"""Dual-backend database engine (PostgreSQL 16 via psycopg v3 + SQLite 3 offline fallback).

Supports atomic transactions, %s placeholder normalization, migration integrity checks,
and enforced read-only verifier_ro connections on both PostgreSQL 16 and SQLite 3.
"""

from __future__ import annotations

import contextlib
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence
from urllib.parse import parse_qs, urlparse


class LogisticsDomainError(Exception):
    """Base domain exception for logistics dispatch pipeline."""


class MigrationIntegrityError(LogisticsDomainError):
    """Raised when one or more mandatory numbered SQL migration files are missing."""


class OversizedWaybillError(LogisticsDomainError):
    """Raised when a single unsplittable waybill exceeds maximum truck capacity."""


class ConservationInvariantError(LogisticsDomainError):
    """Raised when truck load totals diverge from net waybill weight/pallet totals."""


class ReadOnlyViolationError(LogisticsDomainError):
    """Raised when a read-only verifier connection attempts mutation."""


EXPECTED_MIGRATIONS: tuple[str, ...] = (
    "001_fleet_and_raw_events.sql",
    "002_manifest_snapshots.sql",
    "003_backfill_checkpoints.sql",
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def resolve_database_url(url: str | None = None, *, read_only: bool = False) -> str:
    if url:
        raw = url
    elif read_only and os.environ.get("VERIFIER_DATABASE_URL"):
        raw = os.environ["VERIFIER_DATABASE_URL"]
    elif os.environ.get("DATABASE_URL"):
        raw = os.environ["DATABASE_URL"]
    else:
        default_path = Path(os.environ.get("HARBOR_WORKSPACE_DIR", Path(__file__).resolve().parent.parent)) / ".runtime_dispatch.sqlite3"
        raw = f"sqlite:///{default_path}"

    if read_only and raw.startswith("sqlite:///") and raw != "sqlite:///:memory:":
        if "mode=ro" not in raw:
            sep = "&" if "?" in raw else "?"
            raw = f"{raw}{sep}mode=ro"
    return raw


class DBConnection:
    """Unified DB connection wrapper over psycopg v3 (PostgreSQL 16) or stdlib sqlite3."""

    def __init__(self, raw_conn: Any, backend: str, *, read_only: bool = False) -> None:
        self._conn = raw_conn
        self.backend = backend
        self.read_only = read_only
        self._in_tx = False

    def _adapt_sql(self, sql: str) -> str:
        if self.backend == "sqlite":
            return sql.replace("%s", "?")
        return sql

    def execute(self, sql: str, params: Sequence[Any] = ()) -> Any:
        adapted = self._adapt_sql(sql)
        cur = self._conn.cursor()
        cur.execute(adapted, tuple(params))
        return cur

    def executemany(self, sql: str, seq_of_params: Sequence[Sequence[Any]]) -> Any:
        adapted = self._adapt_sql(sql)
        cur = self._conn.cursor()
        cur.executemany(adapted, [tuple(p) for p in seq_of_params])
        return cur

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        cur = self.execute(sql, params)
        if cur.description is None:
            return []
        cols = [col[0] for col in cur.description]
        rows = cur.fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            if isinstance(r, dict):
                out.append(dict(r))
            else:
                out.append({cols[i]: r[i] for i in range(len(cols))})
        return out

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        rows = self.fetchall(sql, params)
        return rows[0] if rows else None

    @contextlib.contextmanager
    def transaction(self) -> Iterator["DBConnection"]:
        if self._in_tx:
            # Re-entrant nested scope joins outer transaction atomically
            yield self
            return
        self._in_tx = True
        try:
            if self.backend == "sqlite":
                if self.read_only:
                    self._conn.execute("BEGIN")
                else:
                    self._conn.execute("BEGIN IMMEDIATE")
            yield self
            self._conn.commit()
        except Exception:
            try:
                self._conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._in_tx = False

    def commit(self) -> None:
        self._conn.commit()

    def rollback(self) -> None:
        self._conn.rollback()

    def close(self) -> None:
        try:
            self._conn.close()
        except Exception:
            pass

    def __enter__(self) -> "DBConnection":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


def connect_db(url: str | None = None, *, read_only: bool = False) -> DBConnection:
    resolved = resolve_database_url(url, read_only=read_only)
    if resolved.startswith(("postgresql://", "postgres://")):
        import psycopg

        conn = psycopg.connect(resolved, autocommit=False)
        is_ro = read_only or ("verifier_ro@" in resolved)
        if is_ro:
            conn.read_only = True
        return DBConnection(conn, "postgres", read_only=is_ro)

    if not resolved.startswith("sqlite://"):
        raise ValueError(f"Unsupported DATABASE_URL scheme: {resolved}")

    if resolved == "sqlite:///:memory:":
        raw = sqlite3.connect(":memory:", timeout=30.0, isolation_level=None, check_same_thread=False)
        if read_only:
            raw.execute("PRAGMA query_only = ON")
        return DBConnection(raw, "sqlite", read_only=read_only)

    parsed = urlparse(resolved)
    db_path = parsed.path
    if db_path.startswith("//"):
        db_path = "/" + db_path.lstrip("/")
    qs = parse_qs(parsed.query)
    is_ro = read_only or ("ro" in qs.get("mode", []))

    if not is_ro:
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        raw = sqlite3.connect(db_path, timeout=30.0, isolation_level=None, check_same_thread=False)
        raw.execute("PRAGMA journal_mode = WAL")
        raw.execute("PRAGMA synchronous = NORMAL")
        raw.execute("PRAGMA foreign_keys = ON")
        raw.execute("PRAGMA busy_timeout = 30000")
        return DBConnection(raw, "sqlite", read_only=False)

    if not Path(db_path).exists():
        raise FileNotFoundError(f"Read-only verifier database does not exist: {db_path}")
    uri = f"file:{db_path}?mode=ro"
    raw = sqlite3.connect(uri, uri=True, timeout=30.0, isolation_level=None, check_same_thread=False)
    raw.execute("PRAGMA query_only = ON")
    raw.execute("PRAGMA busy_timeout = 30000")
    return DBConnection(raw, "sqlite", read_only=True)


def get_migrations_dir(workspace_dir: Path | None = None) -> Path:
    base = workspace_dir or Path(os.environ.get("HARBOR_WORKSPACE_DIR", Path(__file__).resolve().parent.parent))
    return Path(base) / "migrations"


def _split_sql_statements(sql_text: str) -> list[str]:
    stmts: list[str] = []
    buf: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        buf.append(line)
        if stripped.endswith(";"):
            stmt = "\n".join(buf).strip()
            if stmt.endswith(";"):
                stmt = stmt[:-1].strip()
            if stmt:
                stmts.append(stmt)
            buf = []
    if buf:
        rem = "\n".join(buf).strip()
        if rem:
            stmts.append(rem)
    return stmts


def apply_migrations(conn: DBConnection, migrations_dir: Path | None = None) -> list[str]:
    mdir = migrations_dir or get_migrations_dir()
    if not mdir.is_dir():
        raise MigrationIntegrityError(f"Migrations directory missing: {mdir}")

    for req_name in EXPECTED_MIGRATIONS:
        if not (mdir / req_name).is_file():
            raise MigrationIntegrityError(f"Mandatory SQL migration missing: {req_name}")

    sql_files = sorted(
        p for p in mdir.glob("*.sql") if p.name[0].isdigit()
    )
    applied_now: list[str] = []

    with conn.transaction():
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            "migration_name TEXT PRIMARY KEY, applied_at_utc TEXT NOT NULL)"
        )
        existing = {
            r["migration_name"]
            for r in conn.fetchall("SELECT migration_name FROM schema_migrations")
        }
        for fpath in sql_files:
            sql_text = fpath.read_text(encoding="utf-8")
            for stmt in _split_sql_statements(sql_text):
                conn.execute(stmt)
            if fpath.name not in existing:
                conn.execute(
                    "INSERT INTO schema_migrations (migration_name, applied_at_utc) VALUES (%s, %s)",
                    (fpath.name, utc_now_iso()),
                )
                applied_now.append(fpath.name)

        if conn.backend == "postgres":
            has_ro = conn.fetchone("SELECT 1 AS ok FROM pg_roles WHERE rolname = %s", ("verifier_ro",))
            if has_ro:
                conn.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO verifier_ro")

    return applied_now


def reset_all_tables(conn: DBConnection) -> None:
    tables = (
        "backfill_checkpoint",
        "active_manifest_pointer",
        "manifest_waybill_items",
        "manifest_truck_assignments",
        "manifest_revisions",
        "quarantined_scan_events",
        "raw_scan_events",
        "inbound_packet_tape",
        "fleet_trucks",
    )
    with conn.transaction():
        for tbl in tables:
            conn.execute(f"DELETE FROM {tbl}")
