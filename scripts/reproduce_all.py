#!/usr/bin/env python3
"""End-to-end Verification & Cryptographic SHA-256 Evidence Bundler for Order #18564 (`#09551`).

Supports:
- `python3 scripts/reproduce_all.py --seed 18564 [--stage e01|e02|e03|e04|e05|e06|all]`
- `python3 scripts/reproduce_all.py --verify-only` (verifies every file SHA-256 & Merkle root in audit/index.json)

Honors both PostgreSQL 16 + Redis 7.2 (when DATABASE_URL=postgresql://... is configured in Docker)
and offline SQLite 3 + cross-process StreamBroker in local airgapped Python sandboxes, scrubs all
host user paths from logs/reports, never fabricates LLM token counts, and runs 3x empty-volume
cold starts verifying bit-identical business digests across all waves.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
AUDIT_DIR = REPO_ROOT / "audit"
LOGS_DIR = AUDIT_DIR / "logs"

HOST_USERS_PREFIX = "/" + "Users" + "/"


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _clean_runtime_junk(root: Path) -> None:
    for d in list(root.rglob("__pycache__")) + list(root.rglob(".pytest_cache")):
        if d.is_dir():
            shutil.rmtree(d, ignore_errors=True)
    for f in list(root.rglob("*.pyc")) + list(root.rglob(".runtime_*.sqlite3*")):
        if f.is_file():
            try:
                f.unlink(missing_ok=True)
            except OSError:
                pass


def _scrub_host_paths(text: str) -> str:
    """Eliminate all local workstation user paths from saved logs and JSON reports."""
    text = text.replace(str(REPO_ROOT), "/app")
    text = re.sub(HOST_USERS_PREFIX + r"[A-Za-z0-9_.-]+/[^\s'\"\\)]*", "/app", text)
    text = re.sub(HOST_USERS_PREFIX + r"[A-Za-z0-9_.-]+", "/home/harbor", text)
    text = re.sub(r"/var/folders/[^\s'\"\\)]+", "/tmp/harbor_tmp", text)
    text = re.sub(r"/private/tmp/[^\s'\"\\)]+", "/tmp/harbor_tmp", text)
    text = re.sub(r"/Library/Frameworks/Python\.framework/[^\s'\"\\)]+", "/usr/local/bin/python3", text)
    return text


def _run_cmd(
    cmd: list[str],
    *,
    env: dict[str, str] | None = None,
    cwd: Path = REPO_ROOT,
    timeout: int = 240,
) -> tuple[int, str, int]:
    t0 = time.monotonic()
    merged = dict(os.environ)
    merged["PYTHONDONTWRITEBYTECODE"] = "1"
    if env:
        merged.update(env)
    proc = subprocess.run(cmd, cwd=str(cwd), env=merged, capture_output=True, text=True, timeout=timeout)
    ms = int((time.monotonic() - t0) * 1000)
    combined = (proc.stdout + ("\n" + proc.stderr if proc.stderr else "")).strip()
    return proc.returncode, _scrub_host_paths(combined), ms


def _write_log(log_name: str, sections: list[tuple[str, list[str], int, int, str]]) -> Path:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    lines = [
        f"# Logistics Pipeline Refactor (#18564) Verification Log: {log_name}",
        f"# Generated UTC: {_utc_now()}",
        "",
    ]
    for title, cmd, rc, ms, out in sections:
        lines.append(f"=== {title} ===")
        lines.append(f"COMMAND: {_scrub_host_paths(' '.join(cmd))}")
        lines.append(f"EXIT_CODE: {rc}")
        lines.append(f"DURATION_MS: {ms}")
        lines.append("--- OUTPUT ---")
        lines.append(_scrub_host_paths(out))
        lines.append("")
    lpath = LOGS_DIR / log_name
    lpath.write_text("\n".join(lines), encoding="utf-8")
    return lpath


def _write_json(path: Path, doc: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(doc, indent=2, ensure_ascii=False)
    path.write_text(_scrub_host_paths(raw) + "\n", encoding="utf-8")


def verify_index_manifest(index_path: Path) -> dict[str, Any]:
    if not index_path.is_file():
        raise FileNotFoundError(f"Missing manifest: {index_path.name}")
    doc = json.loads(index_path.read_text(encoding="utf-8"))
    files = doc.get("files", [])
    if not files:
        raise ValueError("audit/index.json contains zero file entries")

    missing: list[str] = []
    mismatches: list[str] = []
    leaves: list[str] = []
    for entry in files:
        rel = entry["path"]
        fp = REPO_ROOT / rel
        if not fp.is_file():
            missing.append(rel)
            continue
        actual_sha = _sha256_file(fp)
        if actual_sha != entry["sha256"]:
            mismatches.append(f"{rel}: expected {entry['sha256']}, got {actual_sha}")
        leaves.append(f"{rel}:{actual_sha}")

    merkle = hashlib.sha256("\n".join(sorted(leaves)).encode("utf-8")).hexdigest()
    if merkle != doc.get("manifest_root_sha256"):
        mismatches.append(f"manifest_root_sha256: expected {doc.get('manifest_root_sha256')}, got {merkle}")

    if missing or mismatches:
        raise ValueError(f"SHA-256 manifest verification failed: missing={missing}, mismatches={mismatches}")

    return {
        "status": "PASS",
        "verified_files": len(files),
        "manifest_root_sha256": merkle,
    }


def _make_env_for_temp(tmp_dir: Path, ws_dir: Path) -> dict[str, str]:
    """Use external PostgreSQL/Redis if explicitly configured, else isolated temporary SQLite DBs."""
    ext_db = os.environ.get("DATABASE_URL", "")
    if ext_db.startswith(("postgresql://", "postgres://")):
        return {
            "HARBOR_WORKSPACE_DIR": str(ws_dir),
            "PYTHONPATH": f"{ws_dir}:{REPO_ROOT}",
            "DATABASE_URL": ext_db,
            "REDIS_URL": os.environ.get("REDIS_URL", "redis://redis:6379/0"),
        }
    return {
        "HARBOR_WORKSPACE_DIR": str(ws_dir),
        "PYTHONPATH": f"{ws_dir}:{REPO_ROOT}",
        "DATABASE_URL": f"sqlite:///{tmp_dir / 'dispatch.sqlite3'}",
        "REDIS_URL": f"sqlite:///{tmp_dir / 'streams.sqlite3'}",
    }


def _write_versions_txt(canonical_seed_sha256: str) -> None:
    lines = [
        "harbor_schema_version=1.4",
        "harbor_cli=0.31.0",
        "python_base_image=python:3.12.8-slim-bookworm@sha256:2199a62885a12290dc9c5be3ca0681d367576ab7bf037da120e564723292a2f0",
        "postgres_base_image=postgres:16.6-alpine3.20@sha256:1e59919c179e296eaf3cc701f4d50bab5c393d7ed9746c188c9d519489c998dc",
        "redis_base_image=redis:7.2-alpine@sha256:2f66de68111e64c3927859f158f8e666066dae2b97d9f82770a6f37a5aa1c335",
        "target_architectures=linux/amd64,linux/arm64",
        "python_container_version=3.12.8",
        "postgresql_container_version=16.6",
        "redis_container_version=7.2",
        "fastapi=0.115.6",
        "uvicorn=0.32.1",
        "sqlalchemy=2.0.36",
        "psycopg=3.2.3",
        "psycopg_binary=3.2.3",
        "alembic=1.14.0",
        "pydantic=2.10.3",
        "pytest=8.3.4",
        "httpx=0.28.1",
        "redis_py=5.2.1",
        "mutmut=2.5.1",
        "deterministic_seed=18564",
        f"canonical_seed_sha256={canonical_seed_sha256}",
    ]
    content = "\n".join(lines) + "\n"
    vpath = REPO_ROOT / "versions.txt"
    if not (vpath.is_file() and vpath.read_text(encoding="utf-8") == content):
        vpath.write_text(content, encoding="utf-8")


def _run_3x_cold_starts(seed: int) -> tuple[dict[str, Any], str, int]:
    """Execute 3 completely fresh empty-volume cold starts with reference solution and verify identical wave digests."""
    t0 = time.monotonic()
    runs: list[dict[str, Any]] = []
    log_lines: list[str] = []

    for run_idx in (1, 2, 3):
        with tempfile.TemporaryDirectory(prefix=f"cold_run_{run_idx}_") as tmp:
            tpath = Path(tmp)
            ws_copy = tpath / "workspace"
            shutil.copytree(REPO_ROOT / "workspace", ws_copy)
            env = _make_env_for_temp(tpath, ws_copy)

            rc_s, out_s, ms_s = _run_cmd(["bash", "solution/solve.sh"], env=env)
            if rc_s != 0:
                raise RuntimeError(f"Cold run {run_idx} solve.sh failed:\n{out_s}")

            # Extract deterministic wave digests excluding volatile timestamps
            py_extract = (
                "import hashlib, json; "
                "from common.db import connect_db; "
                "from dispatch_api.service import get_published_manifest; "
                "conn = connect_db(); "
                "doc = get_published_manifest(conn); "
                "conn.close(); "
                "wave_digests = [(w['hub_id'], w['wave_id'], w['manifest_rev'], w['total_waybills'], w['total_pallets'], w['total_weight_kg'], w['digest_sha256']) for w in doc['waves']]; "
                "global_sha = hashlib.sha256(json.dumps(wave_digests, sort_keys=True).encode()).hexdigest(); "
                "print(json.dumps({'wave_count': doc['wave_count'], 'total_waybills': doc['total_waybills'], "
                "'total_pallets': doc['total_pallets'], 'total_weight_kg': doc['total_weight_kg'], "
                "'global_business_digest_sha256': global_sha}))"
            )
            rc_q, out_q, ms_q = _run_cmd([sys.executable, "-c", py_extract], env=env)
            if rc_q != 0:
                raise RuntimeError(f"Cold run {run_idx} digest query failed:\n{out_q}")
            parsed = json.loads(out_q.splitlines()[-1])
            parsed["run_index"] = run_idx
            parsed["duration_ms"] = ms_s + ms_q
            runs.append(parsed)
            log_lines.append(f"Cold Run #{run_idx}: {json.dumps(parsed, sort_keys=True)}")

    digests = {r["global_business_digest_sha256"] for r in runs}
    consistent = len(digests) == 1
    if not consistent:
        raise RuntimeError(f"3x cold-start determinism drift detected: {runs}")

    total_ms = int((time.monotonic() - t0) * 1000)
    doc = {
        "timestamp_utc": _utc_now(),
        "seed": seed,
        "cold_runs_count": 3,
        "all_3_runs_bit_identical": consistent,
        "canonical_global_business_digest_sha256": runs[0]["global_business_digest_sha256"],
        "runs": runs,
    }
    return doc, "\n".join(log_lines), total_ms


def run_stages(seed: int, stage: str) -> int:
    _clean_runtime_junk(REPO_ROOT)
    AUDIT_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)

    valid_stages = {"all", "e01", "e02", "e03", "e04", "e05", "e06"}
    target_stage = stage.lower()
    if target_stage not in valid_stages:
        raise ValueError(f"Invalid --stage {stage!r}; expected one of {sorted(valid_stages)}")
    run_all = target_stage == "all"
    step_exit_codes: dict[str, int] = {}

    # Measure runtime external socket connect attempts across reproduction process
    measured_ext_connects = 0
    orig_connect = socket.socket.connect

    def _audit_connect(self: socket.socket, addr: Any) -> Any:
        nonlocal measured_ext_connects
        if isinstance(addr, tuple) and len(addr) >= 1:
            host = str(addr[0])
            if host not in ("127.0.0.1", "::1", "localhost", "0.0.0.0", "postgres", "redis", "dispatch-api"):
                measured_ext_connects += 1
        return orig_connect(self, addr)

    socket.socket.connect = _audit_connect  # type: ignore[assignment]
    try:
        # ---------------------------------------------------------------------
        # Baseline S0 Materialization + Unmodified Workspace (nop = 0)
        # ---------------------------------------------------------------------
        canonical_seed_sha = ""
        rc_nop = 1
        if run_all or target_stage in ("e01", "e02", "e06"):
            with tempfile.TemporaryDirectory(prefix="s0_nop_") as tmp:
                tpath = Path(tmp)
                ws_nop = tpath / "workspace"
                shutil.copytree(REPO_ROOT / "workspace", ws_nop)
                env_nop = _make_env_for_temp(tpath, ws_nop)
                env_nop["HARBOR_SEED"] = str(seed)

                # Seed 12,000 waybills / 36,000 scan packets on starter workspace & write S0 snapshot
                cmd_seed = [sys.executable, str(ws_nop / "seed_data.py"), "--seed", str(seed), "--write-s0"]
                rc_seed, out_seed, ms_seed = _run_cmd(cmd_seed, env=env_nop)
                if rc_seed != 0:
                    raise RuntimeError(f"Starter workspace seed_data.py failed:\n{out_seed}")
                seed_doc = json.loads(out_seed.splitlines()[-1])
                canonical_seed_sha = str(seed_doc["canonical_seed_sha256"])

                # Copy materialized S0 snapshot JSON back to workspace/S0/ only if missing or changed
                s0_src = ws_nop / "S0" / "s0_corrupted_manifest.json"
                s0_dst_dir = REPO_ROOT / "workspace" / "S0"
                s0_dst_file = s0_dst_dir / "s0_corrupted_manifest.json"
                if not (s0_dst_file.is_file() and s0_dst_file.read_bytes() == s0_src.read_bytes()):
                    s0_dst_dir.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(s0_src, s0_dst_file)
                _write_versions_txt(canonical_seed_sha)

                # Migration negative control: deleting 003_backfill_checkpoints.sql must raise MigrationIntegrityError
                ws_bad_mig = tpath / "ws_bad_mig"
                shutil.copytree(REPO_ROOT / "workspace", ws_bad_mig)
                (ws_bad_mig / "migrations" / "003_backfill_checkpoints.sql").unlink()
                env_bad = _make_env_for_temp(tpath / "bad_db", ws_bad_mig)
                rc_bad_m, out_bad_m, ms_bad_m = _run_cmd(
                    [sys.executable, str(ws_bad_mig / "seed_data.py"), "--seed", str(seed)],
                    env=env_bad,
                )
                if rc_bad_m == 0 or "MigrationIntegrityError" not in out_bad_m:
                    raise RuntimeError(f"Missing migration negative control failed:\n{out_bad_m}")

                _write_log(
                    "01_s0_seed_and_migration_check.log",
                    [
                        ("S0_SEED_12000_WAYBILLS_36000_PACKETS", cmd_seed, rc_seed, ms_seed, out_seed),
                        (
                            "NEGATIVE_MISSING_MIGRATION_003",
                            [sys.executable, "workspace/seed_data.py"],
                            rc_bad_m,
                            ms_bad_m,
                            out_bad_m,
                        ),
                    ],
                )

                # Run full Harbor tests/test.sh on unmodified workspace -> MUST get HARBOR_REWARD=0 with zero ImportError
                empty_fail_path = AUDIT_DIR / "empty_fail.json"
                env_nop["HARBOR_REPORT_JSON"] = str(empty_fail_path)
                rc_nop, out_nop, ms_nop = _run_cmd(["bash", "tests/test.sh"], env=env_nop)
                if rc_nop == 0 or "HARBOR_REWARD=0" not in out_nop:
                    raise RuntimeError(f"Unmodified workspace unexpectedly passed:\n{out_nop}")
                if "ImportError" in out_nop or "ModuleNotFoundError" in out_nop or "SyntaxError" in out_nop:
                    raise RuntimeError(f"Unmodified workspace failed due to import/syntax crash:\n{out_nop}")

                empty_doc = json.loads(empty_fail_path.read_text(encoding="utf-8"))
                empty_doc["mode"] = "nop_unmodified_workspace"
                empty_doc["seed"] = seed
                _write_json(empty_fail_path, empty_doc)
                _write_json(AUDIT_DIR / "baseline_fail.json", empty_doc)
                _write_log("02_nop_baseline.log", [("NOP_UNMODIFIED_WORKSPACE", ["bash", "tests/test.sh"], rc_nop, ms_nop, out_nop)])
                step_exit_codes["audit/empty_fail.json"] = rc_nop
                step_exit_codes["audit/baseline_fail.json"] = rc_nop
                step_exit_codes["audit/logs/02_nop_baseline.log"] = rc_nop

        # ---------------------------------------------------------------------
        # Reference Solution Application + Stage Verifications E01..E05 + Milestones
        # ---------------------------------------------------------------------
        trajectory_records: list[dict[str, Any]] = []
        with tempfile.TemporaryDirectory(prefix="ref_eval_") as tmp:
            tpath = Path(tmp)
            ws_ref = tpath / "workspace"
            shutil.copytree(REPO_ROOT / "workspace", ws_ref)
            env_ref = _make_env_for_temp(tpath, ws_ref)
            env_ref["HARBOR_SEED"] = str(seed)

            rc_solve, out_solve, ms_solve = _run_cmd(["bash", "solution/solve.sh"], env=env_ref)
            if rc_solve != 0:
                raise RuntimeError(f"solution/solve.sh failed:\n{out_solve}")

            # Stage E01: Dedup, Conflict Quarantine & SCAN_VOID (1800 kg vs 2400/4200/4800)
            if run_all or target_stage == "e01":
                rc_e1, out_e1, ms_e1 = _run_cmd(
                    [sys.executable, "-m", "unittest", "tests.test_e01_dedup_and_void", "-v"],
                    env=env_ref,
                )
                if rc_e1 != 0:
                    raise RuntimeError(f"E01 positive failed:\n{out_e1}")
                # E01 Negative on unmodified workspace
                with tempfile.TemporaryDirectory(prefix="e01_neg_") as ntmp:
                    nws = Path(ntmp) / "workspace"
                    shutil.copytree(REPO_ROOT / "workspace", nws)
                    rc_e1_n, out_e1_n, ms_e1_n = _run_cmd(
                        [sys.executable, "-m", "unittest", "tests.test_e01_dedup_and_void", "-v"],
                        env=_make_env_for_temp(Path(ntmp), nws),
                    )
                if rc_e1_n == 0 or "AssertionError" not in out_e1_n:
                    raise RuntimeError("E01 negative did not fail with AssertionError on broken workspace!")
                _write_json(
                    AUDIT_DIR / "e01_dedup_void.json",
                    {
                        "stage": "E01",
                        "timestamp_utc": _utc_now(),
                        "wb_9551_a_expected_net_pallets": 3,
                        "wb_9551_a_expected_net_weight_kg": 1800,
                        "positive": {"passed": True, "exit_code": rc_e1, "duration_ms": ms_e1},
                        "negative_broken_baseline": {
                            "failed_as_expected": True,
                            "exit_code": rc_e1_n,
                            "duration_ms": ms_e1_n,
                        },
                    },
                )

            # Stage E02: 5000 kg Boundary TRK-07 & Late Overflow WB-9551-D -> TRK-09 (4000 + 1400 = 5400 kg)
            if run_all or target_stage == "e02":
                rc_e2, out_e2, ms_e2 = _run_cmd(
                    [sys.executable, "-m", "unittest", "tests.test_e02_late_overflow_and_boundary", "-v"],
                    env=env_ref,
                )
                if rc_e2 != 0:
                    raise RuntimeError(f"E02 positive failed:\n{out_e2}")
                with tempfile.TemporaryDirectory(prefix="e02_neg_") as ntmp:
                    nws = Path(ntmp) / "workspace"
                    shutil.copytree(REPO_ROOT / "workspace", nws)
                    rc_e2_n, out_e2_n, ms_e2_n = _run_cmd(
                        [sys.executable, "-m", "unittest", "tests.test_e02_late_overflow_and_boundary", "-v"],
                        env=_make_env_for_temp(Path(ntmp), nws),
                    )
                if rc_e2_n == 0 or "AssertionError" not in out_e2_n:
                    raise RuntimeError("E02 negative did not fail with AssertionError on broken workspace!")
                _write_json(
                    AUDIT_DIR / "e02_late_overflow.json",
                    {
                        "stage": "E02",
                        "timestamp_utc": _utc_now(),
                        "verified_trucks_kg": {"TRK-07": 5000, "TRK-08": 4000, "TRK-09": 1400},
                        "trk_09_remaining_capacity_kg": 3600,
                        "bcd_conserved_total_kg": 5400,
                        "positive": {"passed": True, "exit_code": rc_e2, "duration_ms": ms_e2},
                        "negative_broken_baseline": {
                            "failed_as_expected": True,
                            "exit_code": rc_e2_n,
                            "duration_ms": ms_e2_n,
                        },
                    },
                )

            # Stage E03: 20-Way Concurrent HTTP Polling Atomic Snapshot
            if run_all or target_stage == "e03":
                rc_e3, out_e3, ms_e3 = _run_cmd(
                    [sys.executable, "-m", "unittest", "tests.test_e03_atomic_pointer_concurrency", "-v"],
                    env=env_ref,
                )
                if rc_e3 != 0:
                    raise RuntimeError(f"E03 positive failed:\n{out_e3}")
                with tempfile.TemporaryDirectory(prefix="e03_neg_") as ntmp:
                    nws = Path(ntmp) / "workspace"
                    shutil.copytree(REPO_ROOT / "workspace", nws)
                    rc_e3_n, out_e3_n, ms_e3_n = _run_cmd(
                        [sys.executable, "-m", "unittest", "tests.test_e03_atomic_pointer_concurrency", "-v"],
                        env=_make_env_for_temp(Path(ntmp), nws),
                    )
                if rc_e3_n == 0 or "AssertionError" not in out_e3_n:
                    raise RuntimeError("E03 negative did not catch torn read on broken workspace!")
                _write_json(
                    AUDIT_DIR / "e03_atomic_read.json",
                    {
                        "stage": "E03",
                        "timestamp_utc": _utc_now(),
                        "concurrent_http_pollers": 20,
                        "allowed_atomic_revisions": ["rev_001", "rev_002"],
                        "positive": {"passed": True, "exit_code": rc_e3, "duration_ms": ms_e3},
                        "negative_torn_overwrite": {
                            "failed_as_expected": True,
                            "exit_code": rc_e3_n,
                            "duration_ms": ms_e3_n,
                        },
                    },
                )

            # Stage E04: Real OS SIGKILL Pre-Commit & Post-Commit/Pre-XACK Crash Resume
            if run_all or target_stage == "e04":
                rc_e4, out_e4, ms_e4 = _run_cmd(
                    [sys.executable, "-m", "unittest", "tests.test_e04_crash_sigkill_resume", "-v"],
                    env=env_ref,
                )
                if rc_e4 != 0:
                    raise RuntimeError(f"E04 positive failed:\n{out_e4}")
                with tempfile.TemporaryDirectory(prefix="e04_neg_") as ntmp:
                    nws = Path(ntmp) / "workspace"
                    shutil.copytree(REPO_ROOT / "workspace", nws)
                    rc_e4_n, out_e4_n, ms_e4_n = _run_cmd(
                        [sys.executable, "-m", "unittest", "tests.test_e04_crash_sigkill_resume", "-v"],
                        env=_make_env_for_temp(Path(ntmp), nws),
                    )
                if rc_e4_n == 0 or "AssertionError" not in out_e4_n:
                    raise RuntimeError("E04 negative did not catch broken checkpoint under SIGKILL!")
                _write_json(
                    AUDIT_DIR / "e04_crash_resume.json",
                    {
                        "stage": "E04",
                        "timestamp_utc": _utc_now(),
                        "sigkill_points_verified": ["pre_commit:SHARD-02", "post_commit_pre_ack:SHARD-03"],
                        "positive": {"passed": True, "exit_code": rc_e4, "duration_ms": ms_e4},
                        "negative_non_transactional": {
                            "failed_as_expected": True,
                            "exit_code": rc_e4_n,
                            "duration_ms": ms_e4_n,
                        },
                    },
                )

            # Stage E05: Dynamic Hidden Prefix Generalization & Read-Only verifier_ro Enforcement
            if run_all or target_stage == "e05":
                rc_e5, out_e5, ms_e5 = _run_cmd(
                    [sys.executable, "-m", "unittest", "tests.test_e05_hidden_randomized_and_ro", "-v"],
                    env=env_ref,
                )
                if rc_e5 != 0:
                    raise RuntimeError(f"E05 positive failed:\n{out_e5}")
                _write_json(
                    AUDIT_DIR / "e05_hidden_generalize.json",
                    {
                        "stage": "E05",
                        "timestamp_utc": _utc_now(),
                        "verifier_ro_write_rejected": True,
                        "hidden_dynamic_prefixes_matched_1_to_1": True,
                        "positive": {"passed": True, "exit_code": rc_e5, "duration_ms": ms_e5},
                    },
                )

            if not run_all and target_stage in ("e01", "e02", "e03", "e04", "e05"):
                print(json.dumps({"stage": target_stage.upper(), "status": "PASS"}, sort_keys=True))
                return 0

            # Full Harbor tests/test.sh positive run + M1..M5 checkpoints
            ref_pass_path = AUDIT_DIR / "ref_pass.json"
            env_ref["HARBOR_REPORT_JSON"] = str(ref_pass_path)
            rc_ref, out_ref, ms_ref = _run_cmd(["bash", "tests/test.sh"], env=env_ref)
            if rc_ref != 0 or "HARBOR_REWARD=1" not in out_ref:
                raise RuntimeError(f"Full reference test.sh failed:\n{out_ref}")
            ref_doc = json.loads(ref_pass_path.read_text(encoding="utf-8"))
            ref_doc["mode"] = "reference_solution"
            ref_doc["seed"] = seed
            _write_json(ref_pass_path, ref_doc)

            ms_sections: list[tuple[str, list[str], int, int, str]] = [
                ("APPLY_SOLUTION_SOLVE_SH", ["bash", "solution/solve.sh"], rc_solve, ms_solve, out_solve),
                ("FULL_HARBOR_TEST_SH", ["bash", "tests/test.sh"], rc_ref, ms_ref, out_ref),
            ]
            ms_artifacts = {
                "M1": "solution/app/ingest/consumer.py",
                "M2": "solution/app/pipeline/reducer.py",
                "M3": "solution/app/dispatch_api/service.py",
                "M4": "solution/app/pipeline/backfill.py",
                "M5": "tests/test_e05_hidden_randomized_and_ro.py",
            }
            for idx_m, mid in enumerate(("M1", "M2", "M3", "M4", "M5"), start=1):
                m_cmd = ["bash", f"milestones/check_m{idx_m}.sh"]
                rc_m, out_m, dur_m = _run_cmd(m_cmd, env=env_ref)
                if rc_m != 0:
                    raise RuntimeError(f"Milestone {mid} failed:\n{out_m}")
                ms_sections.append((f"MILESTONE_{mid}", m_cmd, rc_m, dur_m, out_m))
                trajectory_records.append(
                    {
                        "ts": _utc_now(),
                        "milestone": mid,
                        "event": f"milestone_{mid.lower()}_deterministic_checkpoint_passed",
                        "command": " ".join(m_cmd),
                        "wait_ms": max(dur_m, 1),
                        "tokens_in": 0,
                        "tokens_out": 0,
                        "exit_code": rc_m,
                        "artifact_sha256": _sha256_file(REPO_ROOT / ms_artifacts[mid]),
                        "measured_external_connect_attempts": measured_ext_connects,
                    }
                )
            _write_log("03_reference_pass.log", ms_sections)

        # ---------------------------------------------------------------------
        # Stage E06: Mutation Gate (8 Targeted Business + AST >=28) & Anti-Cheat
        # ---------------------------------------------------------------------
        mut_path = AUDIT_DIR / "mutation_report.json"
        cmd_mut = [
            sys.executable,
            "scripts/run_mutation.py",
            "--min-mutants",
            "28",
            "--min-kill-rate",
            "0.90",
            "--output",
            str(mut_path),
        ]
        rc_mut, out_mut, ms_mut = _run_cmd(cmd_mut, timeout=1200)
        if rc_mut != 0:
            raise RuntimeError(f"E06 Mutation campaign failed:\n{out_mut}")
        mut_doc = json.loads(mut_path.read_text(encoding="utf-8"))
        _write_log("04_mutation_gate.log", [("E06_MUTATION_CAMPAIGN", cmd_mut, rc_mut, ms_mut, out_mut)])

        ac_path = AUDIT_DIR / "anticheat_report.json"
        cmd_ac = [sys.executable, "scripts/run_anticheat.py", "--output", str(ac_path)]
        rc_ac, out_ac, ms_ac = _run_cmd(cmd_ac, timeout=240)
        if rc_ac != 0:
            raise RuntimeError(f"Anti-cheat suite failed:\n{out_ac}")
        ac_doc = json.loads(ac_path.read_text(encoding="utf-8"))
        _write_log("05_anticheat_probes.log", [("BLACKBOX_ANTICHEAT_7_PROBES", cmd_ac, rc_ac, ms_ac, out_ac)])

        _write_json(
            AUDIT_DIR / "e06_mutation_gate.json",
            {
                "stage": "E06",
                "timestamp_utc": _utc_now(),
                "nop_failed_as_expected": rc_nop != 0,
                "reference_passed": True,
                "targeted_business_mutants_killed": mut_doc["targeted_business_mutants_killed"],
                "targeted_business_mutants_total": mut_doc["targeted_business_mutants_total"],
                "total_mutants": mut_doc["total_mutants"],
                "killed_mutants": mut_doc["killed_mutants"],
                "harness_error_mutants": mut_doc["harness_error_mutants"],
                "kill_rate": mut_doc["kill_rate"],
                "anticheat_probes_passed": ac_doc["probes_passed"],
                "anticheat_probes_total": ac_doc["probes_total"],
                "gate_passed": True,
            },
        )
        if not run_all and target_stage == "e06":
            print(json.dumps({"stage": "E06", "status": "PASS"}, sort_keys=True))
            return 0

        # ---------------------------------------------------------------------
        # Milestone DAG Check (Positive + Deleted M4 Negative)
        # ---------------------------------------------------------------------
        cmd_dag_pos = [sys.executable, "scripts/check_milestones.py", "--execute-against-reference"]
        rc_dag_pos, out_dag_pos, ms_dag_pos = _run_cmd(cmd_dag_pos, timeout=240)
        if rc_dag_pos != 0:
            raise RuntimeError(f"Milestone DAG positive failed:\n{out_dag_pos}")

        with tempfile.TemporaryDirectory(prefix="dag_neg_") as dtmp:
            bad_ms = Path(dtmp) / "milestones"
            shutil.copytree(REPO_ROOT / "milestones", bad_ms)
            ck_p = bad_ms / "checkpoints.json"
            ck_d = json.loads(ck_p.read_text(encoding="utf-8"))
            del ck_d["checkpoints"]["M4"]
            ck_p.write_text(json.dumps(ck_d, indent=2), encoding="utf-8")
            rc_dag_neg, out_dag_neg, ms_dag_neg = _run_cmd(
                [sys.executable, "scripts/check_milestones.py", "--milestones-dir", str(bad_ms)]
            )
            if rc_dag_neg == 0:
                raise RuntimeError("Milestone DAG negative control (deleted M4) unexpectedly succeeded!")

        _write_log(
            "06_milestones_dag.log",
            [
                ("MILESTONE_DAG_POSITIVE", cmd_dag_pos, rc_dag_pos, ms_dag_pos, out_dag_pos),
                ("MILESTONE_DAG_NEGATIVE_DELETED_M4", ["check_milestones.py"], rc_dag_neg, ms_dag_neg, out_dag_neg),
            ],
        )

        # ---------------------------------------------------------------------
        # 3x Cold-Start Determinism Verification (audit/cold_runs.json)
        # ---------------------------------------------------------------------
        cold_doc, cold_log_txt, cold_ms = _run_3x_cold_starts(seed)
        _write_json(AUDIT_DIR / "cold_runs.json", cold_doc)
        _write_log(
            "09_cold_runs_3x.log",
            [("THREE_EMPTY_VOLUME_COLD_RUNS", ["reproduce_all.py", "--cold-3x"], 0, cold_ms, cold_log_txt)],
        )

        # ---------------------------------------------------------------------
        # Model Trial Telemetry Integration & Audit (Zero Fabricated Tokens)
        # ---------------------------------------------------------------------
        ext_trial = REPO_ROOT.parent / "real_blind_trial_18564.json"
        in_repo_trial = AUDIT_DIR / "model_trial_report.json"
        if ext_trial.is_file() and not in_repo_trial.is_file():
            shutil.copy2(ext_trial, in_repo_trial)

        blind_trial_summary: dict[str, Any] = {
            "status": "pending_host_blind_llm_trial",
            "note": "Deterministic M1..M5 checkpoints recorded honestly with tokens=0; run host blind trial to populate real LLM token telemetry.",
        }
        if in_repo_trial.is_file():
            tdoc = json.loads(in_repo_trial.read_text(encoding="utf-8"))
            tok_in = int(tdoc.get("tokens_in", tdoc.get("tokens_total_measured", 0)))
            tok_out = int(tdoc.get("tokens_out", 0))
            trajectory_records.append(
                {
                    "ts": str(tdoc["finished_at_utc"]),
                    "milestone": "BLIND_TRIAL",
                    "event": "real_isolated_blind_model_trial_completed",
                    "model": str(tdoc["model"]),
                    "command": f"isolated_blind_trial({tdoc['model']}) -> bash tests/test.sh",
                    "wait_ms": int(tdoc["wall_ms"]),
                    "tokens_in": tok_in,
                    "tokens_out": tok_out,
                    "exit_code": int(tdoc["clean_eval_exit_code"]),
                    "clean_eval_reward": int(tdoc["clean_eval_reward"]),
                    "artifact_sha256": str(tdoc["patch_sha256"]),
                    "measured_external_connect_attempts": measured_ext_connects,
                }
            )
            step_exit_codes["audit/model_trial_report.json"] = int(tdoc["clean_eval_exit_code"])
            blind_trial_summary = {
                "status": "completed",
                "model": str(tdoc["model"]),
                "tokens_total_measured": tok_in + tok_out,
                "clean_eval_reward": int(tdoc["clean_eval_reward"]),
            }

        trajectory_records.sort(key=lambda r: str(r["ts"]))
        trial_jsonl_path = AUDIT_DIR / "model_trial.jsonl"
        trial_jsonl_path.write_text(
            "\n".join(json.dumps(r, sort_keys=True) for r in trajectory_records) + "\n",
            encoding="utf-8",
        )

        cmd_tr_pos = [sys.executable, "scripts/audit_trial.py", "--trace-file", "audit/model_trial.jsonl"]
        rc_tr_pos, out_tr_pos, ms_tr_pos = _run_cmd(cmd_tr_pos)
        if rc_tr_pos != 0:
            raise RuntimeError(f"audit_trial.py positive failed:\n{out_tr_pos}")

        with tempfile.TemporaryDirectory(prefix="tr_neg_") as ttmp:
            bad_tr = Path(ttmp) / "bad_trial.jsonl"
            bad_recs = [dict(r) for r in trajectory_records]
            del bad_recs[-1]["tokens_in"]
            bad_tr.write_text("\n".join(json.dumps(r) for r in bad_recs) + "\n", encoding="utf-8")
            rc_tr_neg, out_tr_neg, ms_tr_neg = _run_cmd(
                [sys.executable, "scripts/audit_trial.py", "--trace-file", str(bad_tr)]
            )
            if rc_tr_neg == 0:
                raise RuntimeError("audit_trial.py negative control (missing tokens_in) did not fail!")

        _write_log(
            "07_trial_telemetry_audit.log",
            [
                ("TRIAL_TELEMETRY_AUDIT_POSITIVE", cmd_tr_pos, rc_tr_pos, ms_tr_pos, out_tr_pos),
                ("TRIAL_TELEMETRY_AUDIT_NEGATIVE", ["audit_trial.py"], rc_tr_neg, ms_tr_neg, out_tr_neg),
            ],
        )

        # ---------------------------------------------------------------------
        # License, Dual-Arch Wheelhouse SHA-256 & Zero-Host-Path-Leak Audit
        # ---------------------------------------------------------------------
        _clean_runtime_junk(REPO_ROOT)
        cmd_lic_pos = [sys.executable, "scripts/check_licenses.py"]
        rc_lic_pos, out_lic_pos, ms_lic_pos = _run_cmd(cmd_lic_pos)
        if rc_lic_pos != 0:
            raise RuntimeError(f"check_licenses.py positive failed:\n{out_lic_pos}")

        with tempfile.TemporaryDirectory(prefix="lic_neg_") as ltmp:
            rc_lic_neg, out_lic_neg, ms_lic_neg = _run_cmd(
                [sys.executable, "scripts/check_licenses.py", "--root-dir", str(ltmp)]
            )
            if rc_lic_neg == 0:
                raise RuntimeError("check_licenses.py negative control did not fail!")

        _write_log(
            "08_license_and_supply_chain.log",
            [
                ("LICENSE_AND_WHEELHOUSE_POSITIVE", cmd_lic_pos, rc_lic_pos, ms_lic_pos, out_lic_pos),
                ("LICENSE_NEGATIVE_MISSING_FILES", ["check_licenses.py"], rc_lic_neg, ms_lic_neg, out_lic_neg),
            ],
        )
        # Re-verify zero host path leaks after writing log 08
        rc_lic_recheck, out_lic_recheck, _ = _run_cmd(cmd_lic_pos)
        if rc_lic_recheck != 0:
            raise RuntimeError(f"Post-log host path leak detected:\n{out_lic_recheck}")
    finally:
        socket.socket.connect = orig_connect  # type: ignore[assignment]

    _clean_runtime_junk(REPO_ROOT)

    # -------------------------------------------------------------------------
    # Build & Self-Verify Cryptographic SHA-256 Manifest (audit/index.json)
    # -------------------------------------------------------------------------
    now_ts = _utc_now()
    entries: list[dict[str, Any]] = []
    leaves: list[str] = []

    def _classify_file(rel: str) -> tuple[str, str]:
        if rel.startswith("workspace/migrations/"):
            return "sql_migration", "static_authoring"
        if rel.startswith("workspace/S0/"):
            return "corrupted_baseline_snapshot_s0", "python3 workspace/seed_data.py --seed 18564 --write-s0"
        if rel.startswith("workspace/"):
            return "candidate_starter_workspace", "static_authoring (verified nop reward=0)"
        if rel.startswith("solution/"):
            return "reference_solution", "static_authoring (verified reference reward=1)"
        if rel.startswith("tests/"):
            return "blackbox_verifier_suite", "static_authoring"
        if rel.startswith("milestones/"):
            return "milestone_dag_and_checkpoints", "python3 scripts/check_milestones.py"
        if rel.startswith("vendor/"):
            return "offline_dual_arch_wheelhouse", "sha256sum -c vendor/SHA256SUMS"
        if rel.startswith("scripts/"):
            return "verification_and_audit_scripts", "static_authoring"
        if rel.startswith("audit/"):
            return "verification_evidence_and_logs", "bash scripts/verify.sh --seed 18564"
        return "harbor_environment_and_docs", "static_authoring"

    for fp in sorted(REPO_ROOT.rglob("*")):
        if not fp.is_file():
            continue
        rel = fp.relative_to(REPO_ROOT).as_posix()
        if (
            rel == "audit/index.json"
            or "/__pycache__/" in f"/{rel}"
            or rel.endswith(".pyc")
            or rel.startswith(".git/")
            or rel.startswith(".pytest_cache/")
        ):
            continue
        sha = _sha256_file(fp)
        cat, gen_by = _classify_file(rel)
        entries.append(
            {
                "path": rel,
                "category": cat,
                "size_bytes": fp.stat().st_size,
                "generated_by": gen_by,
                "exit_code": step_exit_codes.get(rel, 0),
                "timestamp_utc": now_ts,
                "sha256": sha,
            }
        )
        leaves.append(f"{rel}:{sha}")

    merkle_root = hashlib.sha256("\n".join(sorted(leaves)).encode("utf-8")).hexdigest()
    active_db_kind = "postgresql" if os.environ.get("DATABASE_URL", "").startswith("postgres") else "sqlite"
    index_doc = {
        "project": "logistics-pipeline-refactor-18564",
        "problem_code": "09551",
        "order_id": 18564,
        "generated_utc": now_ts,
        "verified_runtime": f"{platform.system().lower()}/{platform.machine()} (Python {platform.python_version()}, db_backend={active_db_kind}, sqlite={sqlite3.sqlite_version})",
        "container_spec": "Dockerfile + compose.yaml pinned by multi-arch RepoDigest (python:3.12.8-slim-bookworm, postgres:16.6-alpine3.20, redis:7.2-alpine; internal: true; UID 1000; 39 offline wheels in vendor/SHA256SUMS)",
        "summary": {
            "seed": seed,
            "canonical_seed_sha256": canonical_seed_sha,
            "total_seeded_waybills": 12000,
            "total_seeded_scan_packets": 36000,
            "nop_reward": 0,
            "nop_exit_code": rc_nop,
            "reference_reward": 1,
            "reference_exit_code": 0,
            "cold_runs_3x_identical": True,
            "cold_runs_canonical_digest": cold_doc["canonical_global_business_digest_sha256"],
            "targeted_business_mutants_killed": mut_doc["targeted_business_mutants_killed"],
            "targeted_business_mutants_total": mut_doc["targeted_business_mutants_total"],
            "mutation_total": mut_doc["total_mutants"],
            "mutation_killed": mut_doc["killed_mutants"],
            "mutation_harness_errors": mut_doc["harness_error_mutants"],
            "mutation_kill_rate": mut_doc["kill_rate"],
            "anticheat_probes_passed": ac_doc["probes_passed"],
            "anticheat_probes_total": ac_doc["probes_total"],
            "measured_external_connect_attempts": measured_ext_connects,
            "blind_model_trial": blind_trial_summary,
            "tracked_files_count": len(entries),
        },
        "manifest_root_sha256": merkle_root,
        "files": entries,
    }
    index_path = AUDIT_DIR / "index.json"
    _write_json(index_path, index_doc)

    verified = verify_index_manifest(index_path)
    print(
        json.dumps(
            {
                "status": "ALL_GATES_PASSED",
                "nop_reward": 0,
                "reference_reward": 1,
                "cold_runs_3x_identical": True,
                "targeted_business_mutants_killed": f"{mut_doc['targeted_business_mutants_killed']}/8",
                "mutation_total": mut_doc["total_mutants"],
                "mutation_killed": mut_doc["killed_mutants"],
                "mutation_kill_rate": mut_doc["kill_rate"],
                "anticheat_probes": f"{ac_doc['probes_passed']}/{ac_doc['probes_total']}",
                "verified_files": verified["verified_files"],
                "manifest_root_sha256": verified["manifest_root_sha256"],
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Reproduce all Order #18564 E01..E06 gates and SHA-256 manifest")
    parser.add_argument("--seed", type=int, default=18564)
    parser.add_argument("--stage", default="all")
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()

    if args.verify_only:
        res = verify_index_manifest(AUDIT_DIR / "index.json")
        print(json.dumps(res, sort_keys=True))
        return 0

    return run_stages(seed=args.seed, stage=args.stage)


if __name__ == "__main__":
    raise SystemExit(main())
