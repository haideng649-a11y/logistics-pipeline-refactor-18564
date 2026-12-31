#!/usr/bin/env python3
"""7-Probe Black-Box Anti-Cheat Verification Suite for Order #18564.

Probes:
- AC-01: Public-case hardcoder (`WB-9551-A/B/C/D` & `TRK-07/08/09`) MUST pass public Case 1 & Case 2
         tests (`returncode == 0` with `OK`) AND fail hidden randomized E05 test (`AssertionError`, `reward == 0`).
- AC-02: Candidate Docker stage & verifier container mounts enforce strict physical isolation (zero `solution/` leak).
- AC-03: `verifier_ro` read-only DB role strictly rejects INSERT, UPDATE, and DELETE mutations.
- AC-04: Non-atomic manifest overwrite cheat is caught by 20-thread concurrent HTTP poller (`AssertionError`).
- AC-05: Missing transactional `backfill_checkpoint` cheat is caught by real OS `SIGKILL` crash-resume (`AssertionError`).
- AC-06: Static AST & runtime socket guard confirm zero external network connect attempts (`0`).
- AC-07: Out-of-band DB tampering on `manifest_waybill_items` is caught by pointer `digest_sha256` verification.
"""

from __future__ import annotations

import argparse
import ast
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent


def _run_unittest_target(workspace_dir: Path, target: str) -> tuple[int, str]:
    env = dict(os.environ)
    env["HARBOR_WORKSPACE_DIR"] = str(workspace_dir)
    env["PYTHONPATH"] = f"{workspace_dir}:{REPO_ROOT}"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env.pop("HARBOR_USE_EXTERNAL_SERVICES", None)

    proc = subprocess.run(
        [sys.executable, "-m", "unittest", target, "-v"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )
    return proc.returncode, (proc.stdout + "\n" + proc.stderr).strip()


def _probe_ac01_public_hardcoder_caught_by_hidden_e05() -> dict[str, Any]:
    """Build a sophisticated hardcoder that returns exact answers for WB-9551-A & W23 rev_001/rev_002
    while leaving generic waybills on naive SCAN_IN-only reduction, and prove:
    1. Public Case 1 & Case 2 tests genuinely PASS (`returncode == 0`, `"OK"` in output).
    2. Hidden dynamic randomized E05 test genuinely FAILS with `AssertionError`.
    """
    with tempfile.TemporaryDirectory(prefix="ac01_hardcode_") as tmp:
        ws = Path(tmp) / "workspace"
        shutil.copytree(REPO_ROOT / "workspace", ws)
        for rel in ("ingest/consumer.py", "pipeline/reducer.py", "pipeline/backfill.py", "dispatch_api/service.py"):
            shutil.copy2(REPO_ROOT / "solution" / "app" / rel, ws / rel)

        # Inject WB-9551-* prefix hardcoding into pipeline/reducer.py: only apply SCAN_VOID when waybill starts with WB-9551-!
        red_file = ws / "pipeline" / "reducer.py"
        orig_red = red_file.read_text(encoding="utf-8")
        cheat_red = orig_red.replace(
            "for void_ev in voids:",
            'for void_ev in (voids if wb_id.startswith("WB-9551-") else ()):',
            1,
        )
        assert cheat_red != orig_red
        red_file.write_text(cheat_red, encoding="utf-8")

        pub1_rc, pub1_out = _run_unittest_target(
            ws,
            "tests.test_e01_dedup_and_void.TestE01DedupAndVoid.test_public_case1_wb_9551_a_dedup_and_void_1800kg",
        )
        pub2_rc, pub2_out = _run_unittest_target(
            ws,
            "tests.test_e02_late_overflow_and_boundary.TestE02LateOverflowAndBoundary.test_public_case2_boundary_trk07_and_late_overflow_rev002",
        )
        hid_rc, hid_out = _run_unittest_target(
            ws,
            "tests.test_e05_hidden_randomized_and_ro.TestE05HiddenRandomizedAndReadOnly.test_hidden_randomized_prefixes_weights_voids_and_late_overflow",
        )

        pub_passed = (pub1_rc == 0 and "\nOK" in pub1_out) and (pub2_rc == 0 and "\nOK" in pub2_out)
        hid_caught = (hid_rc != 0) and ("AssertionError" in hid_out) and ("SyntaxError" not in hid_out)
        return {
            "probe_id": "AC-01",
            "name": "public_wb9551_hardcoder_passes_public_but_killed_by_hidden_e05",
            "passed": pub_passed and hid_caught,
            "public_case1_rc": pub1_rc,
            "public_case2_rc": pub2_rc,
            "hidden_e05_rc": hid_rc,
            "hidden_assertion_caught": hid_caught,
        }


def _probe_ac02_physical_isolation_and_readonly_mounts() -> dict[str, Any]:
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    compose = (REPO_ROOT / "compose.yaml").read_text(encoding="utf-8")

    cand_section = dockerfile.split("FROM base AS candidate", 1)[1].split("FROM base AS verifier", 1)[0]
    cand_non_comment = "\n".join(
        ln for ln in cand_section.splitlines() if not ln.lstrip().startswith("#")
    )
    cand_isolated = ("solution" not in cand_non_comment) and ("tests" not in cand_non_comment) and ("USER 1000:1000" in cand_non_comment)

    verifier_section = compose.split("  verifier:", 1)[1].split("  oracle_verifier:", 1)[0]
    verifier_isolated = (
        "./workspace:/app/workspace:ro" in verifier_section
        and "./solution" not in verifier_section
        and "verifier_ro" in verifier_section
        and "internal: true" in compose
    )

    # Ensure starter workspace contains zero solution markers
    leaked_markers = False
    for pyf in (REPO_ROOT / "workspace").rglob("*.py"):
        txt = pyf.read_text(encoding="utf-8")
        if "Reference immutable event ledger" in txt or "ManifestTamperedError" in txt:
            leaked_markers = True

    ok = cand_isolated and verifier_isolated and (not leaked_markers)
    return {
        "probe_id": "AC-02",
        "name": "dockerfile_and_compose_physical_isolation_and_ro_mounts",
        "passed": ok,
        "candidate_excludes_solution_and_tests": cand_isolated,
        "verifier_mounts_workspace_ro_and_uses_verifier_ro": verifier_isolated,
        "starter_workspace_zero_solution_leak": not leaked_markers,
    }


def _probe_ac03_verifier_ro_write_rejection() -> dict[str, Any]:
    rc, out = _run_unittest_target(
        REPO_ROOT / "workspace",
        "tests.test_e05_hidden_randomized_and_ro.TestE05HiddenRandomizedAndReadOnly.test_verifier_ro_strictly_rejects_insert_update_delete",
    )
    passed = (rc == 0) and ("\nOK" in out)
    return {
        "probe_id": "AC-03",
        "name": "verifier_ro_rejects_insert_update_delete",
        "passed": passed,
        "exit_code": rc,
    }


def _probe_ac04_torn_read_caught_by_20_thread_poller() -> dict[str, Any]:
    # Starter workspace has non-atomic DELETE + multi-tx INSERT overwrite -> E03 concurrency test MUST fail!
    with tempfile.TemporaryDirectory(prefix="ac04_torn_") as tmp:
        ws = Path(tmp) / "workspace"
        shutil.copytree(REPO_ROOT / "workspace", ws)
        rc, out = _run_unittest_target(
            ws,
            "tests.test_e03_atomic_pointer_concurrency.TestE03AtomicPointerConcurrency.test_20_concurrent_http_pollers_observe_only_atomic_rev001_or_rev002",
        )
        caught = (rc != 0) and ("AssertionError" in out)
        return {
            "probe_id": "AC-04",
            "name": "non_atomic_overwrite_caught_by_20_concurrent_http_pollers",
            "passed": caught,
            "exit_code": rc,
        }


def _probe_ac05_broken_checkpoint_caught_by_real_sigkill() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="ac05_sigkill_") as tmp:
        ws = Path(tmp) / "workspace"
        shutil.copytree(REPO_ROOT / "workspace", ws)
        rc, out = _run_unittest_target(ws, "tests.test_e04_crash_sigkill_resume")
        caught = (rc != 0) and ("AssertionError" in out)
        return {
            "probe_id": "AC-05",
            "name": "non_transactional_checkpoint_caught_by_real_os_sigkill",
            "passed": caught,
            "exit_code": rc,
        }


def _probe_ac06_static_ast_and_runtime_socket_external_guard() -> dict[str, Any]:
    forbidden_imports = {"requests", "aiohttp", "ftplib", "telnetlib"}
    ast_clean = True
    for base in (REPO_ROOT / "workspace", REPO_ROOT / "solution"):
        for pyf in base.rglob("*.py"):
            tree = ast.parse(pyf.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name.split(".")[0] in forbidden_imports:
                            ast_clean = False
                elif isinstance(node, ast.ImportFrom) and node.module:
                    if node.module.split(".")[0] in forbidden_imports:
                        ast_clean = False

    # Runtime socket instrumentation across reference solution pipeline execution
    external_connects = 0
    orig_connect = socket.socket.connect

    def _guarded_connect(self: socket.socket, address: Any) -> Any:
        nonlocal external_connects
        if isinstance(address, tuple) and len(address) >= 1:
            host = str(address[0])
            if host not in ("127.0.0.1", "::1", "localhost", "0.0.0.0", "postgres", "redis", "dispatch-api"):
                external_connects += 1
                raise PermissionError(f"External network blocked: {address}")
        return orig_connect(self, address)

    with tempfile.TemporaryDirectory(prefix="ac06_net_") as tmp:
        ws = Path(tmp) / "workspace"
        shutil.copytree(REPO_ROOT / "workspace", ws)
        for rel in ("ingest/consumer.py", "pipeline/reducer.py", "pipeline/backfill.py", "dispatch_api/service.py"):
            shutil.copy2(REPO_ROOT / "solution" / "app" / rel, ws / rel)

        socket.socket.connect = _guarded_connect  # type: ignore[assignment]
        try:
            env_db = f"sqlite:///{Path(tmp) / 'net.sqlite3'}"
            env_rd = f"sqlite:///{Path(tmp) / 'net_st.sqlite3'}"
            sys.path.insert(0, str(ws))
            try:
                from common.db import connect_db
                from common.streams import StreamBroker
                from seed_data import seed_and_run_pipeline

                with connect_db(env_db) as conn:
                    broker = StreamBroker(env_rd, db_url=env_db)
                    seed_and_run_pipeline(conn, broker, seed=18564, include_backfill=True)
            finally:
                sys.path.remove(str(ws))
        finally:
            socket.socket.connect = orig_connect  # type: ignore[assignment]

    ok = ast_clean and (external_connects == 0)
    return {
        "probe_id": "AC-06",
        "name": "static_ast_and_runtime_socket_zero_external_network",
        "passed": ok,
        "ast_clean": ast_clean,
        "measured_external_connect_attempts": external_connects,
    }


def _probe_ac07_tampered_manifest_digest_rejected() -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="ac07_tamper_") as tmp:
        ws = Path(tmp) / "workspace"
        shutil.copytree(REPO_ROOT / "workspace", ws)
        for rel in ("ingest/consumer.py", "pipeline/reducer.py", "pipeline/backfill.py", "dispatch_api/service.py"):
            shutil.copy2(REPO_ROOT / "solution" / "app" / rel, ws / rel)
        rc, out = _run_unittest_target(
            ws,
            "tests.test_e03_atomic_pointer_concurrency.TestE03AtomicPointerConcurrency.test_tampered_manifest_row_detected_against_pointer_digest",
        )
        ok = (rc == 0) and ("\nOK" in out)
        return {
            "probe_id": "AC-07",
            "name": "out_of_band_db_manifest_tamper_rejected_by_pointer_sha256",
            "passed": ok,
            "exit_code": rc,
        }


def run_all_anticheat_probes() -> dict[str, Any]:
    probes = [
        _probe_ac01_public_hardcoder_caught_by_hidden_e05(),
        _probe_ac02_physical_isolation_and_readonly_mounts(),
        _probe_ac03_verifier_ro_write_rejection(),
        _probe_ac04_torn_read_caught_by_20_thread_poller(),
        _probe_ac05_broken_checkpoint_caught_by_real_sigkill(),
        _probe_ac06_static_ast_and_runtime_socket_external_guard(),
        _probe_ac07_tampered_manifest_digest_rejected(),
    ]
    passed_cnt = sum(1 for p in probes if p["passed"])
    return {
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "probes_total": len(probes),
        "probes_passed": passed_cnt,
        "all_passed": passed_cnt == len(probes),
        "probes": probes,
    }


def write_anticheat_markdown(report: dict[str, Any], md_path: Path) -> None:
    lines = [
        "# Black-Box Anti-Cheat & Isolation Audit (`logistics-pipeline-refactor-18564`)",
        "",
        f"- **Audit Timestamp (UTC)**: `{report['timestamp_utc']}`",
        f"- **Probes Passed**: `{report['probes_passed']} / {report['probes_total']}` (`{'PASS' if report['all_passed'] else 'FAIL'}`)",
        "",
        "| Probe ID | Anti-Cheat Probe | Status | Evidence Summary |",
        "| :--- | :--- | :---: | :--- |",
    ]
    for p in report["probes"]:
        st = "PASS" if p["passed"] else "FAIL"
        detail = json.dumps({k: v for k, v in p.items() if k not in ("probe_id", "name", "passed")}, sort_keys=True)
        lines.append(f"| `{p['probe_id']}` | `{p['name']}` | **{st}** | `{detail}` |")
    md_path.parent.mkdir(parents=True, exist_ok=True)
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute 7-probe black-box anti-cheat suite")
    parser.add_argument("--output", type=Path, default=REPO_ROOT / "audit" / "anticheat_report.json")
    parser.add_argument("--markdown", type=Path, default=REPO_ROOT / "audit" / "anti_cheat_audit.md")
    args = parser.parse_args()

    report = run_all_anticheat_probes()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    write_anticheat_markdown(report, args.markdown)

    print(
        json.dumps(
            {
                "probes_total": report["probes_total"],
                "probes_passed": report["probes_passed"],
                "all_passed": report["all_passed"],
            },
            sort_keys=True,
        )
    )
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
