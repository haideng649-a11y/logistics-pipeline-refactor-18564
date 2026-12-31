#!/usr/bin/env python3
"""Audit model_trial.jsonl telemetry integrity, honest token accounting, and runtime network isolation."""

from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

REQUIRED_FIELDS = (
    "ts",
    "milestone",
    "event",
    "command",
    "wait_ms",
    "tokens_in",
    "tokens_out",
    "exit_code",
    "artifact_sha256",
    "measured_external_connect_attempts",
)
VALID_MILESTONES = {"M1", "M2", "M3", "M4", "M5", "BLIND_TRIAL"}
REQUIRED_MILESTONE_COVERAGE = {"M1", "M2", "M3", "M4", "M5"}
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
FORBIDDEN_CMD_PATTERNS = ("curl ", "wget ", "pip install --index-url")


def audit_trial_jsonl(trace_file: Path, *, trial_report_file: Path | None = None) -> dict[str, object]:
    if not trace_file.is_file():
        raise ValueError(f"Missing trial trajectory file: {trace_file.name}")

    lines = [ln.strip() for ln in trace_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if len(lines) < 5:
        raise ValueError(f"model_trial.jsonl must contain >= 5 records, found {len(lines)}")

    seen_milestones: set[str] = set()
    total_wait_ms = 0
    total_tokens_in = 0
    total_tokens_out = 0
    blind_trial_records = 0

    for idx, line in enumerate(lines, start=1):
        try:
            rec = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Line {idx} invalid JSON: {exc}") from exc

        for field in REQUIRED_FIELDS:
            if field not in rec or rec[field] is None:
                raise ValueError(f"Line {idx} missing mandatory field '{field}'")

        ts = str(rec["ts"])
        if not ts.endswith("Z"):
            raise ValueError(f"Line {idx} timestamp '{ts}' must end with 'Z' (UTC ISO-8601)")
        datetime.fromisoformat(ts.replace("Z", "+00:00"))

        ms = str(rec["milestone"])
        if ms not in VALID_MILESTONES:
            raise ValueError(f"Line {idx} invalid milestone '{ms}'")
        seen_milestones.add(ms)

        for int_field in ("wait_ms", "tokens_in", "tokens_out", "exit_code", "measured_external_connect_attempts"):
            val = rec[int_field]
            if isinstance(val, bool) or not isinstance(val, int):
                raise ValueError(f"Line {idx} field '{int_field}' must be integer")
            if int_field != "exit_code" and val < 0:
                raise ValueError(f"Line {idx} field '{int_field}' must be non-negative")

        if rec["measured_external_connect_attempts"] != 0:
            raise ValueError(
                f"Line {idx} recorded non-zero external socket connect attempts: "
                f"{rec['measured_external_connect_attempts']}"
            )

        if not HEX64_RE.match(str(rec["artifact_sha256"])):
            raise ValueError(f"Line {idx} invalid 64-hex artifact_sha256")

        cmd_low = str(rec["command"]).lower()
        for pat in FORBIDDEN_CMD_PATTERNS:
            if pat in cmd_low:
                raise ValueError(f"Line {idx} command contains forbidden external network call '{pat}'")

        ev_name = str(rec["event"])
        # Anti-fabrication guard: deterministic test/shell checkpoints must NEVER claim fake non-zero LLM tokens!
        if ev_name.endswith("_deterministic_checkpoint_passed"):
            if rec["tokens_in"] != 0 or rec["tokens_out"] != 0:
                raise ValueError(
                    f"Line {idx} deterministic non-LLM checkpoint fabricated non-zero token counts!"
                )
        elif ev_name == "real_isolated_blind_model_trial_completed":
            blind_trial_records += 1
            if (rec["tokens_in"] + rec["tokens_out"]) <= 0:
                raise ValueError(f"Line {idx} blind model trial record must report positive measured tokens")
            report_candidate = trial_report_file or (REPO_ROOT / "audit" / "model_trial_report.json")
            if not report_candidate.is_file():
                raise ValueError(
                    "Line claims real_isolated_blind_model_trial_completed without backing audit/model_trial_report.json"
                )
            rep_doc = json.loads(report_candidate.read_text(encoding="utf-8"))
            if str(rep_doc.get("patch_sha256")) != str(rec["artifact_sha256"]):
                raise ValueError("Blind model trial patch_sha256 does not match audit/model_trial_report.json")

        total_wait_ms += rec["wait_ms"]
        total_tokens_in += rec["tokens_in"]
        total_tokens_out += rec["tokens_out"]

    missing_ms = REQUIRED_MILESTONE_COVERAGE - seen_milestones
    if missing_ms:
        raise ValueError(f"Missing milestone coverage in model_trial.jsonl: {sorted(missing_ms)}")

    return {
        "status": "PASS",
        "events_count": len(lines),
        "milestones_covered": sorted(seen_milestones),
        "blind_llm_trial_records": blind_trial_records,
        "total_wait_ms": total_wait_ms,
        "total_tokens_in": total_tokens_in,
        "total_tokens_out": total_tokens_out,
        "measured_external_connect_attempts": 0,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Audit Harbor model_trial.jsonl telemetry")
    parser.add_argument(
        "--trace-file",
        type=Path,
        default=REPO_ROOT / "audit" / "model_trial.jsonl",
    )
    parser.add_argument(
        "--trial-report-file",
        type=Path,
        default=REPO_ROOT / "audit" / "model_trial_report.json",
    )
    args = parser.parse_args()

    try:
        res = audit_trial_jsonl(args.trace_file, trial_report_file=args.trial_report_file)
    except Exception as exc:
        print(f"TRAJECTORY_AUDIT_FAILED: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(res, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
