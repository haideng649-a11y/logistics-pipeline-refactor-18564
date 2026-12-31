#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TARGET_WS="${HARBOR_WORKSPACE_DIR:-${REPO_ROOT}/workspace}"
export HARBOR_WORKSPACE_DIR="${TARGET_WS}"
export PYTHONPATH="${TARGET_WS}:${REPO_ROOT}:${PYTHONPATH:-}"
export PYTHONDONTWRITEBYTECODE=1

python3 -m unittest tests.test_e02_late_overflow_and_boundary.TestE02LateOverflowAndBoundary.test_oversized_waybill_rejected_and_noop_recompute_keeps_revision tests.test_e03_atomic_pointer_concurrency.TestE03AtomicPointerConcurrency.test_tampered_manifest_row_detected_against_pointer_digest -v
echo "MILESTONE_M3_PASSED=1"
