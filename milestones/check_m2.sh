#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TARGET_WS="${HARBOR_WORKSPACE_DIR:-${REPO_ROOT}/workspace}"
export HARBOR_WORKSPACE_DIR="${TARGET_WS}"
export PYTHONPATH="${TARGET_WS}:${REPO_ROOT}:${PYTHONPATH:-}"
export PYTHONDONTWRITEBYTECODE=1

python3 -m unittest tests.test_e02_late_overflow_and_boundary.TestE02LateOverflowAndBoundary.test_full_12000_waybills_conservation_and_unsplittable_invariant -v
echo "MILESTONE_M2_PASSED=1"
