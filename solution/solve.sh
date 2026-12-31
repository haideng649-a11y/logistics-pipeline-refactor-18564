#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TARGET_WS="${HARBOR_WORKSPACE_DIR:-${REPO_ROOT}/workspace}"

if [[ ! -d "${TARGET_WS}" ]]; then
  echo "ERROR: HARBOR_WORKSPACE_DIR does not exist: ${TARGET_WS}" >&2
  exit 1
fi

cp "${SCRIPT_DIR}/app/ingest/consumer.py" "${TARGET_WS}/ingest/consumer.py"
cp "${SCRIPT_DIR}/app/pipeline/reducer.py" "${TARGET_WS}/pipeline/reducer.py"
cp "${SCRIPT_DIR}/app/pipeline/backfill.py" "${TARGET_WS}/pipeline/backfill.py"
cp "${SCRIPT_DIR}/app/dispatch_api/service.py" "${TARGET_WS}/dispatch_api/service.py"

PYTHONPATH="${TARGET_WS}" HARBOR_WORKSPACE_DIR="${TARGET_WS}" python3 "${TARGET_WS}/seed_data.py" --seed "${HARBOR_SEED:-18564}" >/dev/null
echo "REFERENCE_SOLUTION_APPLIED=1"
