#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TARGET_WS="${HARBOR_WORKSPACE_DIR:-${REPO_ROOT}/workspace}"

export HARBOR_WORKSPACE_DIR="${TARGET_WS}"
export PYTHONPATH="${TARGET_WS}:${REPO_ROOT}:${PYTHONPATH:-}"
export PYTHONDONTWRITEBYTECODE=1

START_MS="$(python3 -c 'import time; print(int(time.time() * 1000))')"
TMP_OUT="$(mktemp)"
trap 'rm -f "${TMP_OUT}"' EXIT

set +e
if command -v pytest >/dev/null 2>&1; then
  pytest "${SCRIPT_DIR}" -q --tb=short >"${TMP_OUT}" 2>&1
  TEST_RC=$?
else
  python3 -m unittest discover -s "${SCRIPT_DIR}" -p "test_*.py" -v >"${TMP_OUT}" 2>&1
  TEST_RC=$?
fi
set -e

END_MS="$(python3 -c 'import time; print(int(time.time() * 1000))')"
ELAPSED_MS=$((END_MS - START_MS))

if [[ ${TEST_RC} -eq 0 ]]; then
  REWARD=1
else
  REWARD=0
fi

cat "${TMP_OUT}"
echo "HARBOR_REWARD=${REWARD}"

if [[ -d "/logs/verifier" && -w "/logs/verifier" ]]; then
  printf "%s\n" "${REWARD}" > /logs/verifier/reward.txt
fi

if [[ -n "${HARBOR_REPORT_JSON:-}" ]]; then
  python3 - "${HARBOR_REPORT_JSON}" "${REWARD}" "${TEST_RC}" "${ELAPSED_MS}" "${TMP_OUT}" << 'PY'
import datetime, json, pathlib, sys
report_path = pathlib.Path(sys.argv[1])
reward = int(sys.argv[2])
exit_code = int(sys.argv[3])
duration_ms = int(sys.argv[4])
out_text = pathlib.Path(sys.argv[5]).read_text(encoding="utf-8", errors="replace")
lines = [ln for ln in out_text.splitlines() if ln.strip()]
doc = {
    "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "reward": reward,
    "exit_code": exit_code,
    "duration_ms": duration_ms,
    "output_tail": "\n".join(lines[-25:]),
}
report_path.parent.mkdir(parents=True, exist_ok=True)
report_path.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
PY
fi

exit "${TEST_RC}"
