#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

SEED="18564"
STAGE="all"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --seed)
      SEED="$2"
      shift 2
      ;;
    --stage)
      STAGE="$2"
      shift 2
      ;;
    --verify-only)
      exec python3 "${SCRIPT_DIR}/reproduce_all.py" --verify-only
      ;;
    *)
      echo "Unknown argument: $1" >&2
      echo "Usage: bash scripts/verify.sh --seed 18564 [--stage e01|e02|e03|e04|e05|e06|all] [--verify-only]" >&2
      exit 2
      ;;
  esac
done

exec python3 "${SCRIPT_DIR}/reproduce_all.py" --seed "${SEED}" --stage "${STAGE}"
