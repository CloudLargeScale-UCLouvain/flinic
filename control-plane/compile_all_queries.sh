#!/usr/bin/env bash

set -u -o pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

JOBMANAGER_RPC_ADDRESS="${JOBMANAGER_RPC_ADDRESS:-localhost}"
VENV_PATH="${VENV_PATH:-$REPO_ROOT/.venv}"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [[ -f "$VENV_PATH/bin/activate" ]]; then
  # shellcheck disable=SC1090
  source "$VENV_PATH/bin/activate"
fi


shopt -s nullglob
query_files=("$SCRIPT_DIR"/queries/q*.sql)

if [[ ${#query_files[@]} -eq 0 ]]; then
  echo "No queries found matching $SCRIPT_DIR/queries/q*.sql"
  exit 1
fi

ok_count=0
fail_count=0

for query_file in "${query_files[@]}"; do
  query_name="$(basename "$query_file" .sql)"

  echo "=== QUERY $query_name ==="
  # ONE_PHASE: alloy chains local and global window aggregates, which two-phase plans do not support
  if AGG_PHASE_STRATEGY=ONE_PHASE \
    JOBMANAGER_RPC_ADDRESS="$JOBMANAGER_RPC_ADDRESS" \
    EXECUTION_MODE=COMPILE \
    QUERY="$query_name" \
    "$PYTHON_BIN" "$SCRIPT_DIR/control-plane.py" 2>&1; then
    echo "OK"
    ((ok_count+=1))
  else
    echo "FAIL"
    ((fail_count+=1))
  fi
done

echo
echo "Summary: ${ok_count} succeeded, ${fail_count} failed."

if [[ $fail_count -ne 0 ]]; then
  exit 1
fi
