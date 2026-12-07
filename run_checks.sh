#!/usr/bin/env bash
# Full local verification: unit tests (stdlib unittest) + injected crash matrix.
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"

echo "=== [1/2] unit / integration tests ==="
python3 -m unittest discover -s tests -v

echo
echo "=== [2/2] crash / short-write / random-read matrix (real subprocesses) ==="
python3 run_verification.py matrix "$@"

echo
echo "All checks finished. Reports:"
echo "  /workspace/verification-report.md"
echo "  /workspace/verification-report.json"
