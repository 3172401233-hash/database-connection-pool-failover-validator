#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

echo "== compileall =="
python3 -m compileall -q db_failover_validator tests run_validator.py

echo "== unit tests =="
python3 -m unittest discover -s tests -p 'test_*.py' -v

echo "== full acceptance =="
python3 run_validator.py acceptance

echo "== demo smoke =="
python3 run_validator.py demo

echo "All checks passed."
