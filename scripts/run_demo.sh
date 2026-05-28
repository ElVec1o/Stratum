#!/usr/bin/env bash
# Convenience wrapper. Usage: ./scripts/run_demo.sh 02_throughput_bench.py
set -euo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate
export PYTHONPATH="$PWD/python:${PYTHONPATH:-}"
python "demo/${1:-02_throughput_bench.py}"
