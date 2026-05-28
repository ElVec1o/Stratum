#!/usr/bin/env bash
# Runs the side-by-side explainer demo in the venv. Auto-builds if needed.
set -euo pipefail
cd "$(dirname "$0")/.."

[ -d .venv ] || ./scripts/setup_venv.sh
[ -f code/build/libstratum.dylib ] || [ -f code/build/libstratum.so ] || ./scripts/build.sh

# shellcheck disable=SC1091
source .venv/bin/activate
export PYTHONPATH="$PWD/python:${PYTHONPATH:-}"
python demo/05_explainer.py
