#!/usr/bin/env bash
# Create an isolated venv at .venv/ and install python deps.
set -euo pipefail
cd "$(dirname "$0")/.."

PY="${PYTHON:-python3}"
if [ ! -d .venv ]; then
    "$PY" -m venv .venv
fi
# shellcheck disable=SC1091
source .venv/bin/activate

python -m pip install --upgrade pip wheel >/dev/null
python -m pip install -r requirements.txt

echo
echo "venv ready. Activate with:"
echo "    source .venv/bin/activate"
