#!/usr/bin/env bash
# Launch the Stratum live dashboard server.
#   ./scripts/run_server.sh                  # default port 8080, 4 shards
#   ./scripts/run_server.sh 9090 8           # port 9090, 8 shards
set -euo pipefail
cd "$(dirname "$0")/.."
[ -x code/build/stratum_server ] || ./scripts/build.sh
exec code/build/stratum_server --port "${1:-8080}" --shards "${2:-4}"
