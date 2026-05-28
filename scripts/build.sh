#!/usr/bin/env bash
# Configure + build libstratum and run native tests.
set -euo pipefail
cd "$(dirname "$0")/.."

BUILD_DIR="code/build"
mkdir -p "$BUILD_DIR"
( cd "$BUILD_DIR" && cmake .. -DCMAKE_BUILD_TYPE=Release >/dev/null && cmake --build . -j )
echo
echo "Running C++ tests..."
"$BUILD_DIR"/test_basic
