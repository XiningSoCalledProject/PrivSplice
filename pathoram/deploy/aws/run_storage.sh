#!/usr/bin/env bash
# On the STORAGE machine:  MAX_SHARDS=64 ./run_storage.sh
set -euo pipefail
BUILD=${BUILD:-build-net}; MAX_SHARDS=${MAX_SHARDS:-64}; STORAGE_BASE=${STORAGE_BASE:-7000}
exec "$BUILD/deflex_storage_server" --base-port "$STORAGE_BASE" --count "$MAX_SHARDS"
