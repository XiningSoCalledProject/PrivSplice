#!/usr/bin/env bash
# --window-hook for ycsb_deflex:  window_hook.sh start|end <out prefix>
# Snapshots every node's counters (NODES_FILE, default: this machine only)
# into <out>_nodes_start.txt / <out>_nodes_end.txt.
set -euo pipefail
WHICH=${1:?start|end}; OUT=${2:?out prefix}
exec "$(dirname "$0")/node_counters.sh" "${NODES_FILE:--}" "${OUT}_nodes_${WHICH}.txt"
