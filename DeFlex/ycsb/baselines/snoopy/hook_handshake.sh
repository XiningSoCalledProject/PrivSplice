#!/usr/bin/env bash
# --hook for ycsb_client INSIDE the QP container (10/31/26).  The container has
# no ssh keys, so it asks run_snoopy_multi.sh (on the host) to take the
# node_counters.sh snapshot of every machine, and waits until the file exists.
#   hook_handshake.sh start|end <out prefix>
WHICH=${1:?start|end}; OUT=${2:?out prefix}
touch "${OUT}_nodes_${WHICH}.req"
for _ in $(seq 600); do [ -s "${OUT}_nodes_${WHICH}.txt" ] && exit 0; sleep 0.05; done
echo "hook_handshake: no snapshot from the host after 30 s" >&2; exit 1
