#!/usr/bin/env bash
# Runs ON a server node (pushed there by snoopy_nodes.sh).  Starts / stops the
# subORAMs this node hosts, all in one container (snoopy-ycsb image, SGX
# simulation, host network) named snoopy_sub.
#
#   snoopy_node.sh check
#   snoopy_node.sh start      # every cfg/suboram_*.json in this directory -> one suboram_host each
#   snoopy_node.sh stop
# Files live in the directory of this script (REMOTE_DIR on the QP side, default ~/snoopy).
set -euo pipefail
D=$(cd "$(dirname "$0")" && pwd); cd "$D"
CMD=${1:?check|start|stop}
case "$CMD" in
  check)
    command -v docker >/dev/null || { echo "$(hostname): docker MISSING (snoopy_nodes.sh setup)"; exit 1; }
    docker image inspect snoopy-ycsb >/dev/null 2>&1 || { echo "$(hostname): image snoopy-ycsb MISSING (snoopy_nodes.sh push)"; exit 1; }
    echo "$(hostname): ok ($(nproc) vCPUs, image $(docker image inspect -f '{{.Id}}' snoopy-ycsb | cut -c8-19))" ;;
  start)
    docker rm -f snoopy_sub >/dev/null 2>&1 || true
    n=$(ls cfg/suboram_*.json 2>/dev/null | wc -l)
    [ "$n" -gt 0 ] || { echo "$(hostname): no subORAM configs (0 partitions on this node)"; exit 0; }
    docker run -d --name snoopy_sub --network host --ipc host -u "$(id -u):$(id -g)" -e HOME=/tmp \
      -e OE_SIMULATION=1 -v "$D":/work -w /work snoopy-ycsb bash -c '
        B=/snoopy/build
        for f in /work/cfg/suboram_*.json; do
          stdbuf -oL -eL $B/suboram/host/suboram_host $B/suboram/enc/suboram_enc.signed "$f" > "${f%.json}.log" 2>&1 &
        done
        wait' >/dev/null
    echo "$(hostname): started $n subORAMs" ;;
  stop)
    docker rm -f snoopy_sub >/dev/null 2>&1 || true
    echo "$(hostname): stopped" ;;
  *) echo "unknown command $CMD"; exit 2 ;;
esac
