#!/usr/bin/env bash
# Runs ON an SP/server node (pushed there by oasis_nodes.sh).  Manages the
# OasisDB partitions this node hosts: one Redis (untrusted storage) + one
# PathORAM Executor per partition, co-located on the node -- the same placement
# as DeFlex (SP + its shards' ORAM storage on one node).
#
#   oasis_node.sh check
#   oasis_node.sh start  <L> <Z> <R> <load dir> <redis base port> <exec base port>   (partition ids on stdin, one per line)
#   oasis_node.sh loaded <exec base port>                                          (partition ids on stdin)
#        prints "ok" when every listed Executor has loaded its DB, "wait", or "dead <part>" + log tail
#   oasis_node.sh stop   [redis base port]
# Files live in the directory of this script (REMOTE_DIR on the QP side).
set -euo pipefail
D=$(cd "$(dirname "$0")" && pwd); cd "$D"
CMD=${1:?check|start|loaded|stop}; shift || true
case "$CMD" in
  check)
    command -v redis-server >/dev/null || { echo "$(hostname): redis-server MISSING (apt install redis-server)"; exit 1; }
    [ -x ./oramExecutor ] || { echo "$(hostname): oramExecutor MISSING in $D (run oasis_nodes.sh push)"; exit 1; }
    echo "$(hostname): ok ($(nproc) vCPUs, $(redis-server --version | awk '{print $3}'))" ;;
  start)
    L=$1 Z=$2 R=$3 LOAD=$4 RP=$5 EP=$6
    mkdir -p logs; rm -f logs/executor_*.log logs/redis_*.log   # logs of this (E, R) only
    mapfile -t PARTS
    for i in "${PARTS[@]}"; do
      [ -f "$LOAD/part_$i.txt" ] || { echo "$(hostname): missing $LOAD/part_$i.txt"; exit 2; }
      redis-server --port $((RP + i)) --bind 127.0.0.1 --save "" --appendonly no --daemonize yes \
                   --logfile "$D/logs/redis_$i.log" >/dev/null
    done
    for i in "${PARTS[@]}"; do
      for _ in $(seq 50); do redis-cli -p $((RP + i)) ping >/dev/null 2>&1 && break; sleep 0.1; done
    done
    for i in "${PARTS[@]}"; do
      nohup ./oramExecutor -p $((EP + i)) -l "$L" -z "$Z" -br "$R" -tl "$LOAD/part_$i.txt" \
            -rh 127.0.0.1 -rp $((RP + i)) > "logs/executor_$i.log" 2>&1 < /dev/null &
    done
    echo "$(hostname): started ${#PARTS[@]} partitions (${PARTS[*]:0:4}...)" ;;
  loaded)
    EP=$1; mapfile -t PARTS; st=ok
    for i in "${PARTS[@]}"; do
      if grep -q "Oram Batch Size set as" "logs/executor_$i.log" 2>/dev/null; then continue; fi
      if ! pgrep -f "oramExecutor -p $((EP + i)) " >/dev/null; then echo "dead $i"; tail -5 "logs/executor_$i.log" 2>/dev/null; exit 3; fi
      st=wait
    done
    echo "$st" ;;
  stop)
    RP=${1:-7400}
    pkill -x oramExecutor 2>/dev/null || true
    for p in $(seq "$RP" $((RP + 127))); do redis-cli -p "$p" shutdown nosave >/dev/null 2>&1 || true; done
    echo "$(hostname): stopped" ;;
  *) echo "unknown command $CMD"; exit 2 ;;
esac
