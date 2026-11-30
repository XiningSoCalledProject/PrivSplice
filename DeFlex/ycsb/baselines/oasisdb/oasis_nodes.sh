#!/usr/bin/env bash
# QP side: prepare / check / stop the OasisDB server nodes (10/31/26).
#   ycsb/baselines/oasisdb/oasis_nodes.sh push|check|stop  nodes.txt
# nodes.txt: the SAME file DeFlex uses (one private IP per line, # = comment).
#   push : copy oramExecutor (from $OBLI/ycsb-bin) + oasis_node.sh to REMOTE_DIR on every node
#   check: redis-server installed, binary present, vCPUs
#   stop : kill every Executor / Redis on every node
# env: OBLI=~/ObliSQL  SSH_USER=ubuntu  REMOTE_DIR=oasis  SSH_OPTS=...  RP=7400
set -euo pipefail
CMD=${1:?push|check|stop}; LIST=${2:?nodes.txt}
HERE=$(cd "$(dirname "$0")" && pwd)
OBLI=${OBLI:-$HOME/ObliSQL}; BIN=$OBLI/ycsb-bin
SSH_USER=${SSH_USER:-ubuntu}; REMOTE_DIR=${REMOTE_DIR:-oasis}; RP=${RP:-7400}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=10 -o BatchMode=yes"}
mapfile -t HOSTS < <(grep -vE '^\s*(#|$)' "$LIST")
for h in "${HOSTS[@]}"; do
  case "$CMD" in
    push)
      [ -x "$BIN/oramExecutor" ] || { echo "missing $BIN/oramExecutor (build ObliSQL first)"; exit 2; }
      ssh $SSH_OPTS "$SSH_USER@$h" "mkdir -p $REMOTE_DIR"
      scp $SSH_OPTS "$BIN/oramExecutor" "$HERE/oasis_node.sh" "$SSH_USER@$h:$REMOTE_DIR/" >/dev/null
      ssh $SSH_OPTS "$SSH_USER@$h" "chmod +x $REMOTE_DIR/oasis_node.sh $REMOTE_DIR/oramExecutor"
      echo "$h: pushed" ;;
    check) ssh $SSH_OPTS "$SSH_USER@$h" "$REMOTE_DIR/oasis_node.sh check" || echo "$h: CHECK FAILED" ;;
    stop)  ssh $SSH_OPTS "$SSH_USER@$h" "$REMOTE_DIR/oasis_node.sh stop $RP" || echo "$h: stop failed" ;;
    *) echo "unknown command $CMD"; exit 2 ;;
  esac
done
