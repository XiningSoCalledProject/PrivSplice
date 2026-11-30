#!/usr/bin/env bash
# Start / stop / check a server binary on remote machines (10/25/26).
#   ycsb/scripts/sp_nodes.sh start|stop|status|push  nodes.txt
# nodes.txt: one private IP per line (lines starting with # ignored).
# env: SERVER=deflex_sp_server (DeFlex SP nodes, PORT 7100) | obladi_storage_server (PORT 7200)
#      SSH_USER=ubuntu  PORT=...  REMOTE_DIR=~/deflex  BIN=build-ycsb/$SERVER
#      SSH_OPTS="-o StrictHostKeyChecking=no"   (use `ssh -A` agent forwarding, do not copy keys)
set -euo pipefail
CMD=${1:?start|stop|status|push}; LIST=${2:?nodes.txt}
SERVER=${SERVER:-deflex_sp_server}
if [ "$SERVER" = obladi_storage_server ]; then DEFPORT=7200; else DEFPORT=7100; fi
SSH_USER=${SSH_USER:-ubuntu}; PORT=${PORT:-$DEFPORT}; REMOTE_DIR=${REMOTE_DIR:-deflex}
BIN=${BIN:-build-ycsb/$SERVER}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=10"}
mapfile -t HOSTS < <(grep -vE '^\s*(#|$)' "$LIST")
for h in "${HOSTS[@]}"; do
  case "$CMD" in
    push)    # copy the server binary (same AMI => same libraries)
      ssh $SSH_OPTS "$SSH_USER@$h" "mkdir -p $REMOTE_DIR"
      # copy to a temp name, then rename: works even while the old binary is running ("Text file busy")
      scp $SSH_OPTS "$BIN" "$SSH_USER@$h:$REMOTE_DIR/$SERVER.new" >/dev/null
      ssh $SSH_OPTS "$SSH_USER@$h" "mv -f $REMOTE_DIR/$SERVER.new $REMOTE_DIR/$SERVER"
      echo "$h: pushed" ;;
    start)
      ssh $SSH_OPTS "$SSH_USER@$h" "pkill -x ${SERVER:0:15} || true; for i in \$(seq 100); do pgrep -x ${SERVER:0:15} >/dev/null || break; sleep 0.2; done; cd $REMOTE_DIR; nohup ./$SERVER --port $PORT > $SERVER.log 2>&1 < /dev/null & sleep 1; pgrep -x ${SERVER:0:15} >/dev/null && echo '$h: $SERVER started on port $PORT' || (echo '$h: FAILED'; tail -5 $SERVER.log)" ;;
    stop)
      ssh $SSH_OPTS "$SSH_USER@$h" "pkill -x ${SERVER:0:15} && echo '$h: stopped' || echo '$h: not running'" ;;
    status)
      ssh $SSH_OPTS "$SSH_USER@$h" "pgrep -x ${SERVER:0:15} >/dev/null && echo '$h: running' || echo '$h: NOT running'; tail -2 $REMOTE_DIR/$SERVER.log 2>/dev/null" ;;
    *) echo "unknown command $CMD"; exit 2 ;;
  esac
done
