#!/usr/bin/env bash
# QP side: prepare / check / stop the Snoopy server nodes (10/31/26).
#   ycsb/baselines/snoopy/snoopy_nodes.sh setup|push|check|stop  nodes.txt
# nodes.txt: the SAME file DeFlex / OasisDB use.
#   setup: install docker on every node and add the user to the docker group (once)
#   push : copy the snoopy-ycsb image (docker save | docker load, ~1-3 min per node) + snoopy_node.sh
#   check: docker + image present, vCPUs
#   stop : remove the subORAM container on every node
# env: SSH_USER=ubuntu  REMOTE_DIR=snoopy  SSH_OPTS=...
set -euo pipefail
CMD=${1:?setup|push|check|stop}; LIST=${2:?nodes.txt}
HERE=$(cd "$(dirname "$0")" && pwd)
SSH_USER=${SSH_USER:-ubuntu}; REMOTE_DIR=${REMOTE_DIR:-snoopy}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=10 -o BatchMode=yes"}
mapfile -t HOSTS < <(grep -vE '^\s*(#|$)' "$LIST")
rsh() { ssh $SSH_OPTS "$SSH_USER@$1" "${@:2}"; }
case "$CMD" in
  setup)
    for h in "${HOSTS[@]}"; do
      rsh "$h" 'command -v docker >/dev/null || (sudo apt-get update -q && sudo apt-get install -y -q docker.io); sudo usermod -aG docker $USER' </dev/null >/dev/null
      echo "$h: docker installed (group change applies to the next ssh login)"
    done ;;
  push)
    docker image inspect snoopy-ycsb >/dev/null || { echo "no snoopy-ycsb image on the QP (docker_build.sh)"; exit 2; }
    for h in "${HOSTS[@]}"; do
      rsh "$h" "mkdir -p $REMOTE_DIR/cfg" </dev/null
      scp -q $SSH_OPTS "$HERE/snoopy_node.sh" "$SSH_USER@$h:$REMOTE_DIR/"
      rsh "$h" "chmod +x $REMOTE_DIR/snoopy_node.sh" </dev/null
      echo "$h: loading image ..."
      docker save snoopy-ycsb | gzip -1 | rsh "$h" 'gunzip | docker load' | tail -1
    done ;;
  check) for h in "${HOSTS[@]}"; do rsh "$h" "$REMOTE_DIR/snoopy_node.sh check" </dev/null || echo "$h: CHECK FAILED"; done ;;
  stop)  for h in "${HOSTS[@]}"; do rsh "$h" "$REMOTE_DIR/snoopy_node.sh stop" </dev/null || echo "$h: stop failed"; done ;;
  *) echo "unknown command $CMD"; exit 2 ;;
esac
