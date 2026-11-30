#!/usr/bin/env bash
# YCSB on Snoopy over REAL machines (10/31/26), replaying the SAME traces as
# ycsb_deflex.  Multi-machine counterpart of run_snoopy_sweep.sh: same configs,
# same client, same run tags; only placement differs.  Runs on the QP HOST
# (not inside docker); it starts the containers itself.
#
#   ycsb/baselines/snoopy/run_snoopy_multi.sh <results dir> <nodes.txt>
#
# Placement (same as DeFlex / OasisDB):
#   QP (this machine)  : L load balancers (container snoopy_lb) + ycsb_client (container, closed loop)
#   node (j mod N)     : subORAM j (all of a node's subORAMs in container snoopy_sub)
# Once per cluster: snoopy_nodes.sh setup nodes.txt; snoopy_nodes.sh push nodes.txt; snoopy_nodes.sh check nodes.txt
# Security group: TCP SP..SP+127 (default 12500-12627) from the QP to every node.
# The results dir and TRACE_DIR must be inside the DeFlex directory (mounted at /deflex).
# env: TRACE_DIR (required) RECORDS=1000000 READ_PROP=0.5 THETAS="0 0.99" SUBORAMS="16 64" LBS="1 2 4"
#      INFLIGHT="4096 8192" EPOCH_MS=50 CLIENT_THREADS=32 SUBORAM_THREADS=auto LB_THREADS=4
#      WARMUP=10 DURATION=30 SSH_USER=ubuntu REMOTE_DIR=snoopy SSH_OPTS=...
set -euo pipefail
R_DIR=${1:?results dir}; LIST=${2:?nodes.txt}
HERE=$(cd "$(dirname "$0")" && pwd); YS=$(cd "$HERE/../../scripts" && pwd); DEFLEX=$(cd "$HERE/../../.." && pwd)
TRACE_DIR=${TRACE_DIR:?set TRACE_DIR to the traces ycsb_deflex used (e.g. results_1node/traces)}
RECORDS=${RECORDS:-1000000}; READ_PROP=${READ_PROP:-0.5}
THETAS=${THETAS:-"0 0.99"}; SUBORAMS=${SUBORAMS:-"16 64"}; LBS=${LBS:-"1 2 4"}; INFLIGHT=${INFLIGHT:-"4096 8192"}
EPOCH_MS=${EPOCH_MS:-50}; CLIENT_THREADS=${CLIENT_THREADS:-32}; SUBORAM_THREADS=${SUBORAM_THREADS:-auto}; LB_THREADS=${LB_THREADS:-4}
WARMUP=${WARMUP:-10}; DURATION=${DURATION:-30}
SSH_USER=${SSH_USER:-ubuntu}; REMOTE_DIR=${REMOTE_DIR:-snoopy}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=10 -o BatchMode=yes"}
mapfile -t NODE < <(grep -vE '^\s*(#|$)' "$LIST"); N=${#NODE[@]}
[ "$N" -ge 1 ] || { echo "no nodes in $LIST"; exit 2; }
mkdir -p "$R_DIR"; R_DIR=$(cd "$R_DIR" && pwd); TRACE_DIR=$(cd "$TRACE_DIR" && pwd)
case "$R_DIR/" in "$DEFLEX"/*) ;; *) echo "results dir must be inside $DEFLEX"; exit 2;; esac
case "$TRACE_DIR/" in "$DEFLEX"/*) ;; *) echo "TRACE_DIR must be inside $DEFLEX"; exit 2;; esac
in_c() { echo "/deflex/${1#"$DEFLEX"/}"; }          # host path -> path inside the containers
export NODES_FILE=$(cd "$(dirname "$LIST")" && pwd)/$(basename "$LIST")
NB=$((RECORDS + 1)); SP=12500; LP=12400
rsh() { ssh $SSH_OPTS "$SSH_USER@$1" "${@:2}"; }
DRUN=(docker run --network host --ipc host -u "$(id -u):$(id -g)" -e HOME=/tmp -e OE_SIMULATION=1 -v "$DEFLEX":/deflex -w /deflex)

# pre-flight
docker image inspect snoopy-ycsb >/dev/null || { echo "no snoopy-ycsb image on the QP (docker_build.sh)"; exit 2; }
NPROC=()
for h in "${NODE[@]}"; do
  rsh "$h" "$REMOTE_DIR/snoopy_node.sh check" </dev/null || { echo "node $h not ready: snoopy_nodes.sh setup/push $LIST"; exit 2; }
  NPROC+=("$(rsh "$h" nproc </dev/null)")
done
"$YS/node_counters.sh" "$NODES_FILE" | awk '$2=="?" || $3==0 {bad=1; print "  counters FAILED for " $1} END {exit bad}' \
  || { echo "node_counters.sh cannot read every node; cluster CPU/NIC columns would be wrong"; exit 2; }

cleanup() {
  docker rm -f snoopy_lb snoopy_client >/dev/null 2>&1 || true
  for h in "${NODE[@]}"; do rsh "$h" "$REMOTE_DIR/snoopy_node.sh stop" </dev/null >/dev/null 2>&1 & done; wait
}
trap cleanup EXIT
reach() { (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null; }
START_WAIT_S=${START_WAIT_S:-600}      # how long a subORAM / load balancer may take to start listening
wait_port() {  # wait_port <host> <port> <name>
  for _ in $(seq $((START_WAIT_S * 2))); do reach "$1" "$2" && return 0; sleep 0.5; done
  echo "$3 did not start listening on $1:$2"; return 1
}

for th in $THETAS; do for S in $SUBORAMS; do for L in $LBS; do for K in $INFLIGHT; do
  TR="$TRACE_DIR/r${RECORDS}_rp${READ_PROP}_t${th}.trc"
  [ -f "$TR" ] || { echo "missing trace $TR"; exit 2; }
  PER=$(( (S + N - 1) / N ))                                    # subORAMs on the busiest node
  if [ "$SUBORAM_THREADS" = auto ]; then
    MINP=${NPROC[0]}; for p in "${NPROC[@]}"; do [ "$p" -lt "$MINP" ] && MINP=$p; done
    ST=$(( (MINP - 2) / PER )); [ $ST -lt 1 ] && ST=1; [ $ST -gt 3 ] && ST=3
  else ST=$SUBORAM_THREADS; fi
  tag="snoopy_t${th}_S${S}_L${L}_K${K}_ep${EPOCH_MS}"
  [ -f "$R_DIR/${tag}_summary.csv" ] && { echo "skip $tag (done)"; continue; }
  echo "=== $tag ($N node(s), $PER subORAMs per node, subORAM threads $ST)  $(date +%T)"
  cleanup
  CFG="$R_DIR/cfg_$tag"; rm -rf "$CFG"; mkdir -p "$CFG"
  rm -f "$R_DIR/${tag}"_nodes_*
  python3 - "$CFG" "$S" "$L" "$NB" "$ST" "$LB_THREADS" "$EPOCH_MS" "$SP" "$LP" "$CLIENT_THREADS" "$K" \
            "$(in_c "$TR")" "$WARMUP" "$DURATION" "$(in_c "$R_DIR/$tag")" "/deflex/ycsb/baselines/snoopy/hook_handshake.sh" \
            "$(IFS=,; echo "${NODE[*]}")" <<'PY'
import json, sys
(cfg, S, L, NB, ST, LT, EP, SP, LP, CT, K, TR, WU, DU, OUT, HOOK, NODES) = sys.argv[1:]
S, L, NB, ST, LT, EP, SP, LP, CT, K = map(int, (S, L, NB, ST, LT, EP, SP, LP, CT, K))
nodes = NODES.split(","); N = len(nodes)
for j in range(S):    # identical to run_snoopy_sweep.sh
    json.dump({"listening_port": str(SP + j), "num_blocks": NB, "mode": "server", "sort_type": "bitonic_sort",
               "num_balancers": L, "num_suborams": S, "protocol_type": "our_protocol", "run_name": "ycsb",
               "suboram_id": j, "threads": ST, "oblix_baseline": {"160": {"1000000": 0.0006062004566192627}}},
              open(f"{cfg}/suboram_{j}.json", "w"), indent=1)
for i in range(L):    # only change: subORAM j is on node j mod N
    json.dump({"listening_port": str(LP + i), "num_blocks": NB, "epoch_ms": EP, "balancer_id": i, "mode": "server",
               "threads": LT, "run_name": "ycsb", "suboram_addrs": [[f"{nodes[j % N]}:{SP + j}"] for j in range(S)]},
              open(f"{cfg}/lb_{i}.json", "w"), indent=1)
batch = max(1, K // CT)
json.dump({"lb_addrs": [f"127.0.0.1:{LP + i}" for i in range(L)], "threads": CT, "batch_size": batch, "trace": TR,
           "warmup_s": float(WU), "duration_s": float(DU), "out": OUT, "hook": HOOK,
           "labels": {"shards": S, "lbs": L, "epoch_ms": EP, "suboram_threads": ST, "lb_threads": LT,
                      "client_threads": CT, "batch_per_call": batch, "nodes": N}},
          open(f"{cfg}/client.json", "w"), indent=1)
PY
  # subORAMs: configs to their nodes, one container per node
  for n in $(seq 0 $((N - 1))); do
    h=${NODE[$n]}; files=()
    for j in $(seq 0 $((S - 1))); do [ $((j % N)) -eq "$n" ] && files+=("$CFG/suboram_$j.json"); done
    rsh "$h" "rm -rf $REMOTE_DIR/cfg && mkdir -p $REMOTE_DIR/cfg" </dev/null
    [ ${#files[@]} -gt 0 ] && scp -q $SSH_OPTS "${files[@]}" "$SSH_USER@$h:$REMOTE_DIR/cfg/"
    rsh "$h" "$REMOTE_DIR/snoopy_node.sh start" </dev/null
  done
  ok=1
  for j in $(seq 0 $((S - 1))); do wait_port "${NODE[$((j % N))]}" $((SP + j)) "subORAM $j" || { ok=0; break; }; done
  if [ $ok = 0 ]; then
    h=${NODE[$((j % N))]}; echo "  log of subORAM $j on $h:"; rsh "$h" "tail -5 $REMOTE_DIR/cfg/suboram_$j.log" </dev/null || true
    rsh "$h" "free -g | head -2; ls $REMOTE_DIR/cfg/*.log | wc -l | sed 's/^/subORAM logs: /'" </dev/null | sed 's/^/  /' || true
    echo "  FAILED $tag: subORAMs not up after ${START_WAIT_S}s (memory? security group TCP $SP-$((SP + 127))?) -- next run"
    cleanup; continue
  fi
  sleep 1
  # load balancers on the QP
  "${DRUN[@]}" -d --name snoopy_lb snoopy-ycsb bash -c "
    B=/snoopy/build
    for i in \$(seq 0 $((L - 1))); do
      stdbuf -oL -eL \$B/load_balancer/host/load_balancer_host \$B/load_balancer/enc/load_balancer_enc.signed \
        $(in_c "$CFG")/lb_\$i.json > $(in_c "$CFG")/lb_\$i.log 2>&1 &
    done
    wait" >/dev/null
  for i in $(seq 0 $((L - 1))); do
    wait_port 127.0.0.1 $((LP + i)) "load balancer $i" || { tail -5 "$CFG/lb_$i.log"; echo "  FAILED $tag -- next run"; cleanup; continue 2; }
  done
  sleep 2
  # client; meanwhile answer its window-hook requests with snapshots of every machine
  "${DRUN[@]}" -d --name snoopy_client snoopy-ycsb /snoopy/build/client/ycsb_client "$(in_c "$CFG")/client.json" >/dev/null
  while :; do
    for w in start end; do
      if [ -f "$R_DIR/${tag}_nodes_$w.req" ] && [ ! -s "$R_DIR/${tag}_nodes_$w.txt" ]; then
        "$YS/node_counters.sh" "$NODES_FILE" "$R_DIR/${tag}_nodes_$w.tmp" && mv "$R_DIR/${tag}_nodes_$w.tmp" "$R_DIR/${tag}_nodes_$w.txt"
      fi
    done
    [ "$(docker inspect -f '{{.State.Running}}' snoopy_client 2>/dev/null)" = true ] || break
    sleep 0.05
  done
  docker logs snoopy_client > "$R_DIR/$tag.log" 2>&1 || true
  grep -E "window|WARNING|error" "$R_DIR/$tag.log" | sed 's/^/  /' || true
  [ "$(docker inspect -f '{{.State.ExitCode}}' snoopy_client)" = 0 ] || echo "  client reported errors (see $R_DIR/$tag.log)"
  docker rm -f snoopy_client >/dev/null 2>&1 || true
  [ -f "$R_DIR/${tag}_summary.csv" ] && python3 "$YS/nodes_summary.py" "$R_DIR/$tag" | head -1 | sed 's/^/  /'
  for n in $(seq 0 $((N - 1))); do     # keep the subORAM logs
    mkdir -p "$CFG/node_${NODE[$n]}"
    scp -q $SSH_OPTS "$SSH_USER@${NODE[$n]}:$REMOTE_DIR/cfg/*.log" "$CFG/node_${NODE[$n]}/" 2>/dev/null || true
  done
  cleanup
done; done; done; done
python3 "$YS/merge_summaries.py" "$R_DIR" "snoopy_*_summary_full.csv"
