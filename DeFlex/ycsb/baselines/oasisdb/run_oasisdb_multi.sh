#!/usr/bin/env bash
# YCSB on OasisDB over REAL machines (10/31/26), replaying the SAME traces as
# ycsb_deflex.  Multi-machine counterpart of run_oasisdb_sweep.sh: identical
# executor / batcher / client flags and run tags; only placement differs.
#
#   ycsb/baselines/oasisdb/run_oasisdb_multi.sh <results dir> <nodes.txt>
#
# Placement (same as DeFlex: trusted proxy + its ORAM storage co-located on a node):
#   QP machine (this one): Batcher + replay client (closed loop, K in flight)
#   node (i mod N)       : Redis + PathORAM Executor of partition i   (N = lines of nodes.txt)
# So E = 8..64 on 8 nodes gives 1..8 partitions per node, like DeFlex's shards.
#
# Once per cluster: ycsb/baselines/oasisdb/oasis_nodes.sh push nodes.txt && ... check nodes.txt
# Security group: TCP EP..EP+127 (default 9100-9227) from the QP to every node, plus SSH.
# env: everything run_oasisdb_sweep.sh takes (TRACE_DIR, THETAS, PARTS, INFLIGHT, RS, Q,
#      TIMEOUT_MS, X, ZBUCKET, KPR, TREE_DELTA, WARMUP, DURATION, OBLI), plus
#      SSH_USER=ubuntu  REMOTE_DIR=oasis  SSH_OPTS=...
# Output: <results>/<tag>_{summary,summary_full,nodes}.csv (nodes = QP + every server node),
#         batcher logs, executor logs copied back to <results>/exec_logs, all_summary.csv
set -euo pipefail
R_DIR=${1:?results dir}; LIST=${2:?nodes.txt (server node IPs)}
HERE=$(cd "$(dirname "$0")" && pwd); YS=$(cd "$HERE/../../scripts" && pwd)
OBLI=${OBLI:-$HOME/ObliSQL}; BIN=$OBLI/ycsb-bin
TRACE_DIR=${TRACE_DIR:?set TRACE_DIR to the traces ycsb_deflex used (e.g. results_1node/traces)}
RECORDS=${RECORDS:-1000000}; READ_PROP=${READ_PROP:-0.5}; VALUE=${VALUE:-160}
THETAS=${THETAS:-"0 0.99"}; PARTS=${PARTS:-"16 64"}; INFLIGHT=${INFLIGHT:-"4096 8192"}
RS=${RS:-auto}; Q=${Q:-4096}; TIMEOUT_MS=${TIMEOUT_MS:-100}; X=${X:-2}; ZBUCKET=${ZBUCKET:-4}
WARMUP=${WARMUP:-10}; DURATION=${DURATION:-30}; KPR=${KPR:-1}; TREE_DELTA=${TREE_DELTA:-0}
SSH_USER=${SSH_USER:-ubuntu}; REMOTE_DIR=${REMOTE_DIR:-oasis}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=10 -o BatchMode=yes"}
for b in batchManager ycsbReplay; do [ -x "$BIN/$b" ] || { echo "missing $BIN/$b: run setup.sh"; exit 2; }; done
mapfile -t NODE < <(grep -vE '^\s*(#|$)' "$LIST"); N=${#NODE[@]}
[ "$N" -ge 1 ] || { echo "no nodes in $LIST"; exit 2; }
mkdir -p "$R_DIR/exec_logs"; R_DIR=$(cd "$R_DIR" && pwd)
export NODES_FILE=$(cd "$(dirname "$LIST")" && pwd)/$(basename "$LIST")   # window_hook.sh: counters of every node
RP=7400; EP=9100; BP=9500
rsh() { ssh $SSH_OPTS "$SSH_USER@$1" "${@:2}"; }

# pre-flight: SSH (BatchMode) + binaries on every node; counters must come back real
for h in "${NODE[@]}"; do rsh "$h" "$REMOTE_DIR/oasis_node.sh check" || { echo "node $h not ready: oasis_nodes.sh push $LIST"; exit 2; }; done
"$YS/node_counters.sh" "$NODES_FILE" | awk '$2=="?" || $3==0 {bad=1; print "  counters FAILED for " $1} END {exit bad}' \
  || { echo "node_counters.sh cannot read every node (ssh -A / BatchMode?); cluster CPU/NIC columns would be wrong"; exit 2; }

parts_of() { local n=$1 E=$2 i; for i in $(seq 0 $((E - 1))); do [ $((i % N)) -eq "$n" ] && echo "$i"; done; return 0; }
stop_all() {
  pkill -x batchManager 2>/dev/null || true
  for h in "${NODE[@]}"; do rsh "$h" "$REMOTE_DIR/oasis_node.sh stop $RP" >/dev/null 2>&1 & done; wait
}
trap stop_all EXIT
stop_all

log2ceil() { local n=$1 l=0; while [ $((1 << l)) -lt "$n" ]; do l=$((l + 1)); done; echo $l; }

for E in $PARTS; do
  LOAD="$R_DIR/load_r${RECORDS}_E${E}"; RLOAD="$REMOTE_DIR/load_r${RECORDS}_E${E}"
  [ -f "$LOAD/part_$((E - 1)).txt" ] || "$BIN/ycsbReplay" gen-load -records "$RECORDS" -parts "$E" -value "$VALUE" -out "$LOAD"
  echo "=== E=$E: copying load files to $N node(s) $(date +%T)"
  for n in $(seq 0 $((N - 1))); do
    (
      h=${NODE[$n]}; rsh "$h" "mkdir -p $RLOAD"
      for i in $(parts_of "$n" "$E"); do
        sz=$(stat -c %s "$LOAD/part_$i.txt")
        [ "$(rsh "$h" "stat -c %s $RLOAD/part_$i.txt 2>/dev/null || echo 0")" = "$sz" ] && continue
        scp -q $SSH_OPTS "$LOAD/part_$i.txt" "$SSH_USER@$h:$RLOAD/"
      done
    ) &
  done
  wait
  PER=$(( (RECORDS + E - 1) / E ))
  L=$(( $(log2ceil "$PER") - 1 + TREE_DELTA )); [ $L -lt 4 ] && L=4
  if [ "$RS" = auto ]; then RLIST=$(( Q / E )); else RLIST=$RS; fi
  HOSTS=""; PORTS=""
  for i in $(seq 0 $((E - 1))); do HOSTS+="${HOSTS:+,}${NODE[$((i % N))]}"; PORTS+="${PORTS:+,}$((EP + i))"; done
  for R in $RLIST; do
    echo "=== E=$E R=$R (tree levels $L, ~$PER records per executor, $N node(s)): loading $(date +%T)"
    stop_all
    for n in $(seq 0 $((N - 1))); do
      parts_of "$n" "$E" | rsh "${NODE[$n]}" "$REMOTE_DIR/oasis_node.sh start $L $ZBUCKET $R \$HOME/$RLOAD $RP $EP" &
    done
    wait
    t0=$(date +%s)
    for n in $(seq 0 $((N - 1))); do
      while :; do
        st=$(parts_of "$n" "$E" | rsh "${NODE[$n]}" "$REMOTE_DIR/oasis_node.sh loaded $EP") || { echo "node ${NODE[$n]}: executor died:"; echo "$st"; exit 3; }
        [ "$st" = ok ] && break; sleep 3
      done
    done
    echo "    executors loaded in $(( $(date +%s) - t0 )) s"
    for i in $(seq 0 $((E - 1))); do     # reachability QP -> every Executor (security group)
      h=${NODE[$((i % N))]}
      (exec 3<>"/dev/tcp/$h/$((EP + i))") 2>/dev/null || { echo "cannot reach executor $i at $h:$((EP + i)) from the QP (security group?)"; exit 3; }
    done
    CFG="$R_DIR/table_config_E$E.json"
    printf '{"tables": [], "total_partitions": %d, "default_partitioning": "hash"}\n' "$E" > "$CFG"
    for th in $THETAS; do for K in $INFLIGHT; do
      TR="$TRACE_DIR/r${RECORDS}_rp${READ_PROP}_t${th}.trc"
      [ -f "$TR" ] || { echo "missing trace $TR"; exit 2; }
      tag="oasis_t${th}_E${E}_K${K}_R${R}_Z${TIMEOUT_MS}"
      [ "$KPR" != 1 ] && tag="${tag}_kpr${KPR}"
      [ "$TREE_DELTA" != 0 ] && tag="${tag}_L${L}"
      [ -f "$R_DIR/${tag}_summary.csv" ] && { echo "skip $tag (done)"; continue; }
      echo "=== $tag  $(date +%T)"
      "$BIN/batchManager" -p $BP -R "$R" -Z "$TIMEOUT_MS" -num "$E" -T Oram -X "$X" -hosts "$HOSTS" -ports "$PORTS" \
          -c "$CFG" > "$R_DIR/${tag}_batcher.log" 2>&1 &
      BPID=$!
      sleep 2
      "$BIN/ycsbReplay" run -trace "$TR" -batcher 127.0.0.1:$BP -inflight "$K" -kpr "$KPR" -warmup "$WARMUP" -duration "$DURATION" \
          -out "$R_DIR/$tag" -hook "$YS/window_hook.sh" \
          -label "shards=$E,R=$R,timeout_ms=$TIMEOUT_MS,epoch_slots=$((R * E)),tree_levels=$L,nodes=$N" 2>&1 | tee "$R_DIR/$tag.log" \
        || echo "  run reported errors (see $R_DIR/$tag.log)"
      kill -TERM $BPID 2>/dev/null || true     # the Batcher prints its key / fake counters on SIGTERM
      for _ in $(seq 50); do kill -0 $BPID 2>/dev/null || break; sleep 0.2; done
      kill -9 $BPID 2>/dev/null || true; wait $BPID 2>/dev/null || true
      grep -E "Total (Fake )?Key" "$R_DIR/${tag}_batcher.log" | sed 's/^/  batcher: /' || true
      [ -f "$R_DIR/${tag}_summary.csv" ] && python3 "$YS/nodes_summary.py" "$R_DIR/$tag" | head -1 | sed 's/^/  /'
    done; done
    for n in $(seq 0 $((N - 1))); do   # keep the executor logs of this (E, R)
      mkdir -p "$R_DIR/exec_logs/E${E}_R${R}/${NODE[$n]}"
      scp -q $SSH_OPTS "$SSH_USER@${NODE[$n]}:$REMOTE_DIR/logs/executor_*.log" "$R_DIR/exec_logs/E${E}_R${R}/${NODE[$n]}/" 2>/dev/null || true
    done
  done
done
stop_all
python3 "$YS/merge_summaries.py" "$R_DIR" "oasis_*_summary_full.csv"
