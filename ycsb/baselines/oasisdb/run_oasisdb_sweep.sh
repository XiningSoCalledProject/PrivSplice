#!/usr/bin/env bash
# YCSB on OasisDB (PathORAM executors), single machine, replaying the SAME
# traces as ycsb_deflex.
#
#   ycsb/baselines/oasisdb/run_oasisdb_sweep.sh <results dir>
#
# Per partition count E: one Redis + one PathORAM Executor per partition, one
# Batcher (keys hashed to Executors, every Executor gets exactly R requests per
# round, fakes on timeout), and the replay client (closed loop, K in flight).
# env:
#   TRACE_DIR=results_1node/traces (required: DeFlex's traces)  RECORDS=1000000 READ_PROP=0.5
#   THETAS="0 0.99"  PARTS="16 64"  INFLIGHT="4096 8192"
#   RS="auto"        R per Executor per round; auto = Q/E (same public batch as DeFlex's Q)
#   Q=4096  TIMEOUT_MS=100  X=2 (Batcher workers per Executor)  ZBUCKET=4
#   KPR=1            keys (requests) per AddKeys RPC from the client (tag gets _kpr<n> when != 1)
#   TREE_DELTA=0     added to the tree height L (-1 = half the buckets, 2x slots per record; tag _L<L>)
#   WARMUP=10 DURATION=30  OBLI=~/ObliSQL
# Output: <results>/<tag>_{summary,summary_full,nodes}.csv, executor/batcher logs, all_summary.csv
set -euo pipefail
R_DIR=${1:?results dir}
HERE=$(cd "$(dirname "$0")" && pwd); YS=$(cd "$HERE/../../scripts" && pwd)
OBLI=${OBLI:-$HOME/ObliSQL}; BIN=$OBLI/ycsb-bin
TRACE_DIR=${TRACE_DIR:?set TRACE_DIR to the traces ycsb_deflex used (e.g. results_1node/traces)}
RECORDS=${RECORDS:-1000000}; READ_PROP=${READ_PROP:-0.5}; VALUE=${VALUE:-160}
THETAS=${THETAS:-"0 0.99"}; PARTS=${PARTS:-"16 64"}; INFLIGHT=${INFLIGHT:-"4096 8192"}
RS=${RS:-auto}; Q=${Q:-4096}; TIMEOUT_MS=${TIMEOUT_MS:-100}; X=${X:-2}; ZBUCKET=${ZBUCKET:-4}
WARMUP=${WARMUP:-10}; DURATION=${DURATION:-30}; KPR=${KPR:-1}; TREE_DELTA=${TREE_DELTA:-0}
for b in batchManager oramExecutor ycsbReplay; do [ -x "$BIN/$b" ] || { echo "missing $BIN/$b: run setup.sh"; exit 2; }; done
mkdir -p "$R_DIR"; R_DIR=$(cd "$R_DIR" && pwd)
RP=7400; EP=9100; BP=9500

cleanup() {
  pkill -x batchManager 2>/dev/null || true
  pkill -x oramExecutor 2>/dev/null || true
  for p in $(seq $RP $((RP + 127))); do redis-cli -p $p shutdown nosave >/dev/null 2>&1 || true; done
}
trap cleanup EXIT
cleanup

log2ceil() { local n=$1 l=0; while [ $((1 << l)) -lt "$n" ]; do l=$((l + 1)); done; echo $l; }

for E in $PARTS; do
  LOAD="$R_DIR/load_r${RECORDS}_E${E}"
  [ -f "$LOAD/part_$((E - 1)).txt" ] || "$BIN/ycsbReplay" gen-load -records "$RECORDS" -parts "$E" -value "$VALUE" -out "$LOAD"
  PER=$(( (RECORDS + E - 1) / E ))
  L=$(( $(log2ceil "$PER") - 1 + TREE_DELTA )); [ $L -lt 4 ] && L=4   # delta 0: 2^(L+1) buckets >= records per partition (Z=4 -> 4x slots)
  if [ "$RS" = auto ]; then RLIST=$(( Q / E )); else RLIST=$RS; fi
  for R in $RLIST; do
    echo "=== E=$E R=$R (tree levels $L, ~$PER records per executor): loading $(date +%T)"
    cleanup
    HOSTS=""; PORTS=""
    for i in $(seq 0 $((E - 1))); do
      redis-server --port $((RP + i)) --save "" --appendonly no --daemonize yes --logfile "$R_DIR/redis_$i.log" >/dev/null
      HOSTS+="${HOSTS:+,}127.0.0.1"; PORTS+="${PORTS:+,}$((EP + i))"
    done
    sleep 1
    for i in $(seq 0 $((E - 1))); do
      "$BIN/oramExecutor" -p $((EP + i)) -l $L -z $ZBUCKET -br "$R" -tl "$LOAD/part_$i.txt" \
          -rh 127.0.0.1 -rp $((RP + i)) > "$R_DIR/executor_E${E}_R${R}_$i.log" 2>&1 &
    done
    t0=$(date +%s)
    for i in $(seq 0 $((E - 1))); do     # an Executor prints its batch size after the DB is loaded
      until grep -q "Oram Batch Size set as" "$R_DIR/executor_E${E}_R${R}_$i.log" 2>/dev/null; do
        sleep 2
        if ! pgrep -f "oramExecutor -p $((EP + i)) " >/dev/null; then echo "executor $i died:"; tail -5 "$R_DIR/executor_E${E}_R${R}_$i.log"; exit 3; fi
      done
    done
    echo "    executors loaded in $(( $(date +%s) - t0 )) s"
    CFG="$R_DIR/table_config_E$E.json"
    printf '{"tables": [], "total_partitions": %d, "default_partitioning": "hash"}\n' "$E" > "$CFG"
    for th in $THETAS; do for K in $INFLIGHT; do
      TR="$TRACE_DIR/r${RECORDS}_rp${READ_PROP}_t${th}.trc"
      [ -f "$TR" ] || { echo "missing trace $TR"; exit 2; }
      tag="oasis_t${th}_E${E}_K${K}_R${R}_Z${TIMEOUT_MS}"
      [ "$KPR" != 1 ] && tag="${tag}_kpr${KPR}"
      [ "$TREE_DELTA" != 0 ] && tag="${tag}_L${L}"
      [ -n "${VCPUS:-}" ] && tag="${tag}_vcpu${VCPUS}"
      [ -f "$R_DIR/${tag}_summary.csv" ] && { echo "skip $tag (done)"; continue; }
      echo "=== $tag  $(date +%T)"
      "$BIN/batchManager" -p $BP -R "$R" -Z "$TIMEOUT_MS" -num "$E" -T Oram -X "$X" -hosts "$HOSTS" -ports "$PORTS" \
          -c "$CFG" > "$R_DIR/${tag}_batcher.log" 2>&1 &
      BPID=$!
      sleep 2
      "$BIN/ycsbReplay" run -trace "$TR" -batcher 127.0.0.1:$BP -inflight "$K" -kpr "$KPR" -warmup "$WARMUP" -duration "$DURATION" \
          -out "$R_DIR/$tag" -hook "$YS/window_hook.sh" \
          -label "shards=$E,R=$R,timeout_ms=$TIMEOUT_MS,epoch_slots=$((R * E)),tree_levels=$L,vcpus=${VCPUS:-$(nproc)}" 2>&1 | tee "$R_DIR/$tag.log" \
        || echo "  run reported errors (see $R_DIR/$tag.log)"
      kill -TERM $BPID 2>/dev/null || true     # the Batcher prints its key / fake counters on SIGTERM
      for _ in $(seq 50); do kill -0 $BPID 2>/dev/null || break; sleep 0.2; done
      kill -9 $BPID 2>/dev/null || true; wait $BPID 2>/dev/null || true
      grep -E "Total (Fake )?Key" "$R_DIR/${tag}_batcher.log" | sed 's/^/  batcher: /' || true
      [ -f "$R_DIR/${tag}_summary.csv" ] && python3 "$YS/nodes_summary.py" "$R_DIR/$tag" | head -1 | sed 's/^/  /'
    done; done
  done
done
cleanup
python3 "$YS/merge_summaries.py" "$R_DIR" "oasis_*_summary_full.csv"
