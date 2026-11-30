#!/usr/bin/env bash
# ε_Root sensitivity study (single machine).  For every ε_Root:
#   (1) closed loop  -> max throughput, latency at saturation, CPU / bytes per request
#   (2) open loop at fixed offered rate(s) -> latency at the same load for every ε
# Every run also records the ε-specific internals (eviction writes real/dummy,
# eviction time share, QP stash, shard occupancy, measured vs. theoretical stay
# probability) -- see the eps_* / evict_* / occ_* columns of the summary.
#
#   ycsb/scripts/run_eps_sweep.sh <build dir> <results dir>
#
# env (space-separated lists; defaults in brackets):
#   EPS="0 0.5 1 1.5 2"   THETAS="0 0.99"   SHARDS="8 64"   REPS=3 (seeds 42,43,44)
#   INFLIGHT=8192  EPOCH_SLOTS=4096         closed-loop clients / public epoch size Q
#   OPEN_RATES="50000"  OPEN_REPS=1         open-loop offered load (req/s); OPEN_RATES= skips it
#   LOCAL_SP=8      QP<->SP over TCP to N local deflex_sp_server processes (0 = in-process)
#   NODES=<nodes.txt>  (11/10/26) multi-instance: shards on the SP machines of nodes.txt instead of
#                   local SP processes (start them first: sp_nodes.sh start nodes.txt); tags get _9node
#   WARMUP=10 DURATION=30 RECORDS=1000000 READ_PROP=0.5  TRACE_DIR, YCSB_JAR as run_deflex_sweep.sh
# Re-running skips finished runs.  Output: <results>/all_summary.csv, eps_table.csv, figures via
#   python3 ycsb/plots/plot_eps.py <results>/all_summary.csv <out dir>
set -euo pipefail
B=${1:?build dir}; R=${2:?results dir}
HERE=$(cd "$(dirname "$0")" && pwd)
EPS=${EPS:-"0 0.5 1 1.5 2"}; THETAS=${THETAS:-"0 0.99"}; SHARDS=${SHARDS:-"8 64"}; REPS=${REPS:-3}
INFLIGHT=${INFLIGHT:-8192}; EPOCH_SLOTS=${EPOCH_SLOTS:-4096}
OPEN_RATES=${OPEN_RATES-50000}; OPEN_REPS=${OPEN_REPS:-1}; LOCAL_SP=${LOCAL_SP:-8}
WARMUP=${WARMUP:-10}; DURATION=${DURATION:-30}; RECORDS=${RECORDS:-1000000}; READ_PROP=${READ_PROP:-0.5}
mkdir -p "$R"; R=$(cd "$R" && pwd)
export TRACE_DIR=${TRACE_DIR:-$R/traces}
SEEDS=""; for i in $(seq 0 $((REPS - 1))); do SEEDS+="$((42 + i)) "; done
OSEEDS=""; for i in $(seq 0 $((OPEN_REPS - 1))); do OSEEDS+="$((42 + i)) "; done

SPN=""; SFX=""; NODES=${NODES:-}
if [ -n "$NODES" ]; then
  NODES=$(cd "$(dirname "$NODES")" && pwd)/$(basename "$NODES"); export NODES_FILE=$NODES
  SPN="--sp-nodes $("$HERE/nodes_arg.sh" "$NODES")"; SFX="_$(( $(grep -cvE '^\s*(#|$)' "$NODES") + 1 ))node"
elif [ "$LOCAL_SP" -gt 0 ]; then
  SPN="--sp-nodes $("$HERE/local_sp.sh" start "$LOCAL_SP" "$B")"; SFX="_tcp$LOCAL_SP"
  trap '"$HERE/local_sp.sh" stop' EXIT
fi

SWEEP_SPN=$SPN; [ -n "$NODES" ] && SWEEP_SPN=""   # with nodes.txt run_deflex_sweep.sh adds --sp-nodes itself
echo "##### closed loop: max throughput  ($(date +%T))"
for e in $EPS; do
  THETAS="$THETAS" SHARDS="$SHARDS" INFLIGHT="$INFLIGHT" EPOCH_SLOTS="$EPOCH_SLOTS" SEEDS="$SEEDS" \
  RECORDS="$RECORDS" READ_PROP="$READ_PROP" WARMUP="$WARMUP" DURATION="$DURATION" \
  TAG_SUFFIX="eps${e}${SFX}" EXTRA="--eps $e $SWEEP_SPN ${EXTRA:-}" \
    "$HERE/run_deflex_sweep.sh" "$B" "$R" $NODES
done

if [ -n "$OPEN_RATES" ]; then
  echo "##### open loop: latency at fixed load  ($(date +%T))"
  for rate in $OPEN_RATES; do for seed in $OSEEDS; do for th in $THETAS; do for E in $SHARDS; do for e in $EPS; do
    tag="open${rate}_t${th}_E${E}_Q${EPOCH_SLOTS}_s${seed}_eps${e}${SFX}"
    [ -f "$R/${tag}_summary.csv" ] && { echo "skip $tag (done)"; continue; }
    TR="$TRACE_DIR/r${RECORDS}_rp${READ_PROP}_t${th}.trc"
    if [ -f "$TR" ]; then DIST="--trace $TR"; elif [ "$th" = "0" ]; then DIST="--dist uniform"; else DIST="--dist zipfian --theta $th"; fi
    echo "=== $tag  $(date +%T)"
    "$B/ycsb_deflex" --records "$RECORDS" --read-prop "$READ_PROP" $DIST --seed "$seed" --shards "$E" \
        --mode open --rate "$rate" --epoch-slots "$EPOCH_SLOTS" --warmup-s "$WARMUP" --duration-s "$DURATION" \
        --eps "$e" --out "$R/$tag" --window-hook "$HERE/window_hook.sh" $SPN ${EXTRA:-} > "$R/$tag.log" 2>&1 \
      || { echo "  FAILED (see $R/$tag.log)"; tail -3 "$R/$tag.log"; continue; }
    grep -E "^\[ycsb\] (window|eps_root)" "$R/$tag.log" | sed 's/^/  /'
    python3 "$HERE/nodes_summary.py" "$R/$tag" | sed 's/^/  /'
  done; done; done; done; done
fi

python3 "$HERE/merge_summaries.py" "$R"
python3 "$HERE/eps_table.py" "$R/all_summary.csv" "$R/eps_table.csv"
echo "done $(date +%T).  Plot: python3 $(dirname "$HERE")/plots/plot_eps.py $R/all_summary.csv $R/fig"
