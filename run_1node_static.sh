#!/usr/bin/env bash
# Single c7i.16xlarge, YCSB-A static workload (11/05/26)
#   1) DP-ORAM : Path ORAM shards, 1 thread per shard (no intra-shard parallelism, as in Root ORAM)
#   2) DeFlex  : Ring ORAM shards, pick the threads-per-shard that gives the most throughput
#   3) DeFlex  : Ring ORAM + that thread count, full 48-run matrix
# Run inside tmux:  tmux new -s static 'bash ~/run_1node_static.sh'
set -u
cd ~/DeFlex
export TRACE_DIR=~/ycsb_data/traces
export RECORDS=1000000 WARMUP=10 DURATION=30
R=~/ycsb_data/results
L=~/ycsb_data/logs
mkdir -p "$L"
S=ycsb/scripts/run_deflex_sweep.sh
ALL_T="0 0.8 0.9 0.99"; ALL_E="8 16 32 64"; ALL_K="1024 4096 16384"

echo "### 1) DP-ORAM, Path ORAM, 1 thread/shard   $(date)"
THETAS="$ALL_T" SHARDS="$ALL_E" INFLIGHT="$ALL_K" SYSTEM=dporam EXTRA="--ring 0 --sp-threads 1" TAG_SUFFIX=path \
  "$S" build-ycsb "$R/1node_path_dporam" 2>&1 | tee "$L/1_dporam_path.log"

echo "### 2) DeFlex, Ring ORAM, threads per shard = 1 2 4 8 0(whole pool)   $(date)"
for T in 1 2 4 8 0; do
  THETAS="0 0.99" SHARDS="16 64" INFLIGHT="4096" SYSTEM=deflex EXTRA="--ring 1 --sp-threads $T" TAG_SUFFIX=t$T \
    "$S" build-ycsb "$R/1node_ring_threads" 2>&1 | tee -a "$L/2_deflex_threads.log"
done
BEST=$(python3 - "$R/1node_ring_threads" <<'PY'
import csv, glob, sys
d = sys.argv[1]; best = None
for T in ["1", "2", "4", "8", "0"]:
    v = [float(r["throughput_ops_s"]) for p in glob.glob(f"{d}/*_t{T}_summary_full.csv") for r in csv.DictReader(open(p))]
    if len(v) == 0: continue
    m = sum(v) / len(v)
    print(f"  sp-threads {T}: mean throughput {m:,.0f} ops/s over {len(v)} runs", file=sys.stderr)
    if best is None or m > best[1]: best = (T, m)
print(best[0] if best else 1)
PY
)
echo "### best --sp-threads = $BEST" | tee -a "$L/2_deflex_threads.log"

echo "### 3) DeFlex, Ring ORAM, --sp-threads $BEST, full matrix   $(date)"
THETAS="$ALL_T" SHARDS="$ALL_E" INFLIGHT="$ALL_K" SYSTEM=deflex EXTRA="--ring 1 --sp-threads $BEST" TAG_SUFFIX=ring_t$BEST \
  "$S" build-ycsb "$R/1node_ring_deflex" 2>&1 | tee "$L/3_deflex_ring.log"
echo "### all done   $(date)"
