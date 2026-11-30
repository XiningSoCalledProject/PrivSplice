#!/usr/bin/env bash
# FINAL single-node YCSB-A run (c7i.16xlarge, 64 vCPU), 11/05/26.
#   systems : DeFlex  (Ring ORAM, intra-shard parallelism: threads/shard tuned per E)
#             DP-ORAM (Path ORAM, 1 thread/shard, as in Root ORAM)
#             OasisDB (PathORAM executors, tuned R / keys-per-RPC / K)
#             Snoopy  (SGX sim, tuned load balancers / K)
#   E = 4 8 16 32 shards / partitions / subORAMs,  theta = 0 0.8 0.9 0.99,  1M x 160 B,  50/50 read/update
#   10 s warm-up + 30 s measured window per run, same official-YCSB traces for every system.
#
# Repetitions: rep 1 = every configuration of every system (the tuning grid).  Then each
#   system's BEST configuration per (theta, E) is run twice more (rep 2, rep 3), so every
#   reported point has 3 runs -> plot the median with min/max error bars.
#
# Stages (all resumable: a finished run is skipped when the script is started again):
#   1 deflex_threads  2 deflex  3 dporam  4 oasis  5 snoopy  6 repeats
#   STAGES="4 5 6" bash run_final_1node.sh   runs only those stages.
# Run:  tmux new -s final 'bash ~/DeFlex/run_final_1node.sh; bash'     (about 10 h)
set -u
cd ~/DeFlex
STAGES=${STAGES:-"1 2 3 4 5 6"}
F=~/ycsb_data/final_1node            # every result of this run lives here
L=$F/logs; mkdir -p "$L"
SN=final_snoopy_1node                # Snoopy writes inside ~/DeFlex (container mount); copied to $F at the end
export TRACE_DIR=~/ycsb_data/traces RECORDS=1000000 WARMUP=10 DURATION=30
TH="0 0.8 0.9 0.99"; ES="4 8 16 32"
S=ycsb/scripts/run_deflex_sweep.sh
O=ycsb/baselines/oasisdb/run_oasisdb_sweep.sh
has() { [[ " $STAGES " == *" $1 "* ]]; }
log() { echo "### $*   $(date)" | tee -a "$L/stages.log"; }

# best configuration per (theta, E) of a results dir -> lines "theta E <params...>"
best() { python3 - "$1" "$2" <<'PY'
import csv, sys
d, kind = sys.argv[1], sys.argv[2]
rows = list(csv.DictReader(open(f"{d}/all_summary.csv")))
best = {}
for r in rows:
    k = (r["theta"], r["shards"])
    if k not in best or float(r["throughput_ops_s"]) > float(best[k]["throughput_ops_s"]): best[k] = r
for (th, e), r in sorted(best.items(), key=lambda x: (float(x[0][0]), int(x[0][1]))):
    if kind == "deflex": print(th, e, r["inflight"])
    elif kind == "oasis": print(th, e, r["R"], r["inflight"], r.get("keys_per_rpc") or 1)
    elif kind == "snoopy": print(th, e, r["lbs"], r["inflight"])
PY
}

if has 1; then log "1) DeFlex threads per shard, Ring ORAM, T = 1 2 4 8 16 at each E"
  for T in 1 2 4 8 16; do
    THETAS="0 0.99" SHARDS="$ES" INFLIGHT="4096" SYSTEM=deflex EXTRA="--ring 1 --sp-threads $T" TAG_SUFFIX=t$T \
      "$S" build-ycsb "$F/deflex_threads" 2>&1 | tee -a "$L/1_deflex_threads.log"
  done
fi
# best threads per E (mean over theta 0 / 0.99), read from the tag suffix of each run
pickT() { python3 - "$F/deflex_threads" "$1" <<'PY'
import csv, glob, sys
d, E = sys.argv[1], sys.argv[2]; best = None
for T in ["1", "2", "4", "8", "16"]:
    v = [float(r["throughput_ops_s"]) for p in glob.glob(f"{d}/*_E{E}_*_t{T}_summary_full.csv") for r in csv.DictReader(open(p))]
    if v and (best is None or sum(v) / len(v) > best[1]): best = (T, sum(v) / len(v))
print(best[0] if best else 1)
PY
}

if has 2; then log "2) DeFlex, Ring ORAM, tuned threads, full grid (rep 1)"
  for E in $ES; do T=$(pickT $E); echo "E=$E -> --sp-threads $T" | tee -a "$L/stages.log"
    THETAS="$TH" SHARDS="$E" INFLIGHT="1024 4096 16384" SEEDS=1 SYSTEM=deflex EXTRA="--ring 1 --sp-threads $T" TAG_SUFFIX=ring_t$T \
      "$S" build-ycsb "$F/deflex" 2>&1 | tee -a "$L/2_deflex.log"
  done
fi

if has 3; then log "3) DP-ORAM, Path ORAM, 1 thread/shard, full grid (rep 1)"
  THETAS="$TH" SHARDS="$ES" INFLIGHT="1024 4096 16384" SEEDS=1 SYSTEM=dporam EXTRA="--ring 0 --sp-threads 1" TAG_SUFFIX=path \
    "$S" build-ycsb "$F/dporam" 2>&1 | tee -a "$L/3_dporam.log"
fi

if has 4; then log "4) OasisDB grid (rep 1): R 256/512, keys-per-RPC 1/8, K 8192/16384, timeout 50 ms"
  for K in 1 8; do
    TIMEOUT_MS=50 KPR=$K THETAS="$TH" PARTS="$ES" RS="256 512" INFLIGHT="8192 16384" \
      "$O" "$F/oasis" 2>&1 | tee -a "$L/4_oasis.log"
  done
fi

if has 5; then log "5) Snoopy grid (rep 1): LB 1/2/4, K 4096/8192/16384"
  mkdir -p ytraces && cp -aln ~/ycsb_data/traces/. ytraces/      # container only sees ~/DeFlex (hard links, no extra disk)
  TRACE_DIR=ytraces THETAS="$TH" SUBORAMS="$ES" LBS="1 2 4" INFLIGHT="4096 8192 16384" \
    ycsb/baselines/snoopy/run_in_docker.sh $SN/rep1 2>&1 | tee -a "$L/5_snoopy.log"
fi

if has 6; then log "6) repeats: best configuration per (theta, E), reps 2 and 3"
  for rep in 2 3; do
    best "$F/deflex" deflex | while read th e k; do T=$(pickT $e)
      THETAS="$th" SHARDS="$e" INFLIGHT="$k" SEEDS=$rep SYSTEM=deflex EXTRA="--ring 1 --sp-threads $T" TAG_SUFFIX=ring_t$T \
        "$S" build-ycsb "$F/deflex" < /dev/null 2>&1 | tee -a "$L/6_repeats.log"; done
    best "$F/dporam" deflex | while read th e k; do
      THETAS="$th" SHARDS="$e" INFLIGHT="$k" SEEDS=$rep SYSTEM=dporam EXTRA="--ring 0 --sp-threads 1" TAG_SUFFIX=path \
        "$S" build-ycsb "$F/dporam" < /dev/null 2>&1 | tee -a "$L/6_repeats.log"; done
    best "$F/oasis" oasis | while read th e r k kpr; do
      TIMEOUT_MS=50 KPR=$kpr THETAS="$th" PARTS="$e" RS="$r" INFLIGHT="$k" \
        "$O" "$F/oasis_rep$rep" < /dev/null 2>&1 | tee -a "$L/6_repeats.log"; done
    best "$SN/rep1" snoopy | while read th e lb k; do
      TRACE_DIR=ytraces THETAS="$th" SUBORAMS="$e" LBS="$lb" INFLIGHT="$k" \
        ycsb/baselines/snoopy/run_in_docker.sh $SN/rep$rep < /dev/null 2>&1 | tee -a "$L/6_repeats.log"; done
  done
fi

mkdir -p "$F/snoopy" && [ -d "$SN" ] && cp -a "$SN/." "$F/snoopy/"
log "all done -- send me $F (results only: tar czf ~/final_1node.tgz -C ~/ycsb_data final_1node --exclude='*.log')"
