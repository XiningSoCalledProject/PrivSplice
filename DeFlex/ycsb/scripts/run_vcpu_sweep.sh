#!/usr/bin/env bash
# vCPU-scaling experiment on ONE machine: DeFlex (QP<->SP over TCP to local SP
# servers) and OasisDB (tuned configs), each run on N vCPUs = N/2 cores with both
# hyper-threads (like an N-vCPU EC2 instance).  Everything a system starts
# (SP servers, Redis, Executors, Batcher, client) runs inside that CPU set.
#   ycsb/scripts/run_vcpu_sweep.sh <results dir>            (run from ~/DeFlex)
# env: VCPU_LIST="8 16 32 64"  SYSTEMS="deflex oasisdb"  TRACE_DIR=results_1node/traces
#   DeFlex : D_SHARDS="16 64"  D_INFLIGHT="8192 16384"  D_SP=8  EPOCH_SLOTS=4096
#   OasisDB: O_PARTS="8 16"  O_RS="512"  O_TIMEOUT=50  O_INFLIGHT="8192 16384"  O_KPR="1 8"
#   THETAS="0 0.99"  WARMUP=10  DURATION=30
set -euo pipefail
R=${1:?results dir}
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd); cd "$ROOT"
VCPU_LIST=${VCPU_LIST:-"8 16 32 64"}; SYSTEMS=${SYSTEMS:-"deflex oasisdb"}
export TRACE_DIR=${TRACE_DIR:-results_1node/traces} THETAS=${THETAS:-"0 0.99"} WARMUP=${WARMUP:-10} DURATION=${DURATION:-30}
D_SHARDS=${D_SHARDS:-"16 64"}; D_INFLIGHT=${D_INFLIGHT:-"8192 16384"}; D_SP=${D_SP:-8}; EPOCH_SLOTS=${EPOCH_SLOTS:-4096}
O_PARTS=${O_PARTS:-"8 16"}; O_RS=${O_RS:-512}; O_TIMEOUT=${O_TIMEOUT:-50}; O_INFLIGHT=${O_INFLIGHT:-"8192 16384"}; O_KPR=${O_KPR:-"1 8"}
mkdir -p "$R"
for V in $VCPU_LIST; do
  echo "######## $V vCPUs  $(date +%T)"
  for SYS in $SYSTEMS; do
    if [ "$SYS" = deflex ]; then
      "$HERE/vcpus.sh" "$V" bash -c '
        set -e
        SPN=$("'"$HERE"'/local_sp.sh" start '"$D_SP"' build-ycsb)
        TAG_SUFFIX=tcp'"$D_SP"' EXTRA="--sp-nodes $SPN" EPOCH_SLOTS='"$EPOCH_SLOTS"' SHARDS="'"$D_SHARDS"'" INFLIGHT="'"$D_INFLIGHT"'" \
          "'"$HERE"'/run_deflex_sweep.sh" build-ycsb "'"$R"'" || true
        "'"$HERE"'/local_sp.sh" stop'
    elif [ "$SYS" = oasisdb ]; then
      for KPR in $O_KPR; do
        "$HERE/vcpus.sh" "$V" env KPR="$KPR" TIMEOUT_MS="$O_TIMEOUT" PARTS="$O_PARTS" RS="$O_RS" INFLIGHT="$O_INFLIGHT" \
          ycsb/baselines/oasisdb/run_oasisdb_sweep.sh "$R" || true
      done
    fi
  done
done
python3 "$HERE/merge_summaries.py" "$R"
