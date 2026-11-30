#!/usr/bin/env bash
# YCSB on Snoopy (SGX simulation mode), one machine, replaying the SAME traces
# as ycsb_deflex.  Runs inside the snoopy-ycsb image (use run_in_docker.sh).
#
#   bash ycsb/baselines/snoopy/run_snoopy_sweep.sh <results dir>
#
# Per run: S subORAM processes, L load-balancer processes (epoch EPOCH_MS), and
# ycsb_client (closed loop: CLIENT_THREADS threads x K/CLIENT_THREADS per call).
# env:
#   TRACE_DIR (required)  RECORDS=1000000 READ_PROP=0.5
#   THETAS="0 0.99"  SUBORAMS="16 64"  LBS="1 2 4"  INFLIGHT="4096 8192"  EPOCH_MS=50
#   CLIENT_THREADS=32  SUBORAM_THREADS=auto  LB_THREADS=4 (enclaves have 4 TCS)  WARMUP=10 DURATION=30
#   SNOOPY=/snoopy (build tree)
set -euo pipefail
R_DIR=${1:?results dir}
HERE=$(cd "$(dirname "$0")" && pwd); YS=$(cd "$HERE/../../scripts" && pwd)
SNOOPY=${SNOOPY:-/snoopy}; B=$SNOOPY/build
TRACE_DIR=${TRACE_DIR:?set TRACE_DIR to the traces ycsb_deflex used (e.g. results_1node/traces)}
RECORDS=${RECORDS:-1000000}; READ_PROP=${READ_PROP:-0.5}
THETAS=${THETAS:-"0 0.99"}; SUBORAMS=${SUBORAMS:-"16 64"}; LBS=${LBS:-"1 2 4"}; INFLIGHT=${INFLIGHT:-"4096 8192"}
EPOCH_MS=${EPOCH_MS:-50}; CLIENT_THREADS=${CLIENT_THREADS:-32}; SUBORAM_THREADS=${SUBORAM_THREADS:-auto}; LB_THREADS=${LB_THREADS:-4}
WARMUP=${WARMUP:-10}; DURATION=${DURATION:-30}
export OE_SIMULATION=1
for f in suboram/host/suboram_host suboram/enc/suboram_enc.signed load_balancer/host/load_balancer_host \
         load_balancer/enc/load_balancer_enc.signed client/ycsb_client; do
  [ -e "$B/$f" ] || { echo "missing $B/$f (build the image with docker_build.sh)"; exit 2; }
done
mkdir -p "$R_DIR"; R_DIR=$(cd "$R_DIR" && pwd)
NB=$((RECORDS + 1))          # Snoopy reserves key 0; trace key k -> k+1
SP=12500; LP=12400
cleanup() { pkill -x suboram_host 2>/dev/null || true; pkill -x load_balancer_h 2>/dev/null || true; sleep 0.5; }
trap cleanup EXIT
wait_port() {  # wait_port <port> <log> <name>: ready = listening (does not depend on stdout buffering)
  for _ in $(seq 1200); do (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0; sleep 0.5; done
  echo "$3 did not start listening on $1:"; tail -5 "$2"; exit 3
}
for th in $THETAS; do for S in $SUBORAMS; do for L in $LBS; do for K in $INFLIGHT; do
  TR="$TRACE_DIR/r${RECORDS}_rp${READ_PROP}_t${th}.trc"
  [ -f "$TR" ] || { echo "missing trace $TR"; exit 2; }
  if [ "$SUBORAM_THREADS" = auto ]; then
    ST=$(( ($(nproc) - L * LB_THREADS - 4) / S )); [ $ST -lt 1 ] && ST=1; [ $ST -gt 3 ] && ST=3
  else ST=$SUBORAM_THREADS; fi
  tag="snoopy_t${th}_S${S}_L${L}_K${K}_ep${EPOCH_MS}"; [ -n "${VCPUS:-}" ] && tag="${tag}_vcpu${VCPUS}"
  [ -f "$R_DIR/${tag}_summary.csv" ] && { echo "skip $tag (done)"; continue; }
  echo "=== $tag (subORAM threads $ST)  $(date +%T)"
  cleanup
  CFG="$R_DIR/cfg_$tag"; mkdir -p "$CFG"
  python3 - "$CFG" "$S" "$L" "$NB" "$ST" "$LB_THREADS" "$EPOCH_MS" "$SP" "$LP" "$CLIENT_THREADS" "$K" "$TR" "$WARMUP" "$DURATION" \
            "$R_DIR/$tag" "$YS/window_hook.sh" "$th" <<'PY'
import json, sys
(cfg, S, L, NB, ST, LT, EP, SP, LP, CT, K, TR, WU, DU, OUT, HOOK, TH) = sys.argv[1:]
S, L, NB, ST, LT, EP, SP, LP, CT, K = map(int, (S, L, NB, ST, LT, EP, SP, LP, CT, K))
for j in range(S):
    json.dump({"listening_port": str(SP + j), "num_blocks": NB, "mode": "server", "sort_type": "bitonic_sort",
               "num_balancers": L, "num_suborams": S, "protocol_type": "our_protocol", "run_name": "ycsb",
               "suboram_id": j, "threads": ST, "oblix_baseline": {"160": {"1000000": 0.0006062004566192627}}},
              open(f"{cfg}/suboram_{j}.json", "w"), indent=1)
for i in range(L):
    json.dump({"listening_port": str(LP + i), "num_blocks": NB, "epoch_ms": EP, "balancer_id": i, "mode": "server",
               "threads": LT, "run_name": "ycsb", "suboram_addrs": [[f"127.0.0.1:{SP + j}"] for j in range(S)]},
              open(f"{cfg}/lb_{i}.json", "w"), indent=1)
batch = max(1, K // CT)
json.dump({"lb_addrs": [f"127.0.0.1:{LP + i}" for i in range(L)], "threads": CT, "batch_size": batch, "trace": TR,
           "warmup_s": float(WU), "duration_s": float(DU), "out": OUT, "hook": HOOK,
           "labels": {"shards": S, "lbs": L, "epoch_ms": EP, "suboram_threads": ST, "lb_threads": LT,
                      "client_threads": CT, "batch_per_call": batch}},
          open(f"{cfg}/client.json", "w"), indent=1)
PY
  for j in $(seq 0 $((S - 1))); do
    stdbuf -oL -eL "$B/suboram/host/suboram_host" "$B/suboram/enc/suboram_enc.signed" "$CFG/suboram_$j.json" > "$CFG/suboram_$j.log" 2>&1 &
  done
  for j in $(seq 0 $((S - 1))); do wait_port $((SP + j)) "$CFG/suboram_$j.log" "subORAM $j"; done
  sleep 1
  for i in $(seq 0 $((L - 1))); do
    stdbuf -oL -eL "$B/load_balancer/host/load_balancer_host" "$B/load_balancer/enc/load_balancer_enc.signed" "$CFG/lb_$i.json" > "$CFG/lb_$i.log" 2>&1 &
  done
  for i in $(seq 0 $((L - 1))); do wait_port $((LP + i)) "$CFG/lb_$i.log" "load balancer $i"; done
  sleep 2
  "$B/client/ycsb_client" "$CFG/client.json" 2>&1 | tee "$R_DIR/$tag.log" || echo "  client reported errors (see $R_DIR/$tag.log)"
  [ -f "$R_DIR/${tag}_summary.csv" ] && python3 "$YS/nodes_summary.py" "$R_DIR/$tag" | head -1 | sed 's/^/  /'
  cleanup
done; done; done; done
python3 "$YS/merge_summaries.py" "$R_DIR" "snoopy_*_summary_full.csv"
