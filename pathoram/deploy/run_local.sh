#!/usr/bin/env bash
# Run DeFlex (batched Path ORAM) as separate processes on ONE machine over
# loopback: 1 storage server process, MAX_SHARDS server proxies, 1 query proxy.
#
#   BUILD=build-net MAX_SHARDS=48 pathoram/deploy/run_local.sh --C 364 --alpha 0.3 --epochs 100 --q 200
#   QP_SP_RTT_MS=0.2 SP_ST_RTT_MS=0.2 SP_ST_GBPS=10 ... run_local.sh ...   (emulated network)
#
# Every argument is passed to deflex_qp_net (workload / DeFlex parameters).
# --C and --record-bytes are also given to the server proxies (they must match).
# Logs go to $LOGDIR (default net_logs/).
set -euo pipefail
BUILD=${BUILD:-build-net}
MAX_SHARDS=${MAX_SHARDS:-48}
STORAGE_BASE=${STORAGE_BASE:-7000}
SP_BASE=${SP_BASE:-9000}
BOOT_OFFSET=${BOOT_OFFSET:-1000}
LOGDIR=${LOGDIR:-net_logs}
# Network emulation on one machine (0 = off): round-trip time in ms and
# bandwidth in Gbit/s per connection, for the QP<->SP and SP<->storage links.
QP_SP_RTT_MS=${QP_SP_RTT_MS:-0}; QP_SP_GBPS=${QP_SP_GBPS:-0}
SP_ST_RTT_MS=${SP_ST_RTT_MS:-0}; SP_ST_GBPS=${SP_ST_GBPS:-0}
C=1154; RB=64; ARGS=("$@")
for ((i = 0; i < ${#ARGS[@]}; i++)); do
  [[ ${ARGS[$i]} == --C ]] && C=${ARGS[$((i + 1))]}
  [[ ${ARGS[$i]} == --record-bytes ]] && RB=${ARGS[$((i + 1))]}
done
mkdir -p "$LOGDIR"
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT

"$BUILD/deflex_storage_server" --base-port "$STORAGE_BASE" --count "$MAX_SHARDS" \
    --rtt-ms "$SP_ST_RTT_MS" --gbps "$SP_ST_GBPS" > "$LOGDIR/storage.log" 2>&1 &
PIDS+=($!)
sleep 0.5
for ((i = 1; i <= MAX_SHARDS; i++)); do
  "$BUILD/deflex_sp_server" --id "$i" --port $((SP_BASE + i)) --boot-port $((SP_BASE + i + BOOT_OFFSET)) \
      --storage-host 127.0.0.1 --storage-port $((STORAGE_BASE + i)) --C "$C" --record-bytes "$RB" \
      --rtt-ms "$QP_SP_RTT_MS" --gbps "$QP_SP_GBPS" \
      > "$LOGDIR/sp_$i.log" 2>&1 &
  PIDS+=($!)
done
sleep 0.5
"$BUILD/deflex_qp_net" --sp-hosts 127.0.0.1 --sp-base-port "$SP_BASE" --boot-offset "$BOOT_OFFSET" \
    --max-shards "$MAX_SHARDS" --record-bytes "$RB" "$@" 2>&1 | tee "$LOGDIR/qp.log"
sleep 1
echo "--- server proxies that served the QP ---"
grep -h "messages" "$LOGDIR"/sp_*.log | head -5
echo "(all SP logs in $LOGDIR/)"
