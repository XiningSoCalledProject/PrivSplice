#!/usr/bin/env bash
# On each SERVER-PROXY machine h (0-based) of H machines:
#   STORAGE_HOST=10.0.0.5 HOST_INDEX=0 HOST_COUNT=2 MAX_SHARDS=64 C=1154 KEY=<64 hex> ./run_sps.sh
# Starts every shard i in 1..MAX_SHARDS with (i-1) % HOST_COUNT == HOST_INDEX,
# matching deflex_qp_net --sp-hosts h0,h1,... .  Ctrl-C stops them.
set -euo pipefail
BUILD=${BUILD:-build-net}; MAX_SHARDS=${MAX_SHARDS:-64}; HOST_INDEX=${HOST_INDEX:-0}; HOST_COUNT=${HOST_COUNT:-1}
STORAGE_HOST=${STORAGE_HOST:?set STORAGE_HOST}; STORAGE_BASE=${STORAGE_BASE:-7000}
SP_BASE=${SP_BASE:-9000}; BOOT_OFFSET=${BOOT_OFFSET:-1000}; C=${C:-1154}; RB=${RB:-64}; LOGDIR=${LOGDIR:-sp_logs}
KEYARG=(); [[ -n "${KEY:-}" ]] && KEYARG=(--key "$KEY")
mkdir -p "$LOGDIR"; PIDS=()
trap 'kill "${PIDS[@]}" 2>/dev/null || true' EXIT
for ((i = 1; i <= MAX_SHARDS; i++)); do
  (( (i - 1) % HOST_COUNT == HOST_INDEX )) || continue
  "$BUILD/deflex_sp_server" --id "$i" --port $((SP_BASE + i)) --boot-port $((SP_BASE + i + BOOT_OFFSET)) \
     --storage-host "$STORAGE_HOST" --storage-port $((STORAGE_BASE + i)) --C "$C" --record-bytes "$RB" "${KEYARG[@]}" \
     > "$LOGDIR/sp_$i.log" 2>&1 &
  PIDS+=($!)
done
echo "started ${#PIDS[@]} server proxies; logs in $LOGDIR/ (Ctrl-C to stop)"
wait
