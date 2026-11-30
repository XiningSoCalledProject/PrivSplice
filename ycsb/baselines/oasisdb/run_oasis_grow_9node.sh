#!/usr/bin/env bash
# run_oasis_grow_9node.sh — ONE growing-database OasisDB run on the 9-machine cluster (11/08/26).
# Called by run_insert_9node.sh (oasis_resize / oasis_repart); same rules as the DP-ORAM runs:
#
#   QP (this machine): Batcher (-grow, key table, stop-the-world coordinator) + ycsbReplay grow
#   node n (nodes.txt line n+1): Redis + oramExecutor (-cp control port) of shards n*K .. n*K+K-1
#                                (BLOCK placement, like ycsb_deflex --shards-per-node K)
#
#   VARIANT=repartition  E0 active shards (server 1) + MAX_SHARDS-E0 spare Executors (tiny trees,
#                        idle).  Records >= alpha * all leaves  ->  stop the world, every record dumped
#                        to the Batcher (QP), -add K spares activated (= the next server), uniform
#                        random remap, every shard rebuilt.  Ends at MAX_SHARDS.
#   VARIANT=resize       all MAX_SHARDS shards from the start at C_0; every shard + 1 level at
#                        alpha_grow (G steps); at the largest tree, exhausted at alpha -> run stops.
#
# Tree sizes are matched to DP-ORAM (DpOramStore): leaves = nextPow2(C / LEAVES_DIV), Z = 4, and the
# trigger uses the TOTAL record count at the same N (alpha_oasis = alpha * C / leaves).
#
# env (set by run_insert_9node.sh): VARIANT NODES K E0 MAX_SHARDS G R0 ALPHA ALPHA_GROW INIT_FILL
#   LEAVES_DIV TRACE RATE INFLIGHT DRAIN DURATION OUT_DIR TAG OASIS_BIN
#   optional: R=50 BR=10 WAIT_MS=100 X=1 Z=4 MAX_OUT=65536 SPARE_L=1 PUSH_OASIS=1 SSH_USER=ubuntu REMOTE_DIR=oasis
set -uo pipefail
: "${VARIANT:?resize|repartition}" "${NODES:?}" "${TRACE:?}" "${OUT_DIR:?}" "${TAG:?}"
K=${K:-8}; E0=${E0:-8}; MAX_SHARDS=${MAX_SHARDS:-64}; G=${G:-3}
R0=${R0:?}; ALPHA=${ALPHA:-0.4}; ALPHA_GROW=${ALPHA_GROW:-0.22}; INIT_FILL=${INIT_FILL:-0.5}; LEAVES_DIV=${LEAVES_DIV:-4}
RATE=${RATE:-0}; INFLIGHT=${INFLIGHT:-6400}; DRAIN=${DRAIN:-120}; DURATION=${DURATION:-1000000}
R=${R:-50}; BR=${BR:-10}; WAIT_MS=${WAIT_MS:-100}; X=${X:-1}; Z=${Z:-4}; MAX_OUT=${MAX_OUT:-65536}; SPARE_L=${SPARE_L:-1}
OASIS_BIN=${OASIS_BIN:-$HOME/ObliSQL/bin}; PUSH_OASIS=${PUSH_OASIS:-1}
# the Executor only runs full ORAM batches of BR requests: R not a multiple of BR leaves a remainder that
# never runs, and the Batcher round waits for it forever (deadlock)
[ $((R % BR)) -eq 0 ] || { echo "R=$R must be a multiple of BR=$BR (Executor -br), otherwise OasisDB deadlocks"; exit 2; }
SSH_USER=${SSH_USER:-ubuntu}; REMOTE_DIR=${REMOTE_DIR:-oasis}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=10 -o BatchMode=yes"}
REDIS_BASE=6400; EXEC_BASE=9100; CTL_OFFSET=1000; BATCHER_PORT=9500; BATCHER_CTL=9600
LOGS=$OUT_DIR/logs/$TAG; mkdir -p "$LOGS"
for b in oramExecutor batchManager ycsbReplay; do
  [ -x "$OASIS_BIN/$b" ] || { echo "missing $OASIS_BIN/$b (cd ~/ObliSQL && go build -o bin/ ./cmd/oramExecutor ./cmd/batchManager ./cmd/ycsbReplay)"; exit 2; }
done
mapfile -t NODE < <(grep -vE '^\s*(#|$)' "$NODES"); N=${#NODE[@]}
[ $((N * K)) -ge "$MAX_SHARDS" ] || { echo "$N nodes x $K < $MAX_SHARDS shards"; exit 2; }
rsh() { ssh $SSH_OPTS "$SSH_USER@$1" "${@:2}"; }
node_of() { echo $(( ($1 / K) % N )); }

# ---- tree heights / thresholds, exactly as run_insert_suite.sh (C as ycsb_deflex's capacityForShards)
# (11/08/26) C_FULL / C_0 override the derived per-shard capacities (symmetric 4-server start)
read -r L_FULL L_C0 A_FULL A_GROW0 <<<"$(python3 - "$R0" "$E0" "$MAX_SHARDS" "$INIT_FILL" "$ALPHA" "$ALPHA_GROW" "$LEAVES_DIV" "${C_FULL:-0}" "${C_0:-0}" <<'PY'
import math, sys
r, e0, smax, f, a, ag, ld = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5]), float(sys.argv[6]), int(sys.argv[7])
def cap(E):
    s0 = lambda c: max(2, 1 << max(0, math.ceil(math.log2(math.ceil(r / (f * a * c))))))
    C = math.ceil(r / (f * a * E))
    while s0(C) > E: C += 1
    return C
def leaves(C):
    l = 1
    while l < max(2, C // ld): l <<= 1
    return l
C, C0 = cap(e0), cap(smax)
if int(sys.argv[8]): C = int(sys.argv[8])
if int(sys.argv[9]): C0 = int(sys.argv[9])
print(leaves(C).bit_length() - 1, leaves(C0).bit_length() - 1, round(a * C / leaves(C), 6), round(ag * C0 / leaves(C0), 6))
PY
)"
if [ "$VARIANT" = repartition ]; then
  ACTIVE=$E0; TOTAL=$MAX_SHARDS; L0=$L_FULL; GROW_ARGS=(-grow repartition -trigger total -alpha "$A_FULL" -add "${ADD:-$K}")   # ADD=0: double
else
  # RESIZE_SHARDS: the resizable deployment uses fewer servers than DeFlex may grow to (e.g. 48 = 6 x 8)
  ACTIVE=${RESIZE_SHARDS:-$MAX_SHARDS}; TOTAL=$ACTIVE; L0=$L_C0; MAXL=$((L_C0 + G))
  GROW_ARGS=(-grow resize -trigger total -alpha "$A_GROW0" -stop-alpha "$A_FULL" -maxl "$MAXL" -grow-init eager)
fi
echo "== $TAG: OasisDB $VARIANT on $N nodes, $ACTIVE active of $TOTAL shards, K=$K per node, L0=$L0 (full tree L=$L_FULL), Z=$Z, args ${GROW_ARGS[*]}"

# ---- nodes: (push) stop old, start Redis + Executors of the node's shards
stop_nodes() {
  for h in "${NODE[@]}"; do
    rsh "$h" "pkill -9 -x oramExecutor; pkill -9 -x redis-server; for i in \$(seq 100); do pgrep -x oramExecutor >/dev/null || pgrep -x redis-server >/dev/null || break; sleep 0.2; done; true" &
  done; wait
}
cleanup() {
  [ -n "${BPID:-}" ] && { kill -TERM "$BPID" 2>/dev/null; sleep 1; kill -9 "$BPID" 2>/dev/null; }
  pkill -9 -x batchManager 2>/dev/null
  for n in $(seq 0 $((N - 1))); do   # keep the Executor logs
    mkdir -p "$LOGS/${NODE[$n]}"; scp -q $SSH_OPTS "$SSH_USER@${NODE[$n]}:$REMOTE_DIR/glogs/*.log" "$LOGS/${NODE[$n]}/" 2>/dev/null
  done
  stop_nodes
}
trap cleanup EXIT
# a Batcher / driver left over from an interrupted run keeps ports 9500/9600 (its graceful shutdown can hang
# on RPCs to Executors that are gone) -> the new driver would talk to the OLD Batcher.  Kill hard, then check.
pkill -9 -x batchManager 2>/dev/null; pkill -9 -x ycsbReplay 2>/dev/null; sleep 1
for p in $BATCHER_PORT $BATCHER_CTL; do
  (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && { echo "port $p still in use on the QP (old Batcher?): ss -ltnp | grep $p"; exit 3; }
done
stop_nodes
if [ "$PUSH_OASIS" = 1 ]; then
  for h in "${NODE[@]}"; do
    rsh "$h" "mkdir -p $REMOTE_DIR" && scp -q $SSH_OPTS "$OASIS_BIN/oramExecutor" "$SSH_USER@$h:$REMOTE_DIR/oramExecutor.new" \
      && rsh "$h" "mv -f $REMOTE_DIR/oramExecutor.new $REMOTE_DIR/oramExecutor && chmod +x $REMOTE_DIR/oramExecutor" \
      || { echo "push to $h failed"; exit 2; }
  done
fi
for n in $(seq 0 $((N - 1))); do
  script="cd $REMOTE_DIR && mkdir -p glogs && rm -f glogs/*.log && : > empty.txt"
  for i in $(seq 0 $((TOTAL - 1))); do
    [ "$(node_of "$i")" = "$n" ] || continue
    LI=$L0; [ "$i" -ge "$ACTIVE" ] && LI=$SPARE_L
    script+=$'\n'"nohup redis-server --port $((REDIS_BASE + i)) --bind 127.0.0.1 --save '' --appendonly no > glogs/redis_$i.log 2>&1 < /dev/null &"
    script+=$'\n'"for t in \$(seq 50); do redis-cli -p $((REDIS_BASE + i)) ping >/dev/null 2>&1 && break; sleep 0.1; done"
    script+=$'\n'"nohup ./oramExecutor -rp $((REDIS_BASE + i)) -p $((EXEC_BASE + i)) -cp $((EXEC_BASE + i + CTL_OFFSET)) -l $LI -z $Z -br $BR -tl empty.txt -rebuild bulk > glogs/executor_$i.log 2>&1 < /dev/null &"
  done
  script+=$'\n'"true"
  [ -n "${DRY:-}" ] && { echo "---- node $n"; echo "$script"; continue; }
  rsh "${NODE[$n]}" "$script" || { echo "start on ${NODE[$n]} failed"; exit 3; }
done
[ -n "${DRY:-}" ] && { trap - EXIT; exit 0; }   # DRY=1: print the node start scripts only
t0=$(date +%s)
for i in $(seq 0 $((TOTAL - 1))); do      # every Executor's gRPC + control port reachable from the QP
  h=${NODE[$(node_of "$i")]}
  for p in $((EXEC_BASE + i)) $((EXEC_BASE + i + CTL_OFFSET)); do
    until (exec 3<>"/dev/tcp/$h/$p") 2>/dev/null; do
      [ $(( $(date +%s) - t0 )) -gt 1800 ] && { echo "executor $i at $h:$p never came up (log: $LOGS/$h/executor_$i.log)"; exit 3; }
      sleep 1
    done
  done
done
echo "    $TOTAL Executors up in $(( $(date +%s) - t0 )) s"

# ---- Batcher (QP)
join() { local IFS=,; echo "$*"; }
H=(); P=(); SH=(); SP=()
for i in $(seq 0 $((TOTAL - 1))); do
  h=${NODE[$(node_of "$i")]}
  if [ "$i" -lt "$ACTIVE" ]; then H+=("$h"); P+=($((EXEC_BASE + i))); else SH+=("$h"); SP+=($((EXEC_BASE + i))); fi
done
SPARE_ARGS=(); [ ${#SH[@]} -gt 0 ] && SPARE_ARGS=(-spare-hosts "$(join "${SH[@]}")" -spare-ports "$(join "${SP[@]}")")
echo "{\"tables\": [], \"total_partitions\": $ACTIVE, \"default_partitioning\": \"hash\"}" > "$LOGS/table_config.json"
"$OASIS_BIN/batchManager" -p $BATCHER_PORT -R "$R" -Z "$WAIT_MS" -num "$ACTIVE" -T oram -X "$X" \
  -hosts "$(join "${H[@]}")" -ports "$(join "${P[@]}")" -c "$LOGS/table_config.json" \
  "${GROW_ARGS[@]}" -poll 50 -ctl-offset $CTL_OFFSET -cp $BATCHER_CTL "${SPARE_ARGS[@]}" > "$LOGS/batcher.log" 2>&1 &
BPID=$!
for p in $BATCHER_PORT $BATCHER_CTL; do
  for _ in $(seq 600); do (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && break; kill -0 $BPID 2>/dev/null || { echo "Batcher died:"; tail -20 "$LOGS/batcher.log"; exit 3; }; sleep 0.5; done
done

# ---- driver: same trace as ycsb_deflex
LOOP=(-rate "$RATE" -arrival poisson -max-outstanding "$MAX_OUT" -drain-timeout "$DRAIN")
[ "$RATE" = 0 ] && LOOP=(-rate 0)
"$OASIS_BIN/ycsbReplay" grow -batcher 127.0.0.1:$BATCHER_PORT -ctl 127.0.0.1:$BATCHER_CTL -trace "$TRACE" \
  -duration "$DURATION" -inflight "$INFLIGHT" -interval 1 -out "$OUT_DIR/$TAG" "${LOOP[@]}" \
  -label "variant=$VARIANT,nodes=$N,per_node=$K,shards0=$ACTIVE,max_shards=$TOTAL,L0=$L0,L_full=$L_FULL,Z=$Z,R=$R,br=$BR,trigger=total" \
  2>&1 | tee "$LOGS/driver.log"
exit "${PIPESTATUS[0]}"
