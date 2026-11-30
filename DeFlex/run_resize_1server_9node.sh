#!/usr/bin/env bash
# run_resize_1server_9node.sh — resizable baselines with the SAME start as DeFlex (11/09/26).
#
# dporam_resize / oasis_resize start exactly like deflex / *_repart in run_insert_9node.sh:
# ONE server, 8 shards of C = 2M (R0 = 3.2M).  A resizable ORAM cannot add a server, so every shard
# adds tree levels on that server until the NEXT level would not fit in the server's memory (read
# from the node itself: MemTotal); then the run stops when the shards are at alpha (CAPACITY_REACHED).
# No artificial cap: the limit is the physical memory of one c7i.4xlarge.
#
# Memory per level (all 8 shards on server 1):
#   DP-ORAM  8 * (2*leaves - 1) * Z * slot bytes  (+ ~8 B per record of position map / bookkeeping)
#   OasisDB  8 * (2*leaves - 1) * OASIS_BUCKET_B  (Redis, measured)  + records * OASIS_KEY_B (Executor maps)
# A level is allowed when its total <= MEM_FRAC * MemTotal.
#
#   tmux new -s phys
#   WAIT_MS=10 MAX_OUT=1000000 RATE=20000 bash ~/DeFlex/run_resize_1server_9node.sh 2>&1 | tee ~/ycsb_data/phys.log
# Results go next to the 1-server runs (same traces): ~/ycsb_data/grow_9node_50M_phys/
set -u
DX=${DX:-$HOME/DeFlex}
B=${B:-$DX/build-ycsb/ycsb_deflex}
NODES=${NODES:-$DX/nodes.txt}
OASIS=${OASIS:-$HOME/ObliSQL}; OASIS_BIN=${OASIS_BIN:-$OASIS/bin}
OASIS_GROW=${OASIS_GROW:-$DX/ycsb/baselines/oasisdb/run_oasis_grow_9node.sh}
SRC=${SRC:-$HOME/ycsb_data/grow_9node_50M}                 # traces of the 1-server experiment
F=${F:-$HOME/ycsb_data/grow_9node_50M_phys}; mkdir -p "$F/logs"
[ -e "$F/traces" ] || ln -s "$SRC/traces" "$F/traces"
R0=${R0:-3200000}; FINAL=${FINAL:-50000000}; THETA=${THETA:-0.99}; C=${C:-2000000}
IPS=${IPS:-"1.0 0.9 0.8 0.7 0.6"}
SYSTEMS=${SYSTEMS:-"dporam_resize oasis_resize"}
K=${K:-8}; RATE=${RATE:-20000}; DRAIN=${DRAIN:-120}; OASIS_INFLIGHT=${OASIS_INFLIGHT:-16384}
ALPHA=${ALPHA:-0.4}; ALPHA_GROW=${ALPHA_GROW:-0.22}; LEAVES_DIV=${LEAVES_DIV:-4}; SLOTS=${SLOTS:-4096}
MEM_FRAC=${MEM_FRAC:-0.90}; OASIS_BUCKET_B=${OASIS_BUCKET_B:-650}; OASIS_KEY_B=${OASIS_KEY_B:-200}
PUSH=${PUSH:-1}; RESTART_SP=${RESTART_SP:-1}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=10 -o BatchMode=yes"}

log() { echo "### $*   $(date)" | tee -a "$F/logs/stages.log"; }
[ -x "$B" ] || { echo "build $B first"; exit 1; }
N=$(grep -cvE '^\s*(#|$)' "$NODES"); MAX_SHARDS=$((K * N))
NODE1=$(grep -vE '^\s*(#|$)' "$NODES" | head -1)
MEM=$(ssh $SSH_OPTS "ubuntu@$NODE1" "awk '/^MemTotal:/{print \$2*1024}' /proc/meminfo") || { echo "cannot read MemTotal of $NODE1"; exit 1; }
SPN=${SPN:-$(cd "$DX" && ycsb/scripts/nodes_arg.sh "$NODES")}
export NODES_FILE=$NODES

read -r G_DP G_OA <<<"$(python3 - "$MEM" "$C" "$K" "$ALPHA" "$LEAVES_DIV" "$MEM_FRAC" "$OASIS_BUCKET_B" "$OASIS_KEY_B" "$FINAL" <<'PY' | tee -a "$F/logs/stages.log" | tail -1
import sys
mem, C, K, a, ld, frac, bb, kb, final = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4]), int(sys.argv[5]), float(sys.argv[6]), float(sys.argv[7]), float(sys.argv[8]), int(sys.argv[9])
slot = 16 + 12 + 4 + 160
leaves = 1
while leaves < C // ld: leaves <<= 1
budget = frac * mem
print(f"server 1 memory {mem/2**30:.1f} GiB, budget {budget/2**30:.1f} GiB ({frac:.0%}); {K} shards of C={C:,} at start")
g_dp = g_oa = 0
for g in range(0, 8):
    lv = leaves << g; recs = int(a * K * (C << g))
    dp = K * (2 * lv - 1) * 4 * slot + recs * 8
    oa = K * (2 * lv - 1) * bb + recs * kb
    ok_dp, ok_oa = dp <= budget, oa <= budget
    print(f"   +{g} level(s): leaves 2^{lv.bit_length()-1}, max {recs:,} records   DP-ORAM {dp/2**30:5.1f} GiB {'fits' if ok_dp else 'DOES NOT FIT'}"
          f"   OasisDB ~{oa/2**30:5.1f} GiB {'fits' if ok_oa else 'DOES NOT FIT'}")
    if ok_dp: g_dp = g
    if ok_oa: g_oa = g
    if not ok_dp and not ok_oa: break
for name, g in (("DP-ORAM", g_dp), ("OasisDB", g_oa)):
    print(f"   -> {name}: grows {g} level(s), physical maximum {int(a * K * (C << g)):,} of FINAL {final:,} records")
print(g_dp, g_oa)
PY
)"
[ -n "$G_DP" ] || exit 1
grep -E "^(server 1|   )" "$F/logs/stages.log" | tail -12
G_DP=${DP_G:-$G_DP}; G_OA=${OASIS_G:-$G_OA}     # manual override (e.g. OASIS_G=1 if the measured Redis memory says L+2 will not fit)
log "1-server resizable: DP-ORAM G=$G_DP, OasisDB G=$G_OA (memory of $NODE1)"

if [ "$RATE" = 0 ]; then LOAD="--mode closed --inflight 4096"; RT=closed4096
else LOAD="--mode open --rate $RATE"; RT=r$RATE; fi
COMMON="--alpha $ALPHA --init-fill 0.5 --leaves-div $LEAVES_DIV --epoch-slots $SLOTS $LOAD
        --warmup-s 0 --duration-s 1000000 --drain-s $DRAIN --max-sweeping 32 --verify 0
        --sp-nodes $SPN --shards-per-node $K --max-shards $MAX_SHARDS --reserve-keys $FINAL"
HOOK=${HOOK-$DX/ycsb/scripts/window_hook.sh}; [ -n "$HOOK" ] && COMMON="$COMMON --window-hook $HOOK"
if [ "$PUSH" = 1 ]; then (cd "$DX" && ycsb/scripts/sp_nodes.sh push "$NODES") || exit 1; fi

for IP in $IPS; do
  trc=$F/traces/r${R0}_f${FINAL}_ip${IP}_t${THETA}.trc
  [ -s "$trc" ] || { echo "missing trace $trc (run run_insert_9node.sh for ip=$IP first)"; continue; }
  for SYS in $SYSTEMS; do
    out=$F/${SYS}_1srv_f${FINAL}_ip${IP}_${RT}
    [ -s "${out}_summary.csv" ] && { echo "skip $out (done)"; continue; }
    log "$SYS (1 server) ip=$IP $RT"
    case $SYS in
      dporam_resize)
        [ "$RESTART_SP" = 1 ] && { (cd "$DX" && ycsb/scripts/sp_nodes.sh start "$NODES") | grep -v started; sleep 1; }
        $B --trace "$trc" $COMMON --system dporam --ring 0 --sp-threads 1 --shards $K \
           --grow-max "$G_DP" --alpha-grow "$ALPHA_GROW" --stop-at-max 1 --out "$out" 2>&1 | tee "$F/logs/$(basename "$out").log" ;;
      oasis_resize)
        env VARIANT=resize RESIZE_SHARDS=$K NODES="$NODES" K=$K E0=$K MAX_SHARDS=$MAX_SHARDS G=$G_OA R0=$R0 ALPHA=$ALPHA \
            ALPHA_GROW=$ALPHA_GROW INIT_FILL=0.5 LEAVES_DIV=$LEAVES_DIV C_FULL=$C C_0=$C TRACE="$trc" RATE=$RATE \
            INFLIGHT=$OASIS_INFLIGHT DRAIN=$DRAIN DURATION=1000000 OASIS_BIN="$OASIS_BIN" PUSH_OASIS=$PUSH \
            OUT_DIR="$F" TAG="$(basename "$out")" bash "$OASIS_GROW" 2>&1 | tee "$F/logs/$(basename "$out").log" ;;
    esac
  done
done
log "done (1-server resizable) -> $F"
