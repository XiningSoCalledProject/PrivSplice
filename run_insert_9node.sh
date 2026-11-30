#!/usr/bin/env bash
# run_insert_9node.sh — growing-database (insert) YCSB on 9 EC2 instances (11/08/26).
#
#   1 x c7i.16xlarge : this machine — YCSB clients + QP (ycsb_deflex)
#   8 x c7i.4xlarge  : SP / server nodes (nodes.txt, one private IP per line)
#
# Shards: K = 8 per server, so at most MAX_SHARDS = 8 x 8 = 64.  BLOCK placement: shards 1..8
# on server 1, 9..16 on server 2, ...  A server is "activated" when its first shard is created.
#
#   deflex         start: 8 shards (server 1).  Ring ORAM, T threads/shard, async write-back.
#                  When the 8 shards are at alpha, DeFlex activates IOOs (2 shards each) on the
#                  next server (shards 9,10 then 11,12 ...), up to 64 shards.
#   dporam_repart  start: 8 subtrees (server 1).  Path ORAM, 1 thread, no async (Root ORAM paper).
#                  When N >= alpha*S*C: activate the next server (S -> S+8), stop the world, collect
#                  EVERY record at the QP, remap uniformly over all S+8 subtrees, rebuild every shard.
#   dporam_resize  start: all 64 subtrees (8 per server), C_0 = C/8.  Every shard adds a tree level
#                  (G = 3 steps, C_0 -> C) at alpha_grow; at C_max the run STOPS.
#   oasis_repart / oasis_resize   OasisDB, same two growth rules (needs the ObliSQL growing code,
#                  see the note at the bottom; skipped until $OASIS_GROW exists).
#
# Every system replays the SAME YcsbOfficialTrace (insertprop) per insert ratio and starts from
# the same R0 records with the same total capacity (8 x C = 64 x C_0).
#
# Records (see the sizing printout): R0 = 6.4M, FINAL = 100M, C = 4M per shard (alpha*C = 1.6M
# records), C_0 = 500K.  64 shards hold alpha*64*C = 102.4M, so every system reaches 64 shards
# and none hits the cap.  Path ORAM tree: 2^20 leaves (Z=4), Ring ORAM: 2^16 leaves.
#
# Run (tmux, on the QP):
#   tmux new -s ins 'bash ~/DeFlex/run_insert_9node.sh; bash'
#   SYSTEMS="deflex dporam_repart" IPS="1.0" bash ~/DeFlex/run_insert_9node.sh        (subset, resumable)
#   CALIBRATE=1 bash ~/DeFlex/run_insert_9node.sh     closed-loop 120 s per system from the start
#                                                     state -> pick RATE (~70% of the slowest)
#   FINAL=50000000 R0=3200000 bash ...                half size (C = 2M), if time is short
set -u

# ---------------------------------------------------------------- paths
DX=${DX:-$HOME/DeFlex}
B=${B:-$DX/build-ycsb/ycsb_deflex}
J=${J:-$DX/ycsb/official/ycsb-gen.jar}
NODES=${NODES:-$DX/nodes.txt}
OASIS=${OASIS:-$HOME/ObliSQL}
OASIS_GROW=${OASIS_GROW:-$DX/ycsb/baselines/oasisdb/run_oasis_grow_9node.sh}   # (11/08/26) OasisDB 9-node growth
OASIS_BIN=${OASIS_BIN:-$OASIS/bin}                     # growth-patched oramExecutor / batchManager / ycsbReplay
OASIS_INFLIGHT=${OASIS_INFLIGHT:-16384}                # closed loop only: 2 * MAX_SHARDS * R (README of ycsb_growing)
F=${F:-$HOME/ycsb_data/grow_9node}; TR=$F/traces; mkdir -p "$F" "$TR" "$F/logs"

# ---------------------------------------------------------------- experiment
R0=${R0:-6400000}; FINAL=${FINAL:-100000000}; THETA=${THETA:-0.99}
IPS=${IPS:-"1.0 0.9 0.8 0.7 0.6"}
SYSTEMS=${SYSTEMS:-"deflex dporam_resize dporam_repart oasis_resize oasis_repart"}
K=${K:-8}                       # shards per server
RATE=${RATE:-12000}             # open-loop Poisson arrivals (ops/s), same for every system; 0 = CLOSED loop
INFLIGHT=${INFLIGHT:-4096}      # closed loop only
DRAIN=${DRAIN:-120}
INIT_FILL=${INIT_FILL:-0.5}
ALPHA=${ALPHA:-0.4}; ALPHA_GROW=${ALPHA_GROW:-0.22}
LEAVES_DIV=${LEAVES_DIV:-4}
T=${T:-2}                       # DeFlex threads per shard (8 shards x 2 = 16 vCPU per c7i.4xlarge)
DX_ASYNC=${DX_ASYNC:-1}         # DeFlex async write-back
SLOTS=${SLOTS:-4096}
CALIBRATE=${CALIBRATE:-0}; CAL_S=${CAL_S:-120}
RESTART_SP=${RESTART_SP:-1}     # fresh deflex_sp_server on every node before every run
PUSH=${PUSH:-1}                 # push build-ycsb/deflex_sp_server to the nodes once at the start

log() { echo "### $*   $(date)" | tee -a "$F/logs/stages.log"; }
[ -x "$B" ] || { echo "build $B first (cmake -S ycsb -B build-ycsb && cmake --build build-ycsb -j)"; exit 1; }
[ -s "$NODES" ] || { echo "missing $NODES (8 private IPs, one per line)"; exit 1; }
N=$(grep -cvE '^\s*(#|$)' "$NODES")
MAX_SHARDS=$((K * N)); E0=$K
G=0; while [ $((E0 << G)) -lt $MAX_SHARDS ]; do G=$((G + 1)); done
[ $((E0 << G)) -eq $MAX_SHARDS ] || { echo "MAX_SHARDS=$MAX_SHARDS must be K * 2^G (N a power of two)"; exit 1; }
SPN=${SPN:-$(cd "$DX" && ycsb/scripts/nodes_arg.sh "$NODES")}   # override: SPN=127.0.0.1:7100,127.0.0.1:7101,... (local test)
export NODES_FILE=$NODES       # window_hook.sh: CPU / NIC counters of every node

# ---------------------------------------------------------------- sizing (C exactly as ycsb_deflex's capacityForShards)
python3 - "$R0" "$FINAL" "$E0" "$MAX_SHARDS" "$INIT_FILL" "$ALPHA" "$SLOTS" "$LEAVES_DIV" "$G" "$K" <<'PY' | tee -a "$F/logs/stages.log"
import math, sys
r0, final, e0, smax, f, a, q, ld, G, K = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), float(sys.argv[5]), float(sys.argv[6]), int(sys.argv[7]), int(sys.argv[8]), int(sys.argv[9]), int(sys.argv[10])
def cap(E):
    s0 = lambda c: max(2, 1 << max(0, math.ceil(math.log2(math.ceil(r0 / (f * a * c))))))
    C = math.ceil(r0 / (f * a * E))
    while s0(C) > E: C += 1
    return C
p2 = lambda x: 1 << max(1, math.ceil(math.log2(max(2, x))))
C, C0 = cap(e0), cap(smax)
top = int(a * smax * C)
print(f"sizing: R0={r0:,} FINAL={final:,}  C={C:,} (start {e0} shards)  C_0={C0:,} (resizable, {smax} shards, x2^{G} = {C0 << G:,})")
print(f"        alpha*{smax}*C = {top:,} records max; FINAL uses {final / top:.1%}; DeFlex needs FINAL <= {top - q:,}")
pl = p2(C // ld); slot = 16 + 12 + 4 + 160
print(f"        Path ORAM: 2^{pl.bit_length() - 1} leaves, {(2 * pl - 1) * 4 * slot / 2**30:.2f} GiB/shard, {K * (2 * pl - 1) * 4 * slot / 2**30:.1f} GiB per server ({K} shards)")
rl = p2(math.ceil(C / 100)); rec = a * C
print(f"        Ring ORAM: 2^{rl.bit_length() - 1} leaves, ~{((2 * rl - 1) * 296 * 8 + rec * 320) / 2**30:.2f} GiB/shard at alpha*C")
n = 0
S = e0
while S < smax and a * S * C <= final: n += 1; S += K
print(f"        DP-ORAM repartitions: {n} (S = {e0} -> {S}); DeFlex IOO activations: {max(0, (min(smax, math.ceil(final / (a * C)) + 1) - e0) // 2)}")
if final > top - q: print("ERROR: FINAL too large for 64 shards"); sys.exit(1)
if C0 << G != C: print(f"WARNING: C_0 * 2^G = {C0 << G} != C = {C} (pick R0 divisible by {f * a * smax:g})")
PY
[ "${PIPESTATUS[0]}" = 0 ] || exit 1

if [ "$CALIBRATE" = 1 ]; then LOAD="--mode closed --inflight $INFLIGHT"; RT=cal${INFLIGHT}; DUR=$CAL_S
elif [ "$RATE" = 0 ]; then LOAD="--mode closed --inflight $INFLIGHT"; RT=closed$INFLIGHT; DUR=1000000
else LOAD="--mode open --rate $RATE"; RT=r$RATE; DUR=1000000; fi
COMMON="--alpha $ALPHA --init-fill $INIT_FILL --leaves-div $LEAVES_DIV --epoch-slots $SLOTS $LOAD
        --warmup-s 0 --duration-s $DUR --drain-s $DRAIN --max-sweeping 32 --verify 0
        --sp-nodes $SPN --shards-per-node $K --max-shards $MAX_SHARDS --reserve-keys $FINAL"
HOOK=${HOOK-$DX/ycsb/scripts/window_hook.sh}   # HOOK= (empty) disables the node counters
[ -n "$HOOK" ] && COMMON="$COMMON --window-hook $HOOK"

if [ "$PUSH" = 1 ]; then (cd "$DX" && ycsb/scripts/sp_nodes.sh push "$NODES") || exit 1; fi
sp_restart() {
  (cd "$DX" && ycsb/scripts/sp_nodes.sh start "$NODES") | grep -v started || true
  sleep 1
}

for IP in $IPS; do
  INS=$((FINAL - R0))
  OPS=$(python3 -c "print(int(round($INS / $IP)))")
  RP=$(python3 -c "print(round(1 - $IP, 6))")
  trc=$TR/r${R0}_f${FINAL}_ip${IP}_t${THETA}.trc
  if [ ! -s "$trc" ]; then
    log "trace R0=$R0 ops=$OPS insertprop=$IP readprop=$RP"
    java -Xmx24g -cp "$J" YcsbOfficialTrace "$R0" "$OPS" "$RP" zipfian "$THETA" "$trc.tmp" "$IP" && mv "$trc.tmp" "$trc" || exit 1
  fi
  for SYS in $SYSTEMS; do
    out=$F/${SYS}_f${FINAL}_ip${IP}_${RT}
    [ -s "${out}_summary.csv" ] && { echo "skip $out (done)"; continue; }
    case $SYS in
      deflex)        X="--system deflex --ring 1 --sp-threads $T --async-flush $DX_ASYNC --grow-max 0 --shards $E0" ;;
      dporam_repart) X="--system dporam --ring 0 --sp-threads 1 --grow-max 0 --shards $E0 --repart-add $K" ;;
      dporam_resize) X="--system dporam --ring 0 --sp-threads 1 --grow-max $G --alpha-grow $ALPHA_GROW --stop-at-max 1 --shards $MAX_SHARDS" ;;
      oasis_resize|oasis_repart)
        if [ ! -x "$OASIS_GROW" ]; then echo "skip $SYS: $OASIS_GROW not there yet (OasisDB multi-node growing code)"; continue; fi
        log "$SYS ip=$IP $RT"
        [ $SYS = oasis_resize ] && V="VARIANT=resize" || V="VARIANT=repartition"
        ORATE=$RATE; [ "$CALIBRATE" = 1 ] && ORATE=0
        env $V NODES="$NODES" K=$K E0=$E0 MAX_SHARDS=$MAX_SHARDS G=$G R0=$R0 ALPHA=$ALPHA ALPHA_GROW=$ALPHA_GROW \
            INIT_FILL=$INIT_FILL LEAVES_DIV=$LEAVES_DIV TRACE="$trc" RATE=$ORATE INFLIGHT=$OASIS_INFLIGHT DRAIN=$DRAIN \
            DURATION=$DUR OASIS_BIN="$OASIS_BIN" PUSH_OASIS=$PUSH OUT_DIR="$F" TAG="$(basename "$out")" \
            bash "$OASIS_GROW" 2>&1 | tee "$F/logs/$(basename "$out").log"
        continue ;;
      *) echo "unknown system $SYS"; continue ;;
    esac
    [ "$RESTART_SP" = 1 ] && sp_restart
    log "$SYS ip=$IP $RT"
    $B --trace "$trc" $COMMON $X --out "$out" 2>&1 | tee "$F/logs/$(basename "$out").log"
  done
  [ "$CALIBRATE" = 1 ] && break          # calibration: one trace is enough
done
python3 - "$F" <<'PY'
import csv, glob, os, sys
d = sys.argv[1]; rows = []
for p in sorted(glob.glob(f"{d}/*_summary.csv")):
    if p.endswith("all_summary.csv"): continue
    for r in csv.DictReader(open(p)): r["run"] = os.path.basename(p)[:-12]; rows.append(r)
if rows:
    keys = ["run"] + [k for k in rows[0] if k != "run"]
    with open(f"{d}/all_summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, keys, extrasaction="ignore"); w.writeheader(); w.writerows(rows)
    print(f"wrote {d}/all_summary.csv ({len(rows)} runs)")
    f = lambda r, *ks: next((r[k] for k in ks if r.get(k) not in (None, "")), "0")
    for r in rows:   # ycsb_deflex and OasisDB (ycsbReplay grow) summaries use slightly different columns
        print(f"  {r['run']:<45} {float(f(r, 'throughput_ops_s')):>9.0f} ops/s  p99 {float(f(r, 'lat_p99_ms')):>9.1f} ms  "
              f"shards {f(r, 'final_shards'):>3}  keys {int(float(f(r, 'final_keys', 'end_records'))):>11,}  "
              f"run {float(f(r, 'run_s', 'window_s')):>8.0f} s")
PY
log "done -> $F"
# OasisDB: the 1-node growing driver lives in ObliSQL (scripts/ycsb_growing/run_growing.sh + the
# patched Batcher / Executor).  The 9-node version ($OASIS_GROW) gets the env above: NODES, K, E0,
# MAX_SHARDS, G, R0, ALPHA, ALPHA_GROW, INIT_FILL, LEAVES_DIV, TRACE, RATE, INFLIGHT, DRAIN, OUT_DIR, TAG.
