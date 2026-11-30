#!/usr/bin/env bash
# run_insert_suite.sh — growing-DB (insert) runs on ONE machine, OPEN loop, five systems,
# every system replays the SAME YcsbOfficialTrace (insertprop) trace:
#
#   deflex_ioo     DeFlex, Ring ORAM, T threads/shard, IOO activation only (G = 0)
#   (DP-ORAM is fixed to the Root ORAM paper: Path ORAM, path write-back inside each access, no proxy,
#    no async write-back — Root ORAM's privacy analysis covers only that; no extra flags are passed to it.)
#   dporam_resize  DP-ORAM, Path ORAM, 1 thread/shard: G vertical steps at alpha_grow*S*C_t,
#                  run stops at C_max (--stop-at-max 1)
#   dporam_repart  DP-ORAM: stop-the-world repartition S -> 2S at alpha*S*C
#   oasis_resize   OasisDB-1: all shards add a level (same trigger as dporam_resize)
#   oasis_repart   OasisDB-2: shards double + random remap, stop the world (same trigger as dporam_repart)
#
# OasisDB is matched to DP-ORAM: same initial shards E, same tree (leaves = nextPow2(C/leaves_div),
# Z = 4), trigger on the TOTAL record count at the same N (ALPHA_OASIS = alpha * C / leaves).
#
# Run:  tmux new -s grow 'bash ~/DeFlex/run_insert_suite.sh; bash'
#       SYSTEMS="deflex_ioo oasis_repart" IPS="0.9" bash ~/DeFlex/run_insert_suite.sh   (subset; resumable)
set -u

# ---------------------------------------------------------------- paths
DX=${DX:-$HOME/DeFlex}
B=${B:-$DX/build-ycsb/ycsb_deflex}
J=${J:-$DX/ycsb/official/ycsb-gen.jar}
OASIS=${OASIS:-$HOME/ObliSQL}                 # patched OasisDB, binaries in $OASIS/bin
F=${F:-$HOME/ycsb_data/grow_open_1node}; TR=$F/traces; mkdir -p "$F" "$TR" "$F/logs"

# ---------------------------------------------------------------- experiment
R0=${R0:-1000000}; FINAL=${FINAL:-16000000}; THETA=${THETA:-0.99}
IPS=${IPS:-"1.0 0.9 0.8 0.7 0.6"}
SYSTEMS=${SYSTEMS:-"deflex_ioo dporam_resize dporam_repart oasis_resize oasis_repart"}
RATE=${RATE:-12000}            # open-loop Poisson arrivals (ops/s), same for every system; 0 = CLOSED loop
INFLIGHT=${INFLIGHT:-4096}     # closed loop: outstanding requests, same for every system
DRAIN=${DRAIN:-120}            # s to finish the requests that already arrived
E=${E:-4}; G=${G:-3}           # initial shards; vertical steps (C_max = C_0 * 2^G)
INIT_FILL=${INIT_FILL:-0.5}
ALPHA=${ALPHA:-0.4}; ALPHA_GROW=${ALPHA_GROW:-0.22}
LEAVES_DIV=${LEAVES_DIV:-4}
T=${T:-2}                      # DeFlex threads per shard
SLOTS=${SLOTS:-4096}
OASIS_R=${OASIS_R:-50}         # Batcher -R  (use the value of your static OasisDB runs)
OASIS_BR=${OASIS_BR:-10}       # Executor -br
OASIS_MAX_OUT=${OASIS_MAX_OUT:-65536}
DX_EXTRA=${DX_EXTRA:-}         # extra flags for deflex_ioo only, e.g. "--async-flush 1 --sp-threads 4"
DX_TAG=${DX_TAG:-}             # suffix for deflex_ioo output names when DX_EXTRA is set, e.g. "_af1_t4"

log() { echo "### $*   $(date)" | tee -a "$F/logs/stages.log"; }
[ -x "$B" ] || { echo "build $B first (cmake -S ycsb -B build-ycsb && cmake --build build-ycsb -j)"; exit 1; }

# C exactly as ycsb_deflex's capacityForShards(); leaves as DpOramStore::load()
read -r C L0 ALPHA_OASIS_RESIZE ALPHA_OASIS_REPART <<<"$(python3 - <<PY
import math
r,E,f,a,ag,ld=$R0,$E,$INIT_FILL,$ALPHA,$ALPHA_GROW,$LEAVES_DIV
s0=lambda c: max(2,1<<max(0,math.ceil(math.log2(math.ceil(r/(f*a*c))))))
C=math.ceil(r/(f*a*E))
while s0(C)>E: C+=1
leaves=1
while leaves<max(2,C//ld): leaves<<=1
print(C, leaves.bit_length()-1, round(ag*C/leaves,6), round(a*C/leaves,6))
PY
)"
MAXL=$((L0 + G)); MAX_SHARDS=$((E << (G + 1)))
log "C=$C per shard, L0=$L0 (2^$L0 leaves), OasisDB alpha resize=$ALPHA_OASIS_RESIZE repart=$ALPHA_OASIS_REPART, MAXL=$MAXL, MAX_SHARDS=$MAX_SHARDS"

if [ "$RATE" = 0 ]; then LOAD="--mode closed --inflight $INFLIGHT"; RT=closed$INFLIGHT
else LOAD="--mode open --rate $RATE"; RT=r$RATE; fi
COMMON="--shards $E --alpha $ALPHA --init-fill $INIT_FILL --leaves-div $LEAVES_DIV --epoch-slots $SLOTS
        $LOAD --warmup-s 0 --duration-s 1000000 --drain-s $DRAIN --max-sweeping 32 --verify 0"

for IP in $IPS; do
  INS=$((FINAL - R0))
  OPS=$(python3 -c "print(int(round($INS / $IP)))")
  RP=$(python3 -c "print(round(1 - $IP, 6))")
  trc=$TR/r${R0}_ip${IP}_t${THETA}.trc
  if [ ! -s "$trc" ]; then
    log "trace R0=$R0 ops=$OPS insertprop=$IP readprop=$RP"
    java -Xmx16g -cp "$J" YcsbOfficialTrace "$R0" "$OPS" "$RP" zipfian "$THETA" "$trc.tmp" "$IP" && mv "$trc.tmp" "$trc" || exit 1
  fi
  for SYS in $SYSTEMS; do
    out=$F/${SYS}_ip${IP}_${RT}
    [ "$SYS" = deflex_ioo ] && out=$F/${SYS}${DX_TAG}_ip${IP}_${RT}
    [ -s "${out}_summary.csv" ] && { echo "skip $out (done)"; continue; }
    log "$SYS ip=$IP $RT"
    case $SYS in
      deflex_ioo)    X="--system deflex --ring 1 --sp-threads $T --grow-max 0 $DX_EXTRA" ;;
      dporam_resize) X="--system dporam --ring 0 --sp-threads 1 --grow-max $G --alpha-grow $ALPHA_GROW --stop-at-max 1" ;;
      dporam_repart) X="--system dporam --ring 0 --sp-threads 1 --grow-max 0" ;;
      oasis_resize|oasis_repart)
        if [ $SYS = oasis_resize ]; then V="VARIANT=resize MAXL=$MAXL ALPHA=$ALPHA_OASIS_RESIZE STOP_ALPHA=$ALPHA_OASIS_REPART"
        else V="VARIANT=repartition MAX_SHARDS=$MAX_SHARDS ALPHA=$ALPHA_OASIS_REPART REBUILD=bulk"; fi
        ( cd "$OASIS/scripts/ycsb_growing" && env $V BIN="$OASIS/bin" SHARDS=$E L0=$L0 Z=4 TRIGGER=total \
            R=$OASIS_R BR=$OASIS_BR TRACE="$trc" RATE=$RATE INFLIGHT=$INFLIGHT ARRIVAL=poisson DRAIN=$DRAIN MAX_OUT=$OASIS_MAX_OUT \
            DURATION=1000000 OUT_DIR="$F" TAG="$(basename "$out")" LOGS="$F/logs/$(basename "$out")" ./run_growing.sh ) \
          2>&1 | tee "$F/logs/$(basename "$out").log" | grep --line-buffered -E "\] t=.*0\.[0-9]s|growth|PAUSED|preload|exhausted|\] [0-9.]+ s \(|open loop|ERROR|panic"
        continue ;;
      *) echo "unknown system $SYS"; continue ;;
    esac
    $B --trace "$trc" $COMMON $X --out "$out" 2>&1 | tee "$F/logs/$(basename "$out").log"   # progress every 5 s
  done
done
log "done -> $F"
