#!/usr/bin/env bash
# Growing-database YCSB run on ONE machine (11/05/26).
#
# Start with R0 records, insert until the database holds FINAL records (default 1M -> 16M),
# insert ratio IP = 1.0 0.9 0.8 0.7 0.6 (the rest are reads), zipfian theta 0.99, 160 B values.
# Every system sees the same official-YCSB trace (YcsbOfficialTrace with insertprop).
#
#   deflex         Ring ORAM, intra-shard threads T; two-phase growth: G vertical steps
#                  (all shards + one level, settling e_x evictions / window, release),
#                  then IOO activation + VRO merge with snapshot sweep
#   deflex_ioo     ablation: IOOs only (no vertical growth, G = 0)
#   dporam_resize  DP-ORAM, Path ORAM, 1 thread/shard: G vertical steps (resizable tree
#                  ORAM, immediate); at C_max the run STOPS (no repartitioning)
#   dporam_repart  DP-ORAM: stop-the-world repartition only (G = 0)
#   (OasisDB: separate script, same traces)
#
# Growth is triggered by the total record count (never by occupancy) in every system.
# Output per run: <out>_summary.csv, <out>_timeline.csv (per second: completed, inserts,
# latency p50/p99/max, shards, keys, grow step, capacity, longest epoch, CPU seconds).
#
# Memory (c7i.16xlarge, 128 GB): FINAL=16M is fine; DP-ORAM keeps every Path ORAM slot in
# memory and needs ~40 GB during its last repartition.  FINAL=32M needs ~2x that.
#
# Run:  tmux new -s grow 'bash ~/DeFlex/ycsb/scripts/run_grow_1node.sh; bash'
#       SYSTEMS="deflex dporam_resize" IPS="1.0 0.6" bash ...   runs a subset (resumable).
set -u
cd ~/DeFlex
R0=${R0:-1000000}; FINAL=${FINAL:-16000000}; THETA=${THETA:-0.99}
IPS=${IPS:-"1.0 0.9 0.8 0.7 0.6"}
SYSTEMS=${SYSTEMS:-"deflex_ioo dporam_resize dporam_repart"}
E=${E:-4}                       # initial shards / subtrees
G=${G:-2}                       # DP-ORAM resizable: vertical steps until C_max = C_0 * 2^G; with the defaults
                                # it stops at alpha*E*C_max = 8M of 16M records (G=3 would reach 16M)
INIT_FILL=${INIT_FILL:-0.5}     # initial load = INIT_FILL * alpha of C_0
ALPHA=${ALPHA:-0.4}; ALPHA_GROW=${ALPHA_GROW:-0.22}
SETTLE_EX=${SETTLE_EX:-1536}    # settling evictions per eviction window (see catch-ups in the log)
T=${T:-2}                       # DeFlex threads per shard
SLOTS=${SLOTS:-4096}; INFLIGHT=${INFLIGHT:-4096}
B=build-ycsb/ycsb_deflex
J=ycsb/official/ycsb-gen.jar
F=~/ycsb_data/grow_1node; TR=$F/traces; mkdir -p "$F" "$TR" "$F/logs"
log() { echo "### $*   $(date)" | tee -a "$F/logs/stages.log"; }

[ -x "$B" ] || { echo "build $B first (cmake --build build-ycsb -j)"; exit 1; }
COMMON="--shards $E --alpha $ALPHA --init-fill $INIT_FILL --epoch-slots $SLOTS --mode closed --inflight $INFLIGHT
        --warmup-s 1 --duration-s 1000000 --max-sweeping 32 --verify 0"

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
    out=$F/${SYS}_ip${IP}
    [ -s "${out}_summary.csv" ] && { echo "skip $out (done)"; continue; }
    case $SYS in
      deflex)        X="--system deflex --ring 1 --sp-threads $T --grow-max $G --alpha-grow $ALPHA_GROW --settle-ex $SETTLE_EX" ;;
      deflex_ioo)    X="--system deflex --ring 1 --sp-threads $T --grow-max 0" ;;
      dporam_resize) X="--system dporam --ring 0 --sp-threads 1 --grow-max $G --alpha-grow $ALPHA_GROW --stop-at-max 1" ;;
      dporam_repart) X="--system dporam --ring 0 --sp-threads 1 --grow-max 0" ;;
      *) echo "unknown system $SYS"; continue ;;
    esac
    log "$SYS ip=$IP"
    $B --trace "$trc" $COMMON $X --out "$out" 2>&1 | grep --line-buffered -vE "^\[ycsb\] t=[0-9.]+s epochs" | tee "$F/logs/${SYS}_ip${IP}.log"
  done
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
PY
log "done"
