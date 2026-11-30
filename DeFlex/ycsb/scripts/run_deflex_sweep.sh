#!/usr/bin/env bash
# θ × E sweep of ycsb_deflex (phase A: 2 machines; phase C: 1 front + 8 SP nodes).
#
#   ycsb/scripts/run_deflex_sweep.sh <build dir> <results dir> [nodes.txt]
#
# nodes.txt = SP machines (private IPs).  Omit it to run every shard in this
# process (single-machine smoke test).  Start the SP servers first:
#   ycsb/scripts/sp_nodes.sh push nodes.txt && ycsb/scripts/sp_nodes.sh start nodes.txt
# They drop all state when a run disconnects, so one start serves the whole sweep.
#
# env (space-separated lists):
#   THETAS="0 0.8 0.9 0.99"   SHARDS="8 16 32 64"   INFLIGHT="1024 4096 16384"
#   SEEDS="42"  RECORDS=1000000  VALUE=160  READ_PROP=0.5  DEDUP=1
#   WARMUP=10  DURATION=30  EPOCH_MS=0  EXTRA="<more ycsb_deflex flags>"
#   TAG_SUFFIX=<s>   appended to every run tag (e.g. tcp4 for runs over local SP servers)
#   EPOCH_SLOTS=<n>  fixed public epoch size Q (tag gets _Q<n>).  Default: Q = inflight, so every
#     outstanding request fits one epoch -- then dedup only turns slots into dummies and adds no
#     capacity.  With inflight > Q requests queue, and dedup lets more of them into each epoch.
#   YCSB_JAR=ycsb/official/ycsb-gen.jar (default if it exists): requests come from the
#     OFFICIAL YCSB generators, one trace per theta in <results>/traces (made once, replayed
#     by every system); TRACE_OPS=30000000 requests per trace.  TRACE_DIR=<dir> reuses the
#     traces of an earlier run (default <results>/traces).  YCSB_JAR= (empty) uses YcsbGen.h.
#   SYSTEM=deflex | dporam   (11/05/26) dporam = DP-ORAM (Root ORAM) baseline on the same shards /
#     SP servers / traces; tags get the prefix dporam_.  DP_WRITEBACK=1 DP_PAD=1.
# Output: <results>/<tag>_{summary,summary_full,epochs,nodes}.csv, all_summary.csv
set -euo pipefail
B=${1:?build dir}; R=${2:?results dir}; NODES=${3:-}
HERE=$(cd "$(dirname "$0")" && pwd)
THETAS=${THETAS:-"0 0.8 0.9 0.99"}; SHARDS=${SHARDS:-"8 16 32 64"}; INFLIGHT=${INFLIGHT:-"1024 4096 16384"}
SEEDS=${SEEDS:-42}; RECORDS=${RECORDS:-1000000}; VALUE=${VALUE:-160}; READ_PROP=${READ_PROP:-0.5}; DEDUP=${DEDUP:-1}
WARMUP=${WARMUP:-10}; DURATION=${DURATION:-30}; EPOCH_MS=${EPOCH_MS:-0}; EXTRA=${EXTRA:-}
SYSTEM=${SYSTEM:-deflex}; DP_WRITEBACK=${DP_WRITEBACK:-1}; DP_PAD=${DP_PAD:-1}
SYSARGS="--system $SYSTEM"; [ "$SYSTEM" = dporam ] && SYSARGS+=" --dp-writeback $DP_WRITEBACK --dp-pad $DP_PAD"
mkdir -p "$R"
DEFJAR="$(dirname "$HERE")/official/ycsb-gen.jar"
YCSB_JAR=${YCSB_JAR-$([ -f "$DEFJAR" ] && echo "$DEFJAR")}; TRACE_OPS=${TRACE_OPS:-30000000}
TRACE_DIR=${TRACE_DIR:-$R/traces}   # point at an earlier run's traces to replay the SAME requests
if [ -n "$YCSB_JAR" ]; then   # pre-flight: the jar must load with this Java (a usage message is fine)
  JOUT=$(java -cp "$YCSB_JAR" YcsbOfficialTrace 2>&1 || true)
  if ! grep -q "usage: YcsbOfficialTrace" <<<"$JOUT"; then
    grep -v JAVA_TOOL_OPTIONS <<<"$JOUT" | head -3 >&2
    echo "ERROR: $YCSB_JAR does not run with this Java ($(java -version 2>&1 | grep -v JAVA_TOOL_OPTIONS | head -1))." >&2
    echo "  Fix: git clone --depth 1 https://github.com/brianfrankcooper/YCSB.git ~/YCSB && ycsb/official/build.sh ~/YCSB" >&2
    exit 3
  fi
fi
trace_for() {   # official YCSB trace for theta $1 (made once)
  local th=$1 f="$TRACE_DIR/r${RECORDS}_rp${READ_PROP}_t$1.trc"
  mkdir -p "$TRACE_DIR"
  if [ ! -f "$f" ]; then
    local d=zipfian; [ "$th" = "0" ] && d=uniform
    if ! java -cp "$YCSB_JAR" YcsbOfficialTrace "$RECORDS" "$TRACE_OPS" "$READ_PROP" $d "$th" "$f.tmp" >&2 || [ ! -s "$f.tmp" ]; then
      rm -f "$f.tmp"
      echo "ERROR: could not make the YCSB trace for theta=$th (see above). Stopping." >&2
      echo "  If it is a Java version error: ycsb/official/build.sh <YCSB checkout>  (rebuilds the jar with this machine's javac)" >&2
      exit 3
    fi
    mv "$f.tmp" "$f"
  fi
  echo "$f"
}
SPN=""
if [ -n "$NODES" ]; then
  SPN="--sp-nodes $("$HERE/nodes_arg.sh" "$NODES")"
  export NODES_FILE=$(cd "$(dirname "$NODES")" && pwd)/$(basename "$NODES")
  # (10/31/26) pre-flight: every SP node must return real counters, else the cluster CPU/NIC
  # columns are silently wrong (node_counters.sh writes "? 0 0 0 0" when ssh fails)
  "$HERE/node_counters.sh" "$NODES_FILE" | awk '$2=="?" || $3==0 {bad=1; print "  counters FAILED for " $1} END {exit bad}' \
    || { echo "node_counters.sh cannot read every SP node (ssh -A agent forwarding? BatchMode?)" >&2; exit 2; }
fi
export DEPART_NET_RTT_MS=${DEPART_NET_RTT_MS:-0} DEPART_NET_BW_MBPS=${DEPART_NET_BW_MBPS:-0}
for seed in $SEEDS; do for th in $THETAS; do for E in $SHARDS; do for K in $INFLIGHT; do
  Q=${EPOCH_SLOTS:-$K}
  tag="t${th}_E${E}_K${K}_d${DEDUP}_s${seed}"; [ "$SYSTEM" != deflex ] && tag="${SYSTEM}_${tag}"; [ "$SYSTEM" = dporam ] && [ "$DP_WRITEBACK" != 1 ] && tag="${tag}_w${DP_WRITEBACK}"; [ -n "${EPOCH_SLOTS:-}" ] && tag="${tag}_Q${Q}"; [ -n "$YCSB_JAR" ] && tag="${tag}_off"
  [ -n "${TAG_SUFFIX:-}" ] && tag="${tag}_${TAG_SUFFIX}"; [ -n "${VCPUS:-}" ] && tag="${tag}_vcpu${VCPUS}"
  [ -f "$R/${tag}_summary.csv" ] && { echo "skip $tag (done)"; continue; }
  echo "=== $tag  $(date +%T)"
  if [ -n "$YCSB_JAR" ]; then TR=$(trace_for "$th") || exit 3; DIST="--trace $TR"
  elif [ "$th" = "0" ]; then DIST="--dist uniform"; else DIST="--dist zipfian --theta $th"; fi
  "$B/ycsb_deflex" $SYSARGS --records "$RECORDS" --value-bytes "$VALUE" $DIST --read-prop "$READ_PROP" --seed "$seed" \
      --shards "$E" --mode closed --inflight "$K" --epoch-slots "$Q" --epoch-ms "$EPOCH_MS" --dedup "$DEDUP" \
      --warmup-s "$WARMUP" --duration-s "$DURATION" --out "$R/$tag" \
      --window-hook "$HERE/window_hook.sh" $SPN $EXTRA > "$R/$tag.log" 2>&1 \
    || { echo "  FAILED (see $R/$tag.log)"; tail -3 "$R/$tag.log"; continue; }
  grep -E "^\[ycsb\] (window|per)" "$R/$tag.log" | sed 's/^/  /'
  python3 "$HERE/nodes_summary.py" "$R/$tag" | sed 's/^/  /'
done; done; done; done
# one table for plotting
python3 "$HERE/merge_summaries.py" "$R"
