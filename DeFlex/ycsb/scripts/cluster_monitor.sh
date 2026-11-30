#!/usr/bin/env bash
# cluster_monitor.sh — CPU / memory of the QP and every server node, every INTERVAL s (11/08/26).
# System-agnostic: runs NEXT TO the experiments (its own tmux window), so it covers DeFlex,
# DP-ORAM and OasisDB alike without touching their scripts.  Stop it with Ctrl+C.
#
#   ycsb/scripts/cluster_monitor.sh nodes.txt ~/ycsb_data/monitor.csv [interval_s=5]
#
# One row per machine per sample (appended, so a restart keeps the earlier rows):
#   ts,host,busy_jiffies,total_jiffies,ncpu,mem_used_mb,mem_total_mb,
#   rss_sp_mb (deflex_sp_server), rss_oram_exec_mb (oramExecutor), rss_redis_mb (redis-server),
#   rss_qp_mb (ycsb_deflex + batchManager + ycsbReplay)
# host = "qp" for this machine.  CPU % = delta busy / delta total (whole machine, all cores).
# ycsb/scripts/run_resources.py turns it into per-run numbers using stages.log.
set -uo pipefail
LIST=${1:?nodes.txt}; OUT=${2:?out.csv}; IV=${3:-5}
SSH_USER=${SSH_USER:-ubuntu}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=5 -o BatchMode=yes"}
mapfile -t HOSTS < <(grep -vE '^\s*(#|$)' "$LIST")
SNAP='read -r _ u n s i w q sq st _ < /proc/stat; busy=$((u+n+s+q+sq+st)); tot=$((busy+i+w))
mt=$(awk "/^MemTotal:/{print int(\$2/1024)}" /proc/meminfo); ma=$(awk "/^MemAvailable:/{print int(\$2/1024)}" /proc/meminfo)
ps -e -o comm=,rss= | awk -v b=$busy -v t=$tot -v nc=$(nproc) -v mt=$mt -v ma=$ma '"'"'
  $1=="deflex_sp_serve"||$1=="deflex_sp_server"{sp+=$2} $1=="oramExecutor"{ex+=$2} $1=="redis-server"{rd+=$2}
  $1=="ycsb_deflex"||$1=="batchManager"||$1=="ycsbReplay"{qp+=$2}
  END{printf "%s,%s,%s,%d,%d,%.0f,%.0f,%.0f,%.0f\n", b, t, nc, mt-ma, mt, sp/1024, ex/1024, rd/1024, qp/1024}'"'"
[ -s "$OUT" ] || echo "ts,host,busy_jiffies,total_jiffies,ncpu,mem_used_mb,mem_total_mb,rss_sp_mb,rss_oram_exec_mb,rss_redis_mb,rss_qp_mb" > "$OUT"
echo "monitoring qp + ${#HOSTS[@]} nodes every ${IV}s -> $OUT (Ctrl+C to stop)"
while :; do
  ts=$(date +%s)
  {
    echo "$ts,qp,$(bash -c "$SNAP")" &
    for h in "${HOSTS[@]}"; do
      ( r=$(ssh $SSH_OPTS "$SSH_USER@$h" bash -s <<<"$SNAP" 2>/dev/null) && echo "$ts,$h,$r" ) &
    done
    wait
  } >> "$OUT"
  sleep "$IV"
done
