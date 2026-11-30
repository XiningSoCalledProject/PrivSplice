#!/usr/bin/env bash
# One snapshot of CPU and NIC counters on this machine and on every node in a
# list, printed as "host busy_jiffies total_jiffies rx_bytes tx_bytes" lines.
# System-agnostic: use it around a run of DeFlex, Snoopy or OasisDB alike.
#   node_counters.sh <nodes.txt|-> [outfile]      (- = this machine only)
# env: SSH_USER=ubuntu SSH_OPTS=...
set -euo pipefail
LIST=${1:?nodes.txt or -}; OUTF=${2:-/dev/stdout}
SSH_USER=${SSH_USER:-ubuntu}
SSH_OPTS=${SSH_OPTS:-"-o StrictHostKeyChecking=no -o ConnectTimeout=10 -o BatchMode=yes"}
SNAP='read -r _ u n s i w q sq st _ < /proc/stat; busy=$((u+n+s+q+sq+st)); tot=$((busy+i+w));
      awk -v b=$busy -v t=$tot -v h="$(hostname)" '"'"'NR>2 {sub(/:/, " "); if ($1 != "lo") {rx+=$2; tx+=$10}} END {printf "%s %s %s %.0f %.0f\n", h, b, t, rx, tx}'"'"' /proc/net/dev'
# (10/31/26) split on the first ":" then whitespace: a 7+ char interface name (enp39s0) has no
# leading space in /proc/net/dev, so the old -F"[: ]+" read rx/tx PACKETS instead of bytes there
{
  echo "local $(bash -c "$SNAP")" &
  if [ "$LIST" != "-" ]; then
    while read -r h; do
      [[ -z "$h" || "$h" =~ ^# ]] && continue
      # (10/31/26) send the snapshot on stdin: inside "bash -c '$SNAP'" the awk program's own
      # single quotes ended the outer quoting, so every remote node silently came back "? 0 0 0 0"
      ( echo "$h $(ssh $SSH_OPTS "$SSH_USER@$h" bash -s <<<"$SNAP" 2>/dev/null || echo "? 0 0 0 0")" ) &
    done < "$LIST"
  fi
  wait
} > "$OUTF"
