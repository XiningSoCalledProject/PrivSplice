#!/usr/bin/env bash
# run_eps_both.sh — DeFlex ε_Root sensitivity on YCSB-A, multi-instance AND single-instance (11/10/26).
#
# ε_Root only changes where a record is re-placed after an access (stay probability r/(r+|V|-1),
# r = e^{ε/2}), i.e. how many background (eviction) writes DeFlex does.  For every ε we measure
#   closed loop : max throughput, CPU / bytes per request, eviction writes real / dummy, eviction time
#   open loop   : latency at the same offered load for every ε
#
#   (1) 9 instances : QP on this machine, shards on the 8 SP machines of nodes.txt  -> ~/ycsb_data/eps_9node
#   (2) 1 instance  : QP + 8 local SP processes on this machine                       -> ~/ycsb_data/eps_1node
#
#   tmux new -s eps
#   bash ~/DeFlex/run_eps_both.sh 2>&1 | tee ~/ycsb_data/eps.log
#
# env: EPS="0 0.5 1 1.5 2"  REPS=3  PARTS="9node 1node"
#      SHARDS_9="32 64"  RATE_9=80000      SHARDS_1="8 64"  RATE_1=50000
# Finished runs are skipped, so the script can simply be started again after an interruption.
set -u
DX=${DX:-$HOME/DeFlex}; cd "$DX" || exit 1
B=${B:-build-ycsb}; NODES=${NODES:-$DX/nodes.txt}
export TRACE_DIR=${TRACE_DIR:-$HOME/ycsb_data/traces}
export EPS=${EPS:-"0 0.5 1 1.5 2"} REPS=${REPS:-3} THETAS=${THETAS:-"0 0.99"}
export INFLIGHT=${INFLIGHT:-8192} EPOCH_SLOTS=${EPOCH_SLOTS:-4096} RECORDS=${RECORDS:-1000000}
PARTS=${PARTS:-"9node 1node"}
SHARDS_9=${SHARDS_9:-"32 64"}; RATE_9=${RATE_9:-80000}
SHARDS_1=${SHARDS_1:-"8 64"};  RATE_1=${RATE_1:-50000}
[ -x "$B/ycsb_deflex" ] || { echo "build $B/ycsb_deflex first"; exit 1; }

for P in $PARTS; do
  case $P in
    9node)
      echo "######## (1) multi-instance: 8 SP machines   $(date)"
      ycsb/scripts/sp_nodes.sh start "$NODES" | grep -v started; sleep 2
      NODES="$NODES" SHARDS="$SHARDS_9" OPEN_RATES="$RATE_9" \
        ycsb/scripts/run_eps_sweep.sh "$B" "$HOME/ycsb_data/eps_9node" ;;
    1node)
      echo "######## (2) single instance: 8 local SP processes   $(date)"
      LOCAL_SP=8 SHARDS="$SHARDS_1" OPEN_RATES="$RATE_1" \
        ycsb/scripts/run_eps_sweep.sh "$B" "$HOME/ycsb_data/eps_1node" ;;
  esac
done
echo "######## done   $(date)"
for P in $PARTS; do echo "  ~/ycsb_data/eps_$P/all_summary.csv  ~/ycsb_data/eps_$P/eps_table.csv"; done
