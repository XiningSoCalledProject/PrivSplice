#!/usr/bin/env bash
# Run a command on N vCPUs of this machine, as on an EC2 instance with N vCPUs:
# N/2 physical cores with BOTH hyper-threads each (EC2 vCPU = hyper-thread).
# Every child process (Redis, executors, SP servers, ...) inherits the set; Go
# and DeFlex's thread pools size themselves to it.  Exports VCPUS=N for the tags.
#   ycsb/scripts/vcpus.sh 16 ycsb/scripts/run_deflex_sweep.sh build-ycsb results_v16
#   ycsb/scripts/vcpus.sh --list 16          (print the CPU list only)
set -euo pipefail
LIST_ONLY=0; [ "${1:-}" = --list ] && { LIST_ONLY=1; shift; }
N=${1:?number of vCPUs}; shift
declare -A seen=(); cpus=()
SYSCPU=${SYSCPU:-/sys/devices/system/cpu}
for f in $(ls "$SYSCPU"/cpu[0-9]*/topology/thread_siblings_list | sort -V); do
  sib=$(cat "$f"); [ -n "${seen[$sib]:-}" ] && continue; seen[$sib]=1
  IFS=',' read -ra parts <<< "${sib//-/,}"        # "0,32" or "0-1"
  for c in "${parts[@]}"; do [ ${#cpus[@]} -lt "$N" ] && cpus+=("$c"); done
  [ ${#cpus[@]} -ge "$N" ] && break
done
[ ${#cpus[@]} -lt "$N" ] && { echo "only ${#cpus[@]} CPUs available, asked for $N" >&2; exit 2; }
LIST=$(IFS=,; echo "${cpus[*]}")
[ $LIST_ONLY = 1 ] && { echo "$LIST"; exit 0; }
echo "[vcpus] $N vCPUs: $LIST" >&2
export VCPUS=$N
exec taskset -c "$LIST" "$@"
