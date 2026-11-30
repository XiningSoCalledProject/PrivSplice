#!/usr/bin/env bash
# Run the Snoopy sweep inside the snoopy-ycsb image.  The DeFlex directory is
# mounted at /deflex (traces in, results out); host network, so the window hook
# sees this machine's NICs.  All env vars of run_snoopy_sweep.sh are passed through.
#   ycsb/baselines/snoopy/run_in_docker.sh <results dir (relative to DeFlex)>
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); DEFLEX=$(cd "$HERE/../../.." && pwd)
ENVS=()
CPUSET=()
if [ -n "${VCPUS:-}" ]; then   # containers do not inherit taskset: pin the container itself
  CPUSET=(--cpuset-cpus "$("$HERE/../../scripts/vcpus.sh" --list "$VCPUS")")
fi
for v in TRACE_DIR RECORDS READ_PROP THETAS SUBORAMS LBS INFLIGHT EPOCH_MS CLIENT_THREADS SUBORAM_THREADS LB_THREADS WARMUP DURATION VCPUS; do
  [ -n "${!v:-}" ] && ENVS+=(-e "$v=${!v}")
done
docker run --rm --network host --ipc host -u "$(id -u):$(id -g)" -e HOME=/tmp "${CPUSET[@]}" \
  -v "$DEFLEX":/deflex -w /deflex "${ENVS[@]}" snoopy-ycsb \
  bash ycsb/baselines/snoopy/run_snoopy_sweep.sh "$@"
