#!/usr/bin/env bash
# N deflex_sp_server processes on THIS machine (ports BASE..BASE+N-1), so a
# one-machine DeFlex run pays real TCP + serialization between QP and SPs,
# like OasisDB's Batcher -> Executor gRPC.  Prints the --sp-nodes argument.
#   ycsb/scripts/local_sp.sh start 4 [build-ycsb]   -> 127.0.0.1:7100,...,127.0.0.1:7103
#   ycsb/scripts/local_sp.sh stop
# They inherit this shell's CPU set (start them under vcpus.sh for the vCPU experiment).
set -euo pipefail
CMD=${1:?start|stop}; BASE=${PORT_BASE:-7100}
if [ "$CMD" = stop ]; then pkill -x deflex_sp_serve 2>/dev/null || true; exit 0; fi
N=${2:?number of SP servers}; B=${3:-build-ycsb}
pkill -x deflex_sp_serve 2>/dev/null || true; sleep 0.3
ARG=""
for i in $(seq 0 $((N - 1))); do
  nohup "$B/deflex_sp_server" --port $((BASE + i)) > "/tmp/deflex_sp_$i.log" 2>&1 < /dev/null &
  ARG+="${ARG:+,}127.0.0.1:$((BASE + i))"
done
for i in $(seq 0 $((N - 1))); do
  for _ in $(seq 100); do (exec 3<>"/dev/tcp/127.0.0.1/$((BASE + i))") 2>/dev/null && break; sleep 0.1; done
done
echo "$ARG"
