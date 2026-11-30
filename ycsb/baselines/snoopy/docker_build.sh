#!/usr/bin/env bash
# Build the Snoopy image (Ubuntu 20.04 + Open Enclave simulation + Snoopy + ycsb_client).
# Takes ~20-40 min the first time (protobuf + gRPC from source).  Log: snoopy_docker_build.log
#   ycsb/baselines/snoopy/docker_build.sh            [OE_VERSION=0.17.7] [JOBS=32]
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); YDIR=$(cd "$HERE/../.." && pwd)
if ! command -v docker >/dev/null; then
  sudo apt-get update -q && sudo apt-get install -y -q docker.io
  sudo usermod -aG docker "$USER"
  echo "docker installed: log out and back in (or run 'newgrp docker'), then run this script again"; exit 0
fi
docker build -f "$HERE/Dockerfile" -t snoopy-ycsb \
  --build-arg OE_VERSION="${OE_VERSION-0.17.7}" --build-arg JOBS="${JOBS:-$(nproc)}" \
  ${SNOOPY_CC:+--build-arg SNOOPY_CC=$SNOOPY_CC} ${SNOOPY_CXX:+--build-arg SNOOPY_CXX=$SNOOPY_CXX} \
  "$YDIR" 2>&1 | tee snoopy_docker_build.log
docker image ls snoopy-ycsb
