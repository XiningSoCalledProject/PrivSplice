#!/usr/bin/env bash
# Build ycsb-gen.jar from an official YCSB checkout (no Maven needed: only the
# generator classes + site.ycsb.Utils, which have no dependencies).
#   git clone --depth 1 https://github.com/brianfrankcooper/YCSB.git
#   ycsb/official/build.sh YCSB            -> ycsb/official/ycsb-gen.jar
set -euo pipefail
Y=${1:?path to the YCSB checkout}; HERE=$(cd "$(dirname "$0")" && pwd); T=$(mktemp -d)
S="$Y/core/src/main/java"
javac --release 11 -d "$T" "$S"/site/ycsb/generator/*.java "$S/site/ycsb/Utils.java" "$HERE/YcsbOfficialTrace.java"
jar cf "$HERE/ycsb-gen.jar" -C "$T" .
rm -rf "$T"
echo "built $HERE/ycsb-gen.jar ($(cd "$Y" && git rev-parse --short HEAD 2>/dev/null || echo unknown))"
