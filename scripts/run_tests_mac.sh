#!/usr/bin/env bash
# Build and run the DeFlex tests on macOS (Apple Silicon or Intel).
#   scripts/run_tests_mac.sh            quick tests (~30 s)
#   scripts/run_tests_mac.sh full       + e2e, full audits, (M5) measurements (~4 min)
#   scripts/run_tests_mac.sh asan       quick tests under AddressSanitizer + UBSan
set -euo pipefail
cd "$(dirname "$0")/.."

command -v brew >/dev/null || { echo "Homebrew is required: https://brew.sh"; exit 1; }
for pkg in cmake openssl@3 cryptopp python@3; do
  brew list --versions "$pkg" >/dev/null 2>&1 || brew install "$pkg"
done
JOBS="$(sysctl -n hw.ncpu)"

MODE="${1:-quick}"
if [ "$MODE" = "asan" ]; then
  cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DDEFLEX_SANITIZE=ON
  cmake --build build-asan -j"$JOBS"
  ctest --test-dir build-asan -L quick --output-on-failure
  exit 0
fi

cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$JOBS"
if [ "$MODE" = "full" ]; then
  ctest --test-dir build -L full --output-on-failure
else
  ctest --test-dir build -L quick --output-on-failure
fi
