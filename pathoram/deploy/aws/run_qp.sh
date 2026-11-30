#!/usr/bin/env bash
# On the QUERY-PROXY machine (after storage and all SPs are up):
#   SP_HOSTS=10.0.0.2,10.0.0.3 MAX_SHARDS=64 KEY=<64 hex> ./run_qp.sh --C 1154 --alpha 0.4 --eta 0.25 --W 10 --epochs 300 --q 200 --csv aws.csv
set -euo pipefail
BUILD=${BUILD:-build-net}; SP_HOSTS=${SP_HOSTS:?set SP_HOSTS}; MAX_SHARDS=${MAX_SHARDS:-64}
SP_BASE=${SP_BASE:-9000}; BOOT_OFFSET=${BOOT_OFFSET:-1000}
KEYARG=(); [[ -n "${KEY:-}" ]] && KEYARG=(--key "$KEY")
exec "$BUILD/deflex_qp_net" --sp-hosts "$SP_HOSTS" --sp-base-port "$SP_BASE" --boot-offset "$BOOT_OFFSET" \
     --max-shards "$MAX_SHARDS" "${KEYARG[@]}" "$@"
