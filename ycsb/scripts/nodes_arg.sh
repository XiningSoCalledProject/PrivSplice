#!/usr/bin/env bash
# Print the --sp-nodes argument for nodes.txt:  ip1:7100,ip2:7100,...
LIST=${1:?nodes.txt}; PORT=${PORT:-7100}
grep -vE '^\s*(#|$)' "$LIST" | sed "s/\$/:$PORT/" | paste -sd, -
