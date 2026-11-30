# YCSB-A: DP-ORAM (Root ORAM) baseline on 1 / 2 / 9 EC2

DP-ORAM runs through the SAME driver (`ycsb_deflex --system dporam`), the SAME
`deflex_sp_server` on the nodes, the same traces, sweep script, counters and
output columns as DeFlex. Only the QP logic differs, so every DP-ORAM run lines
up row for row with an existing DeFlex run (same tag minus the `dporam_` prefix).

## What is implemented (ycsb/baselines/dporam/DpOramStore.{h,cpp})
github.com/inspire-group/Root-ORAM only simulates stash sizes (integer labels,
no data, network or inserts), so its algorithm (New/tree_oram.h `update_pos`,
New/path_oram.h `access`) is implemented on DeFlex's shards:

| Root ORAM | here |
|---|---|
| 2^I subtrees below the top I levels | S shards (S = E = 8 / 16 / 32 / 64) |
| a subtree's paths | that shard's ORAM (Ring ORAM, as DeFlex; `--ring 0` = Path ORAM) |
| top I levels + stash, position map (client) | QP stash + QP map key -> subtree |
| access: read the assigned path | one op on the assigned shard: RETAIN (stays), EXTRACT (leaves), dummy (already in the QP stash) |
| `update_pos`: prob. pValue = S/(S-1+e^{eps/2}) uniform subtree, else stay | same; stay prob. r/(r+S-1), r = e^{eps/2} = DeFlex's Root transition over |V| = S |
| path flush writes stash blocks of that subtree | W WRITE ops per access op (real if a stash record waits for that shard, else dummy); W = `--dp-writeback`, default 1 |

Aligned with DeFlex: eps = 1, same shard capacity C (`--shards E`), same epoch size
Q = K with dedup, epoch padded to Q with dummy accesses on uniform shards
(`--dp-pad 1`), ring write-back every epoch, shard i on node (i-1) mod N.
Leakage per access = the shard it touches (Root ORAM's DP leakage).

Checked locally: `--verify 1` in process and over TCP (localhost SP servers);
measured stay fraction 0.1912 vs theory 0.1906 (S = 8) and 0.0986 vs 0.0990 (S = 16);
QP stash bounded (S=16, K=4096: mean about 3500, max about 3560 at uniform). W = 2 gives the
same stash but 20-34% lower throughput, so W = 1 is the default.

## Build (QP; nodes: push the new deflex_sp_server only if you rebuilt it)
    cd ~/DeFlex
    cmake --build build-ycsb -j
    ctest --test-dir build-ycsb -R ycsb --output-on-failure      # ycsb_deflex_verify + ycsb_dporam_verify
    export TRACE_DIR=~/DeFlex/results_1node/traces

## 1 EC2 (c7i.16xlarge, in process) — 48 runs, about 1 h
    build-ycsb/ycsb_deflex --system dporam --records 1000000 --shards 16 --theta 0.99 --inflight 4096 \
        --epoch-slots 4096 --warmup-s 5 --duration-s 20 --verify 1 --out check_dp_1node
    SYSTEM=dporam THETAS="0 0.8 0.9 0.99" SHARDS="8 16 32 64" INFLIGHT="1024 4096 16384" RECORDS=1000000 \
    WARMUP=10 DURATION=30 ycsb/scripts/run_deflex_sweep.sh build-ycsb results_1node_dporam 2>&1 | tee dp_1node.log

## 2 EC2 (QP + 1 node) — same reduced matrix as DeFlex, 8 runs
    printf '<node private IP>\n' > nodes2.txt
    ycsb/scripts/sp_nodes.sh push nodes2.txt        # or the ssh -n -f start loop (RUN_2NODE / setup doc)
    for h in $(cat nodes2.txt); do ssh -n -f ubuntu@$h 'cd ~/deflex && pkill -x deflex_sp_serve; nohup ./deflex_sp_server --port 7100 > deflex_sp_server.log 2>&1 < /dev/null &'; done
    SYSTEM=dporam THETAS="0 0.99" SHARDS="16 64" INFLIGHT="1024 4096" RECORDS=1000000 WARMUP=10 DURATION=30 \
      ycsb/scripts/run_deflex_sweep.sh build-ycsb results_2node_dporam nodes2.txt 2>&1 | tee dp_2node.log

## 9 EC2 (QP + 8 nodes) — full matrix, 48 runs, about 1 h
    # SP servers running on all 8 nodes (setup doc, "9 EC2"), then:
    build-ycsb/ycsb_deflex --system dporam --records 1000000 --shards 64 --theta 0.99 --inflight 4096 --epoch-slots 4096 \
        --warmup-s 5 --duration-s 20 --verify 1 --sp-nodes $(ycsb/scripts/nodes_arg.sh nodes.txt) --out check_dp_9node
    SYSTEM=dporam THETAS="0 0.8 0.9 0.99" SHARDS="8 16 32 64" INFLIGHT="1024 4096 16384" RECORDS=1000000 \
    WARMUP=10 DURATION=30 ycsb/scripts/run_deflex_sweep.sh build-ycsb results_9node_dporam nodes.txt 2>&1 | tee dp_9node.log

## Optional ablations (same tags + suffix)
    DP_WRITEBACK=2 ...                 # tag _w2: more write-back slots per access
    DP_PAD=0 ...                       # no padding to Q (Root ORAM itself pads nothing)
    EXTRA="--ring 0" ...               # Path ORAM shards, as in the Root ORAM paper

## Plot
Copy `results_9node_dporam/all_summary.csv` to `figs/data/dporam_9.csv` (and the 2-node one to
`dporam_2.csv`) and run `python3 plot.py`: DP-ORAM is added to every figure as a fourth series.
