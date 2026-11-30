# Growing database (inserts) on 9 EC2 instances

QP + clients: 1 x c7i.16xlarge.  Servers: 8 x c7i.4xlarge in `~/DeFlex/nodes.txt` (private IPs).
At most 8 shards per server = 64 shards.  BLOCK placement (`--shards-per-node 8`): shards 1-8 on
server 1, 9-16 on server 2, ... so a server is activated when the database first needs it.

| system | start | growth | end |
|---|---|---|---|
| `deflex` | 8 shards on server 1, C = 4M | IOO = 2 shards on the next server when headroom < q_max | 64 shards |
| `dporam_repart` | 8 subtrees on server 1 | N >= alpha*S*C: next server (S -> S+8), every record back to the QP, uniform remap over S+8, every shard rebuilt (`--repart-add 8`, over TCP: EXPORT_SHARD / LOAD_SHARD) | 64 |
| `dporam_resize` | 64 subtrees (8 per server), C_0 = 500K | every shard + 1 level at alpha_grow (G = 3) | stops at C_max |
| `oasis_*` | same rules | needs the OasisDB multi-node growing script | |

DP-ORAM = Path ORAM, 1 thread per shard, no async write-back.  DeFlex = Ring ORAM, 2 threads per shard,
async write-back.  `--max-shards 64` ends a run with CAPACITY_REACHED if a system would need shard 65.

Records: R0 = 6.4M, FINAL = 100M (alpha*64*C = 102.4M; every system ends at 64 shards).
Path ORAM 2^20 leaves, 1.5 GiB per shard, 12 GiB per server; QP peak during the last DP-ORAM
repartition is about 35 GB.  Ops per system over the five insert ratios: 605M, so about 14 h per
system at RATE = 12000.

    cd ~/DeFlex && cmake --build build-ycsb -j                 # also rebuilds deflex_sp_server (new messages)
    CALIBRATE=1 SYSTEMS="deflex dporam_repart dporam_resize" bash run_insert_9node.sh   # 120 s closed loop each
    tmux new -s ins 'RATE=<about 70% of the slowest> bash ~/DeFlex/run_insert_9node.sh; bash'

The script pushes `deflex_sp_server` to every node and restarts it before every run.  Results:
`~/ycsb_data/grow_9node/` (`*_summary.csv`, `*_timeline.csv`, `*_events.csv`, `all_summary.csv`).
Half size: `FINAL=50000000 R0=3200000`.  DP-ORAM doubling instead of +1 server: edit `--repart-add $K` to `0`.
