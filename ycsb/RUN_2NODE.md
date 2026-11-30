# YCSB on 2 EC2s: DeFlex + OasisDB (Snoopy later)

Goal of this stage: all systems run correctly over a REAL network between two
machines, the cluster CPU/NIC counters are real, and every system has a start
script that only needs `nodes.txt`. No network tuning or conclusions yet.
The 9-machine stage reuses everything here; only `nodes.txt` grows to 8 lines.

| machine | DeFlex | OasisDB |
|---|---|---|
| QP: c7i.16xlarge | `ycsb_deflex` (clients + QP) | Batcher + `ycsbReplay` client |
| node: c7i.4xlarge | `deflex_sp_server` (SPs + their Ring ORAM) | per partition: PathORAM Executor + its Redis |

Both systems put the trusted proxy and its ORAM storage on the same node, and
both place shard / partition i on node i mod N.

## 0. Instances
* Use the same AMI (Ubuntu 22.04/24.04) and the same subnet for both machines. Use private IPs everywhere.
* Security group: SSH from your laptop, plus **all TCP from the same security
  group** (self-reference). This covers DeFlex 7100 and the OasisDB Executors
  9100-9227, and it still works when the cluster grows to 9 machines.
* SSH: `ssh -A ubuntu@<QP public IP>` (agent forwarding). Do not copy the .pem file.
  From the QP, `ssh <node private IP> true` must work with no prompt.

## 1. Setup (on BOTH machines; same commands as RUN_1NODE.md, plus redis)
    sudo apt-get update
    sudo apt-get install -y build-essential cmake libssl-dev libcrypto++-dev libjemalloc2 \
                            openjdk-17-jdk-headless python3 unzip tmux git redis-server
    sudo systemctl disable --now redis-server      # the scripts start their own instances
Build everything on the QP only:

    cd ~/DeFlex
    cmake -S ycsb -B build-ycsb -DCMAKE_BUILD_TYPE=Release && cmake --build build-ycsb -j
    # OasisDB: ~/ObliSQL with ycsb-bin/{batchManager,oramExecutor,ycsbReplay}, built as on the 1-node instance (setup.sh)

Use the same traces as the 1-node runs so that every stage replays identical requests:

    scp -r <1-node instance or S3>/results_1node/traces ~/DeFlex/traces
    export TRACE_DIR=~/DeFlex/traces

    printf '10.0.1.11\n' > nodes.txt                 # the node's private IP (9 machines: 8 lines)
    ycsb/scripts/node_counters.sh nodes.txt          # the node's line must show numbers, not "? 0 0 0 0"

## 2. DeFlex (~1 h)
    ycsb/scripts/sp_nodes.sh push nodes.txt && ycsb/scripts/sp_nodes.sh start nodes.txt
    build-ycsb/ycsb_deflex --records 1000000 --shards 16 --theta 0.99 --inflight 4096 --epoch-slots 4096 \
        --warmup-s 5 --duration-s 20 --verify 1 --in-place 1 \
        --sp-nodes $(ycsb/scripts/nodes_arg.sh nodes.txt) --out check_2node
    # log must show: "REAL network: 1 SP nodes" and "verify: ... keys correct"
    THETAS="0 0.99" SHARDS="16 64" INFLIGHT="1024 4096" RECORDS=1000000 WARMUP=10 DURATION=30 \
      ycsb/scripts/run_deflex_sweep.sh build-ycsb results_2node nodes.txt 2>&1 | tee sweep_2node.log
The sweep now stops at the start if any node's counters do not come back.

## 3. OasisDB (~1-2 h, mostly Executor loading)
    ycsb/baselines/oasisdb/oasis_nodes.sh push  nodes.txt     # oramExecutor + oasis_node.sh -> ~/oasis on every node
    ycsb/baselines/oasisdb/oasis_nodes.sh check nodes.txt     # "ok (16 vCPUs, ...)"
    # smoke test: 1 run
    THETAS="0.99" PARTS="16" INFLIGHT="4096" WARMUP=5 DURATION=15 \
      ycsb/baselines/oasisdb/run_oasisdb_multi.sh results_2node_oasis nodes.txt
    # reduced matrix (same defaults as the 1-node script)
    THETAS="0 0.99" PARTS="16 64" INFLIGHT="4096 8192" WARMUP=10 DURATION=30 \
      ycsb/baselines/oasisdb/run_oasisdb_multi.sh results_2node_oasis nodes.txt 2>&1 | tee oasis_2node.log
    # optional: the tuned config from the vCPU sweep
    #   PARTS="8 16" RS=512 TIMEOUT_MS=50 INFLIGHT="8192 16384" KPR=8 ...
Before the first run, the script checks that SSH works, that the binaries and
counters are on every node, and that the QP can reach every Executor port.
Partition i lives on node i mod N. Load files are generated once on the QP and
copied only to the node that needs them (skipped if they are already there).
Executor logs come back to `<results>/exec_logs/E*_R*/<node>/`.
Stop everything with `ycsb/baselines/oasisdb/oasis_nodes.sh stop nodes.txt`.

## 3b. Snoopy (SGX simulation, in docker)
Snoopy runs as in the 1-node runs (image `snoopy-ycsb`), split over two machines:
the QP runs the L load balancers (container `snoopy_lb`) and `ycsb_client`; node
j mod N runs subORAM j (container `snoopy_sub`). The script runs on the QP
**host**, not inside docker, because it needs ssh. The client's window hook asks
the host for the counter snapshots of every machine (`hook_handshake.sh`).

    docker image ls snoopy-ycsb                                # on the QP (otherwise: ycsb/baselines/snoopy/docker_build.sh)
    ycsb/baselines/snoopy/snoopy_nodes.sh setup nodes.txt      # docker on the nodes (once)
    ycsb/baselines/snoopy/snoopy_nodes.sh push  nodes.txt      # image -> nodes (docker save | load, a few min)
    ycsb/baselines/snoopy/snoopy_nodes.sh check nodes.txt      # "ok (16 vCPUs, image ...)"
    # smoke test: 1 run
    THETAS="0.99" SUBORAMS="16" LBS="1" INFLIGHT="4096" WARMUP=5 DURATION=15 \
      ycsb/baselines/snoopy/run_snoopy_multi.sh results_2node_snoopy nodes.txt
    # reduced matrix
    THETAS="0 0.99" SUBORAMS="16 64" LBS="1 2 4" INFLIGHT="4096 8192" WARMUP=10 DURATION=30 \
      ycsb/baselines/snoopy/run_snoopy_multi.sh results_2node_snoopy nodes.txt 2>&1 | tee snoopy_2node.log
* SubORAM threads (auto) = (node vCPUs - 2) / subORAMs per node, clamped to 1..3, the same rule as the 1-node script.
* Results dir and TRACE_DIR must be inside ~/DeFlex (mounted at /deflex in the containers).
* SubORAM logs come back to `<results>/cfg_<tag>/node_<ip>/`. To stop everything:
  `ycsb/baselines/snoopy/snoopy_nodes.sh stop nodes.txt; docker rm -f snoopy_lb snoopy_client`.

## 4. Done when
- [ ] DeFlex `--verify 1` over the network passes, and the sweep has no `FAILED` lines
- [ ] the OasisDB smoke run writes `oasis_*_summary_full.csv`
- [ ] in every `*_nodes.csv`, the node row has real `cpu_s` and rx/tx in MB
      (`*_nodes.csv` columns: host, cpu_s, util, rx, tx)
- [ ] `results_2node*/all_summary.csv` downloaded

## 5. Growing to 9 machines
Stop the node, create an AMI from it (Actions -> Image and templates -> Create
image), and launch 7 more c7i.4xlarge from that AMI in the same subnet and
security group. Put the 8 private IPs in `nodes.txt`, run `sp_nodes.sh push/start`
and `oasis_nodes.sh push/check` again (they are cheap), then run the same sweeps
with full lists. The QP stays the same machine.
