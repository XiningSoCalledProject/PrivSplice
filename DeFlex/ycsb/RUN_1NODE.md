# YCSB on one EC2 (c7i.16xlarge, Ubuntu 22.04/24.04)

## 0. Upload (from your laptop)
    scp -i <key.pem> DeFlex_full.zip ubuntu@<EC2-IP>:~

## 1. Setup and build (on the EC2)
    sudo apt-get update
    sudo apt-get install -y build-essential cmake libssl-dev libcrypto++-dev libjemalloc2 \
                            openjdk-17-jdk-headless python3 unzip tmux git
    unzip -q DeFlex_full.zip && cd DeFlex
    cmake -S ycsb -B build-ycsb -DCMAKE_BUILD_TYPE=Release
    cmake --build build-ycsb -j --target ycsb_deflex ycsb_trace deflex_sp_server
    # official YCSB generator jar (a prebuilt one is already in ycsb/official/; rebuild from source:)
    git clone --depth 1 https://github.com/brianfrankcooper/YCSB.git ~/YCSB && ycsb/official/build.sh ~/YCSB

## 2. Correctness (~1 min)
    ctest --test-dir build-ycsb -R ycsb --output-on-failure
    build-ycsb/ycsb_deflex --records 1000000 --shards 16 --theta 0.99 --inflight 4096 --epoch-slots 4096 \
        --warmup-s 5 --duration-s 20 --verify 1 --out check_inproc
    # same, over real TCP to 4 SP servers on this machine
    for p in 7100 7101 7102 7103; do nohup build-ycsb/deflex_sp_server --port $p > sp_$p.log 2>&1 & done
    build-ycsb/ycsb_deflex --records 1000000 --shards 16 --theta 0.99 --inflight 4096 --epoch-slots 4096 \
        --warmup-s 5 --duration-s 20 --verify 1 \
        --sp-nodes 127.0.0.1:7100,127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103 --out check_tcp
    pkill -x deflex_sp_serve
Both must end with "verify: ... keys correct".

## 3. Smoke sweep (~5 min)
    THETAS="0 0.99" SHARDS="16" INFLIGHT="4096" WARMUP=5 DURATION=15 TRACE_OPS=5000000 \
      ycsb/scripts/run_deflex_sweep.sh build-ycsb results_smoke

## 4. Full single-machine matrix (~1 h; restartable, finished runs are skipped)
    tmux new -s ycsb
    THETAS="0 0.8 0.9 0.99" SHARDS="8 16 32 64" INFLIGHT="1024 4096 16384" \
    RECORDS=1000000 WARMUP=10 DURATION=30 TRACE_OPS=30000000 \
      ycsb/scripts/run_deflex_sweep.sh build-ycsb results_1node 2>&1 | tee sweep_1node.log
    # detach: Ctrl-b d      reattach: tmux attach -t ycsb
    grep -c FAILED sweep_1node.log; grep WARNING results_1node/*.log    # should print 0 / nothing

Dedup ablation (each duplicate key costs its own slot, as in OasisDB):

    DEDUP=0 THETAS="0.99" SHARDS="16 64" INFLIGHT="4096" WARMUP=10 DURATION=30 \
      ycsb/scripts/run_deflex_sweep.sh build-ycsb results_1node

## 5. Download (from your laptop), then stop the instance
    ssh -i <key.pem> ubuntu@<EC2-IP> 'cd DeFlex && tar czf r1.tgz results_1node/*.csv results_1node/*.log sweep_1node.log'
    scp -i <key.pem> ubuntu@<EC2-IP>:DeFlex/r1.tgz .
results_1node/all_summary.csv has one row per run (throughput, latency
percentiles, per-request overhead). The traces in results_1node/traces/ are
the files Snoopy and OasisDB replay later, so keep them on the instance (or in S3).
