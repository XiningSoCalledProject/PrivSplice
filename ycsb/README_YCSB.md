# YCSB on DeFlex (vs Snoopy / OasisDB)

Key-value read/update workload with **no transactions** (no MVTSO, no aborts).
Each DeFlex epoch is one `DeFlexStore::execute()` call. Inside an epoch, all
requests on a key collapse into one slot. The last update to arrive wins, and
every read of that key returns the key's value at the end of the epoch. This is
the per-key linearizable semantics Snoopy's load balancer gives.

A separate project from TPC-C (own CMake, own build dir `build-ycsb`). It reuses
only the DeFlex storage layer (`tpcc/src/DeFlexStore`, `tpcc/net`, `tpcc/shim`),
not the TPC-C transaction engine. The only change to shared code is one field
(`contacted`) added to `DeFlexEpochProfile`.

| file | what |
|---|---|
| `YcsbGen.h` | the request stream: uniform / zipfian(θ) over permuted ranks, values, trace format |
| `ycsb_trace.cpp` | writes the stream to a trace file (baselines replay it); `--stats 1` prints the skew |
| `YCSB_DeFlex_Main.cpp` | `ycsb_deflex`: closed/open-loop clients, `--shards E`, `--verify`, overhead CSVs |
| `scripts/run_deflex_sweep.sh` | θ × E × inflight sweep, one or many SP nodes |
| `scripts/node_counters.sh` | CPU + NIC counters of every machine (system-agnostic) |
| `scripts/window_hook.sh` | `--window-hook`: counters at the exact start/end of the measured window |
| `scripts/nodes_summary.py` | per-machine CPU s / NIC bytes and per-request cluster overhead |
| `scripts/sp_nodes.sh`, `scripts/nodes_arg.sh` | start/stop `deflex_sp_server` on the SP machines (copies of the TPC-C ones, default binary `build-ycsb/`) |
| `official/` | official-YCSB trace generator |
| `RUN_2NODE.md` | 2-machine runbook (DeFlex + OasisDB), then growing to 9 |
| `baselines/oasisdb/run_oasisdb_multi.sh` | OasisDB over real machines: Batcher + client on the QP, Executor + Redis of partition i on node i mod N |
| `baselines/oasisdb/oasis_nodes.sh`, `oasis_node.sh` | push / check / stop the OasisDB nodes (QP side / node side) |
| `baselines/snoopy/run_snoopy_multi.sh` | Snoopy over real machines: load balancers + client on the QP, subORAM j on node j mod N |
| `baselines/snoopy/snoopy_nodes.sh`, `snoopy_node.sh`, `hook_handshake.sh` | docker setup / image push / stop on the nodes; window hook from inside the client container |

## The workload comes from the official YCSB
`official/YcsbOfficialTrace.java` uses the generator classes of the official
YCSB (github.com/brianfrankcooper/YCSB, `site.ycsb.generator.*`) the same way
`CoreWorkload` does: `DiscreteGenerator` for READ/UPDATE, `UniformLongGenerator`
or `ScrambledZipfianGenerator`, and `nextKeynum()`'s rejection. It writes the
stream as a trace file. Each θ gets one trace, and DeFlex, Snoopy and OasisDB
all replay that same file. YCSB draws from `ThreadLocalRandom`, which cannot be
seeded, so a shared trace is the only way to give every system identical requests.

    git clone --depth 1 https://github.com/brianfrankcooper/YCSB.git
    ycsb/official/build.sh YCSB                 # javac only, no Maven -> ycsb-gen.jar
    java -cp ycsb/official/ycsb-gen.jar YcsbOfficialTrace 1000000 30000000 0.5 zipfian 0.99 a_z099.trc
    build-ycsb/ycsb_trace --in a_z099.trc --stats 1  # skew of the trace

* Official YCSB supports only θ = 0.99 (it ships a precomputed zeta). For
  θ = 0.8 or 0.9 the script computes zeta(1e10, θ) once, in about 2 min on 2
  cores, and then uses YCSB's own ZipfianGenerator + fnvhash64 scrambling.
* `run_deflex_sweep.sh` uses this jar automatically when it exists (run tags
  end in `_off`).
* Official scrambled-zipfian skew is milder than an exact zipf over N keys.
  For N = 1M at θ = 0.99, the hottest key's share is 3.8% instead of 6.5%.

## Build and check
    cmake -S ycsb -B build-ycsb -DCMAKE_BUILD_TYPE=Release && cmake --build build-ycsb -j
    ctest --test-dir build-ycsb -R ycsb          # --verify run: checks every read + a key sample at the end

## Step 0: one machine (no SP nodes)
Leave out `nodes.txt` / `--sp-nodes` and every shard runs inside the
`ycsb_deflex` process. The ORAM work, eviction and contact-only behaviour are
identical; only the QP<->SP messages stay in memory.

    THETAS="0 0.8 0.9 0.99" SHARDS="8 16 32 64" INFLIGHT="1024 4096 16384" \
      ycsb/scripts/run_deflex_sweep.sh build-ycsb results_1node

To exercise the real TCP path on one machine as well, start SP servers on
localhost and pass them in:

    for p in 7100 7101; do build-ycsb/deflex_sp_server --port $p & done
    printf '127.0.0.1\n' > nodes_local.txt     # or use --sp-nodes 127.0.0.1:7100,127.0.0.1:7101 directly

## Phase A (2 machines)
SP machine:

    printf '10.0.1.11\n' > nodes.txt
    ycsb/scripts/sp_nodes.sh push nodes.txt && ycsb/scripts/sp_nodes.sh start nodes.txt

On the QP + client machine, run once with `--verify 1` over the network:

    build-ycsb/ycsb_deflex --records 1000000 --shards 16 --theta 0.99 --inflight 4096 --epoch-slots 4096 \
        --warmup-s 5 --duration-s 30 --verify 1 \
        --sp-nodes $(ycsb/scripts/nodes_arg.sh nodes.txt) --out check

Then run the sweep:

    THETAS="0 0.8 0.9 0.99" SHARDS="8 16 32 64" INFLIGHT="1024 4096 16384" RECORDS=1000000 \
      ycsb/scripts/run_deflex_sweep.sh build-ycsb results_phaseA nodes.txt

The sweep skips runs that already have output, so it can be restarted. It
writes `results_phaseA/all_summary.csv`.

Phase C uses the same command with 8 IPs in `nodes.txt`. Shard s goes to node
(s-1) mod 8, so E = 8..64 means 1..8 shards per node.

Use `taskset` to pin the client and QP to separate cores when they share the
front machine. In closed-loop mode the client is inside the QP process, so
only the QP needs pinning.

## Key flags
* `--shards E`: chooses the shard capacity C so that DeFlex starts with exactly
  E shards (a power of two).
* `--epoch-slots Q`: the public size of every epoch. The sweep sets Q = inflight.
* `--dedup 0`: ablation. Every duplicate request gets its own dummy slot, the
  way OasisDB's executor treats a key it has already seen in a batch.
* `--max-sweeping 0`: the default. With no inserts there are no merges and so
  no sweep, so L_q = Q. Raise it for insert workloads.
* `--flush-every 1`: the Ring ORAM write-back runs every epoch. TPC-C used one
  write-back per R+1 calls.
* `--trace file.trc`: replay a trace (official YCSB or `ycsb_trace`). A warning
  is printed if the trace runs out before the window ends.
* `--evict-every W`: DeFlex's eviction window. This is a DeFlex parameter, not
  a YCSB one; keep it at 10, the same value as TPC-C.

## Output columns (`*_summary_full.csv`)
* **Throughput and latency:** `throughput_ops_s`, `lat_{mean,p50,p95,p99,max}_ms`
  over the window (requests issued after warm-up).
* **Batching:** `dedup_ratio` = requests / distinct keys per epoch;
  `pad_frac` = dummy slots / slots.
* **Contact-only:** `contacted_mean` and `contacted_frac` = shards that received
  the access batch per epoch.
* **ORAM overhead:** `oram_slot_{reads,writes}_per_req` and `oram_bytes_per_req`
  count storage slots moved, including eviction and write-back.
* **Cluster overhead:** `cluster_cpu_ms_per_req`, `server_cpu_ms_per_req` and
  `cluster_nic_bytes_per_req` come from `/proc` on every machine, so they are
  directly comparable with Snoopy and OasisDB measured the same way.
* **Per epoch (`*_epochs.csv`):** `evicted=1` marks the Root-relocation eviction
  (every `--evict-every` epochs). It is the main source of the p95/p99 tail.
