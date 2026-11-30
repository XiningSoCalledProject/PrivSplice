# DeFlex

DeFlex is a sharded, differentially private ORAM storage layer whose database
can grow without a stop-the-world rebuild. A trusted Query Proxy (QP) places and
relocates records over shards with a Root-ORAM-style transition inside virtual
root groups (VROs); new shards are activated in pairs (IOO) and VROs merge with a
background sweep. Each shard is a Server Proxy (SP) in front of a Ring ORAM (or
Path ORAM) tree.

This repository holds the DeFlex implementation, its tests and proof checks,
and the YCSB evaluations on one machine or on a cluster of EC2 instances.

## Layout

| Path | Contents |
|---|---|
| `include/`, `src/` | DeFlex core: Query Proxy, Server Proxy, relocation / VRO lifecycle, wire protocol |
| `pathoram/` | Shard ORAMs: `BatchRingORAM` (Ring ORAM, same core as the Obladi baseline) and `BatchPathORAM` |
| `test/`, `cmake/` | Unit, end-to-end, privacy and merge audits (`ctest`) |
| `proof_checks/` | Numerical checks of the parameters used in the proof |
| `tools/` | Ring ORAM cost harness, trace-equivalence tooling |
| `tpcc/` | TPC-C on DeFlex and on the Obladi baseline; `tpcc/net/` = multi-machine runtime (SP node server, Obladi storage server, TCP client) |
| `ycsb/` | YCSB driver (`ycsb_deflex`), official-YCSB trace generator, sweeps, plots, baselines |
| `ycsb/baselines/` | OasisDB, Snoopy and DP-ORAM (Root ORAM) baselines |

## Build

Ubuntu 22.04 or newer:

    sudo apt-get install -y build-essential cmake libssl-dev libcrypto++-dev libjemalloc2 openjdk-17-jdk-headless python3

    cmake -S . -B build && cmake --build build -j && ctest --test-dir build              # core tests
    cmake -S ycsb -B build-ycsb -DCMAKE_BUILD_TYPE=Release && cmake --build build-ycsb -j  # YCSB
    cmake -S tpcc -B build-tpcc -DCMAKE_BUILD_TYPE=Release && cmake --build build-tpcc -j  # TPC-C

`emp-tool` (https://github.com/emp-toolkit/emp-tool) is needed only for the optional
real-socket test (`-DDEFLEX_BUILD_NET_TEST=ON`); the default build uses the stub in `test/stubs/`.

## Running the evaluations

| Experiment | Guide |
|---|---|
| YCSB overview, flags and output columns | `ycsb/README_YCSB.md` |
| YCSB on one EC2 instance | `ycsb/RUN_1NODE.md` |
| YCSB on 2 and 9 EC2 instances (DeFlex, OasisDB, Snoopy) | `ycsb/RUN_2NODE.md` |
| YCSB-A with the DP-ORAM (Root ORAM) baseline | `ycsb/RUN_DPORAM.md` |
| Figures from the result CSVs | `ycsb/plots/` (`ycsb/plots/compare/plot.py` for the 2 / 9-machine comparison) |

Multi-machine runs use one QP machine and N server nodes listed by private IP in
`nodes.txt`; shard (or partition, subORAM) i is placed on node (i-1) mod N.

## Third-party code

See `NOTICE` for the full list. In short:

* `include/Util.h`, `src/Util.cpp`, `pathoram/deploy/netio/Config.h` and
  `pathoram/deploy/netio/ServerConnector.h` come from SEAL-ORAM
  (https://github.com/InitialDLab/SEAL-ORAM, Apache License 2.0) and are modified;
  their original headers are kept.
* `tpcc/tools/tpcc_gen/TpccGenerator.{hpp,cpp}` come from tpcc-generator by Alexander van Renen
  (https://github.com/alexandervanrenen/tpcc-generator, MIT License).
* `ycsb/official/` uses the generator classes of the official YCSB
  (https://github.com/brianfrankcooper/YCSB, Apache License 2.0); `ycsb-gen.jar`
  is built from it by `ycsb/official/build.sh` and is not part of this repository.
* `ycsb/baselines/snoopy/snoopy_ycsb.patch` applies to Snoopy
  (https://github.com/ucbrise/snoopy, Apache License 2.0), and `ycsb_client.cpp` follows
  parts of Snoopy's client; Snoopy itself is downloaded by the Dockerfile.
  OasisDB runs from its own repository (ObliSQL, https://github.com/dsg-uwaterloo/ObliSQL).
* The DP-ORAM baseline implements the algorithm of Root ORAM
  (https://github.com/inspire-group/Root-ORAM, Wagh et al., PoPETs 2018) on DeFlex's shards;
  no Root ORAM code is copied.

## License

DeFlex is released under the Apache License, Version 2.0 (`LICENSE`). Third-party
files keep their original licenses (see `NOTICE`).
