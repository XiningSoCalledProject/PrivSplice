# DeFlex over the network (batched Path ORAM)

These are three separate processes. All the code is new; seal-oram-netio's
`NetIOConnector.{h,cpp}`, `ServerConnector.h` and `Config.h` are copied
**unchanged** into `deploy/netio/`.

| Process | Program | Role |
|---|---|---|
| storage (untrusted) | `deflex_storage_server` | slot store; speaks the NetIOConnector protocol (opcodes 1, 3, 10, 11, 0, 9, −1). Port `STORAGE_BASE + i` serves shard i. |
| server proxy (trusted) | `deflex_sp_server` | one per shard: `PathServerProxy` + `BatchPathORAM`, with storage through `NetIOConnector`. Boot port `SP_BASE + i + BOOT_OFFSET`, QP port `SP_BASE + i`. |
| query proxy (trusted) | `deflex_qp_net` | the unchanged `QueryProxy` with its built-in emp NetIO links, plus the `deflex_bench` workload, latency measurement and an oracle check |

Bootstrap (M7): the QP sends each SP exactly one sealed BOOT message with C
entries (real records plus padding). The SP uploads its whole tree once
(`bulk_init_tree_stream`), then serves the QP. IOO activation boots the next
pre-launched SPs with an empty BOOT of the same size.

## Build (each machine; emp-tool must be the same version everywhere)

```bash
# emp-tool from source (once):  git clone https://github.com/emp-toolkit/emp-tool && cd emp-tool
#   cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j && sudo cmake --install build
cmake -S pathoram -B build-net -DCMAKE_BUILD_TYPE=Release -DDEFLEX_BUILD_NET=ON
#   (if emp-tool is not installed system-wide: -DDX_EMP_INCLUDE=<emp-tool dir> -DDX_EMP_LIB=<.../libemp-tool.a>)
cmake --build build-net -j8 --target deflex_storage_server deflex_sp_server deflex_qp_net
```

Ubuntu packages: `sudo apt install build-essential cmake libssl-dev libcrypto++-dev`.

## One machine (loopback)

```bash
BUILD=build-net MAX_SHARDS=48 pathoram/deploy/run_local.sh --C 1154 --alpha 0.4 --eta 0.25 --W 10 --epochs 200 --q 200 --csv net.csv
```

## One machine with an emulated network

`deflex_storage_server` and `deflex_sp_server` can delay their replies so that
each client sees a chosen round-trip time and per-connection bandwidth
(`dxnet::LinkEmu`, `--rtt-ms` / `--gbps`). This happens at the application
level, so it needs no root, no `tc`, and also works on macOS. Messages on one
connection queue behind each other: a burst of streamed slot writes delays the
next read, as on a real TCP link. Aggregate NIC limits, packet loss and TCP
congestion control are **not** modelled.

```bash
QP_SP_RTT_MS=0.2 QP_SP_GBPS=25 SP_ST_RTT_MS=0.2 SP_ST_GBPS=25 \
BUILD=build-net MAX_SHARDS=48 pathoram/deploy/run_local.sh --C 1154 --alpha 0.4 --eta 0.25 --W 10 --epochs 200 --q 200 --csv emu.csv
```

Checked here (2-core Linux container, 16 SPs, C = 364, q = 100). The median
epoch without eviction was 6.5 ms with no added delay, 10.6 ms at 1 ms RTT and
21.7 ms at 5 ms RTT. That is about 3–4 round trips per epoch (Resolve, access,
commit and one storage read), and every returned value was correct.

## AWS (three roles; one placement group / AZ)

Open the ports between the instances: TCP 7001–7000+MAX, 9001–9000+MAX and
10001–10000+MAX. Start the processes in this order:

```bash
# 1. storage machine
MAX_SHARDS=64 pathoram/deploy/aws/run_storage.sh

# 2. every SP machine h = 0..H-1
STORAGE_HOST=<storage private IP> HOST_INDEX=h HOST_COUNT=H MAX_SHARDS=64 C=1154 KEY=<64 hex> \
    pathoram/deploy/aws/run_sps.sh

# 3. QP machine (SP_HOSTS in the order of HOST_INDEX)
SP_HOSTS=<sp0 IP>,<sp1 IP> MAX_SHARDS=64 KEY=<64 hex> \
    pathoram/deploy/aws/run_qp.sh --C 1154 --alpha 0.4 --eta 0.25 --W 10 --epochs 300 --q 200 --csv aws.csv
```

`KEY` is the shared channel key: 64 hex chars, the same on the QP and every SP.
Generate it with `openssl rand -hex 32`. Without it a fixed test key is used,
and the programs warn.

MAX_SHARDS must cover the IOO activations of the run. `deflex_bench_oram`
with the same parameters prints the final shard count. Unused SPs simply
wait.

## Output

- **QP:** per-epoch latency CSV (`epoch, shards, latency_ms, sp_ops, evicted`); mean, p50, p90, p99 and max (split into epochs with and without eviction); throughput; DeFlex amplification; pacing deadline misses (with `--pace-us`, event E_time); oracle check.
- **SP logs:** batches, ops, handling time, storage read round trips and their mean latency, slot reads and writes, peak stash.
- **storage log:** slot reads and writes per port.

## Checked here (Linux, loopback)

Storage, 32 SPs and the QP ran as separate processes: 60 epochs, q = 100,
5296 returned values with 0 wrong. The same run passed with the SPs split
across two "hosts" (two `run_sps.sh` instances).
