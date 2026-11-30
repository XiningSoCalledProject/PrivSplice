// ============================================================================
// TPCC_DeFlex_Main.cpp — TPC-C on DeFlex, with SidePart's engine and driver.
//
// Same transaction layer as SidePart's TPCC_Std_Main.cpp, unchanged:
//   tpcc_std_workload.h (inputs), tpcc_std_txns.h (stage functions, escrow,
//   proxy indexes), Queries_Receiving (EpochRunner, MVTSO, R read sub-epochs
//   + write batch), DePart_TPCC_Driver.h (paced open loop, statistics).
// Only the storage below executeOramOps is DeFlex (DeFlexStore.h): every read
// sub-epoch and every write batch is ONE DeFlex epoch.
//
// NO SYNOPSIS: Stock-Level (mix std) reads its rows through DeFlex; the
// SidePart DP Stock-Level synopsis is never built (TPCC_SL_SYNOPSIS is
// rejected).
//
//   ./tpcc_deflex --data <dir> [flags]
//   data: ./build/bin/tpcc-generator <W> <dir>  (SidePart's generator, unchanged)
//
// Workload flags (SidePart names in brackets)
//   --warehouses 4        [W]
//   --txns 2000           [business_txns]
//   --offered 400         [offered_txn_s] open-loop arrival rate, txn/s
//   --mix no_pay          no_pay = New-Order + Payment (45:43), std = all five
//   --bread 1024 --bwrite 2048   one DeFlex epoch's query slots for a read
//                         sub-epoch / the write batch (SidePart k=4 x 256 / 512)
//   --R 4                 [R] read sub-epochs per epoch
//   --sub-epoch-ms 60
//   --merge-writes 0      1 = the write batch of epoch e is staged in QP memory and
//                         merged into the first read sub-epoch of epoch e+1: one
//                         DeFlex epoch fewer per epoch (L_q covers bread + bwrite)
//   --district-sched 0    1 = conflict-aware admission: per read sub-epoch at most
//                         one New-Order / Delivery per district, the rest wait
//                         for the next sub-epoch (the last one admits all);
//                         2 = also at most one New-Order per STOCK row it writes
//                         3 = Deliveries only (one per district lane); use with
//                         --late-reads 1, which makes same-district New-Orders chain
//   --late-reads 0        1 = a read whose stage waits on a read batch takes its MVTSO
//                         version when the results are delivered (timestamp order):
//                         same-batch readers of a row see older txns' writes instead
//                         of making them WRITE_TOO_LATE (same ORAM accesses)
//   --park-full 0         1 = a stage that does not fit in the current read batch waits
//                         for the next read sub-epoch instead of aborting
//                         (READ_BATCH_FULL); a first stage that does not fit in the
//                         last one is resubmitted next epoch (DEFERRED, not a retry)
//   --drain-limit -1      txns taken from the head of the intake queue per read
//                         sub-epoch (0 = all; -1 = bread/4 with --park-full 1, else all)
//   --write-cap 0         with --park-full 1: new txns are admitted only while the sum of
//                         their written-row upper bounds (NewOrder 3+2*ol_cnt, Payment 4,
//                         Delivery 18, read-only 0) fits in this many slots (0 = bwrite)
//   --max-retries 3       client resubmits an aborted txn up to this many times
//                         (SidePart default 3; a TPC-C terminal retries until commit)
//   --out tpcc_deflex     [out_prefix]
//   --seed 42
// DeFlex flags
//   --C 65536 --alpha 0.4 --b 60 --evict-every 10 --eta 0.25 --kappa 1 --eps 1
//   --max-sweeping 16     L_q = query_slots + b*max_sweeping
//   --query-slots 0       queries per DeFlex epoch (0 = max(bread,bwrite); the engine
//                         never sends more: READ_BATCH_FULL / WRITE_BATCH_FULL)
//   --qmax 0              max inserts per DeFlex epoch (0 = bwrite)
//   --init-fill 0.8       initial shards S0 = pow2 >= rows / (init_fill*alpha*C)
//   --record-bytes 0      0 = longest row + 64
//   --Z 4 --leaves-div 4 --sp-threads 1 --parallel 1
//   --ring 0              1 = every shard is a Ring ORAM with Obladi's batching (the SAME
//                         code as the Obladi baseline, pathoram/RingCore): --ring-z 100
//                         --ring-s 196 --ring-a 168; write-back once per engine epoch;
//                         --Z / --leaves-div / --cache-levels are then ignored
//   --async-flush 0       ring: 1 = the epoch's write-back is encrypted in the background,
//                         overlapped with the next epoch (same option in tpcc_obladi)
//   --cache-levels 0      treetop caching: top levels of every shard tree stay in
//                         SP (trusted) memory; storage I/O and crypto shrink to the
//                         remaining (L+1-k) levels.  Capped at L.
//   --skip-empty 1        a read sub-epoch with no real op runs no DeFlex epoch
//                         (what SidePart reveals with pad_uncontacted_shards=0);
//                         0 = every sub-epoch is a full padded DeFlex epoch
// Network: the SAME env variables as SidePart (NetEmu.h)
//   DEPART_NET_RTT_MS=10 DEPART_NET_BW_MBPS=1000 [DEPART_NET_SHARED=1]
//   DEFLEX_NET_WRITE_RTT=1 (charge the ORAM write-back round), DEFLEX_QP_SP_RTT_MS=0
//   DEFLEX_NET_COUNT_WRITES=1 (0 = charge read bytes only, like SidePart's NetEmu)
//
// Output: <out>_{summary,types,attempts,epochs,rounds}.csv with SidePart's
// columns (system = "deflex"), plus <out>_deflex.csv (DeFlex-side counters).
// ============================================================================
#include <algorithm>
#include <dlfcn.h>
#include <sys/resource.h>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <numeric>
#include <sstream>
#include <memory>
#include <string>
#include <vector>

#include "DePart_TPCC_Driver.h"
#include "MultiRingORAM_Servers.h"
#include "tpcc_proxy_index.h"
#include "tpcc_std_txns.h"
#include "tpcc_std_workload.h"
#include "DeFlexStore.h"

namespace stdrun {

static std::vector<std::string> readRows(const std::string& path) {
    std::ifstream f(path);
    if (!f) throw std::runtime_error("cannot open " + path + " (run tpcc-generator first)");
    std::vector<std::string> rows;
    std::string line;
    while (std::getline(f, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (!line.empty()) rows.push_back(std::move(line));
    }
    return rows;
}
static size_t numCols(const std::string& r) { return size_t(std::count(r.begin(), r.end(), ',')) + 1; }
using tpcc_std::csvU;

struct Table {
    TpccTable id;
    std::string name, file;
    size_t ncols;
    std::function<ObjectKey(uint32_t, const std::string&)> key;
    std::vector<std::string> rows;
};

struct Args {
    std::string data = "my_tpcc_input", out = "tpcc_deflex", mix = "no_pay", sp_nodes;
    double W = 4, txns = 2000, offered = 400, bread = 1024, bwrite = 2048, R = 4, sub_ms = 60, seed = 42;
    double C = 65536, alpha = 0.4, b = 60, evict_every = 10, eta = 0.25, kappa = 1, eps = 1, max_sweeping = 16;
    double qmax = 0, init_fill = 0.8, record_bytes = 0, Z = 4, leaves_div = 4, sp_threads = 1, parallel = 1, skip_empty = 1, query_slots = 0, cache_levels = 0, max_retries = 3, district_sched = 0, merge_writes = 0, late_reads = 0, park_full = 0, drain_limit = -1, write_cap = 0;
    double ring = 0, ring_z = 100, ring_s = 196, ring_a = 168, async_flush = 0, in_place = 1;
};

static Args parse(int argc, char** argv) {
    Args a;
    std::map<std::string, double*> num = {
        {"--warehouses", &a.W}, {"--txns", &a.txns}, {"--offered", &a.offered}, {"--bread", &a.bread},
        {"--bwrite", &a.bwrite}, {"--R", &a.R}, {"--sub-epoch-ms", &a.sub_ms}, {"--seed", &a.seed},
        {"--C", &a.C}, {"--alpha", &a.alpha}, {"--b", &a.b}, {"--evict-every", &a.evict_every}, {"--eta", &a.eta},
        {"--kappa", &a.kappa}, {"--eps", &a.eps}, {"--max-sweeping", &a.max_sweeping}, {"--qmax", &a.qmax},
        {"--init-fill", &a.init_fill}, {"--record-bytes", &a.record_bytes}, {"--Z", &a.Z},
        {"--leaves-div", &a.leaves_div}, {"--sp-threads", &a.sp_threads}, {"--parallel", &a.parallel}, {"--skip-empty", &a.skip_empty}, {"--query-slots", &a.query_slots}, {"--cache-levels", &a.cache_levels}, {"--max-retries", &a.max_retries}, {"--district-sched", &a.district_sched}, {"--merge-writes", &a.merge_writes}, {"--late-reads", &a.late_reads}, {"--park-full", &a.park_full}, {"--drain-limit", &a.drain_limit}, {"--write-cap", &a.write_cap},
        {"--ring", &a.ring}, {"--ring-z", &a.ring_z}, {"--ring-s", &a.ring_s}, {"--ring-a", &a.ring_a}, {"--async-flush", &a.async_flush}, {"--in-place", &a.in_place}};
    for (int i = 1; i < argc; ++i) {
        const std::string f = argv[i];
        if (f == "-h" || f == "--help") { std::cout << "see the header of tpcc/src/TPCC_DeFlex_Main.cpp\n"; std::exit(0); }
        if (i + 1 >= argc) { std::cerr << "missing value for " << f << "\n"; std::exit(2); }
        if (f == "--data") { a.data = argv[++i]; continue; }
        if (f == "--out") { a.out = argv[++i]; continue; }
        if (f == "--mix") { a.mix = argv[++i]; continue; }
        if (f == "--sp-nodes") { a.sp_nodes = argv[++i]; continue; }   // host:port,host:port,... (multi-machine)
        auto it = num.find(f);
        if (it == num.end()) { std::cerr << "unknown flag " << f << "\n"; std::exit(2); }
        *it->second = std::atof(argv[++i]);
    }
    if (a.mix != "no_pay" && a.mix != "std") { std::cerr << "--mix no_pay | std\n"; std::exit(2); }
    return a;
}

static void writeTypesCsv(const depart::DePartRunStats& st, const std::string& path, const std::string& sys,
                          double offered) {
    std::ofstream f(path);
    f << "system,offered_txn_s,txn_type,committed,aborted_attempts,latency_p50_ms,latency_p95_ms,"
         "e2e_p50_ms,e2e_p95_ms,ops_per_committed\n";
    std::cout << "\n  type          committed  aborted  p50_ms   p95_ms   e2e_p95_ms\n";
    for (int t = 0; t < tpcc_std::kNumStdTxn; ++t) {
        const TxnTypeId id = tid(StdTxn(t));
        auto get = [&](const auto& m) { auto it = m.find(id); return it == m.end() ? 0ull : (unsigned long long)it->second; };
        const auto c = get(st.committed_by_type), a = get(st.aborted_by_type), ops = get(st.ops_by_type);
        std::vector<double> lat, e2e;
        if (st.latency_ms_by_type.count(id)) lat = st.latency_ms_by_type.at(id);
        if (st.e2e_latency_ms_by_type.count(id)) e2e = st.e2e_latency_ms_by_type.at(id);
        const char* nm = tpcc_std::txnName(StdTxn(t));
        f << sys << ',' << offered << ',' << nm << ',' << c << ',' << a << ','
          << depart::quantileOf(lat, .5) << ',' << depart::quantileOf(lat, .95) << ','
          << depart::quantileOf(e2e, .5) << ',' << depart::quantileOf(e2e, .95) << ','
          << (c ? double(ops) / c : 0.0) << '\n';
        if (c || a)
            std::printf("  %-12s %10llu %8llu %8.1f %8.1f %10.1f\n", nm, c, a, depart::quantileOf(lat, .5),
                        depart::quantileOf(lat, .95), depart::quantileOf(e2e, .95));
    }
}

static int runMain(int argc, char** argv) {
    const Args A = parse(argc, argv);
    if (const char* e = std::getenv("TPCC_SL_SYNOPSIS"); e && std::string(e) == "1") {
        std::cerr << "TPCC_SL_SYNOPSIS=1: DeFlex does not use any synopsis; unset it.\n";
        return 2;
    }
    const int W = std::max(1, int(A.W));
    std::cout << "allocator: " << (dlsym(RTLD_DEFAULT, "mallctl") ? "jemalloc" : "glibc malloc") << "\n";
    const uint32_t bread = uint32_t(A.bread), bwrite = uint32_t(A.bwrite);

    // ── 1. load all 9 tables (SidePart's key functions) ────────────────────
    std::vector<Table> T;
    auto add = [&](TpccTable id, const char* nm, const char* file, size_t nc,
                   std::function<ObjectKey(uint32_t, const std::string&)> kf) {
        Table t; t.id = id; t.name = nm; t.file = file; t.ncols = nc; t.key = std::move(kf); T.push_back(std::move(t));
    };
    add(TpccTable::WAREHOUSE, "WAREHOUSE", "warehouse.csv", 9,
        [](uint32_t, const std::string& r) { return key::warehouse(csvU(r, 0)); });
    add(TpccTable::DISTRICT, "DISTRICT", "district.csv", 11,
        [](uint32_t, const std::string& r) { return key::district(csvU(r, 1), csvU(r, 0)); });
    add(TpccTable::CUSTOMER, "CUSTOMER", "customer.csv", 21,
        [](uint32_t, const std::string& r) { return key::customer(csvU(r, 2), csvU(r, 1), csvU(r, 0)); });
    add(TpccTable::HISTORY, "HISTORY", "history.csv", 8,
        [](uint32_t i, const std::string& r) { return key::history(csvU(r, 4), csvU(r, 3), uint64_t(i) + 1); });
    add(TpccTable::NEW_ORDER, "NEW_ORDER", "new_order.csv", 3,
        [](uint32_t, const std::string& r) { return tpcc_key::newOrder(csvU(r, 2), csvU(r, 1), csvU(r, 0)); });
    add(TpccTable::ORDERS, "ORDERS", "order.csv", 8,
        [](uint32_t, const std::string& r) { return tpcc_key::orders(csvU(r, 2), csvU(r, 1), csvU(r, 0)); });
    add(TpccTable::ORDER_LINE, "ORDER_LINE", "order_line.csv", 10,
        [](uint32_t, const std::string& r) { return tpcc_key::orderLine(csvU(r, 2), csvU(r, 1), csvU(r, 0), csvU(r, 3)); });
    add(TpccTable::ITEM, "ITEM", "item.csv", 5,
        [](uint32_t, const std::string& r) { return tpcc_key::item(csvU(r, 0)); });
    add(TpccTable::STOCK, "STOCK", "stock.csv", 17,
        [](uint32_t, const std::string& r) { return tpcc_key::stock(csvU(r, 1), csvU(r, 0)); });

    std::cout << "TPC-C on DeFlex   data=" << A.data << "  W=" << W << "  mix=" << A.mix << "  business_txns="
              << int(A.txns) << "  offered=" << A.offered << " txn/s  bread=" << bread << "  bwrite=" << bwrite
              << "  R=" << int(A.R) << "\n\n";
    size_t max_len = 0, total = 0;
    for (auto& t : T) {
        t.rows = readRows(A.data + "/" + t.file);
        if (t.rows.empty() || numCols(t.rows[0]) != t.ncols) {
            std::cerr << t.file << ": expected " << t.ncols << " columns, got "
                      << (t.rows.empty() ? 0 : numCols(t.rows[0])) << "\n";
            return 1;
        }
        for (const auto& r : t.rows) max_len = std::max(max_len, r.size());
        total += t.rows.size();
        std::cout << "  loaded " << std::left << std::setw(11) << t.name << t.rows.size() << " rows\n";
    }
    {
        uint32_t wmax = 0;
        for (const auto& r : T[0].rows) wmax = std::max(wmax, csvU(r, 0));
        if (int(wmax) != W) { std::cerr << "data has " << wmax << " warehouses but --warehouses " << W << "\n"; return 1; }
    }
    const uint32_t record_bytes = A.record_bytes > 0 ? uint32_t(A.record_bytes) : uint32_t(max_len + 64);
    std::cout << "  " << total << " rows, longest " << max_len << " B -> record_bytes " << record_bytes << "\n";

    // ── 2. DeFlex store ────────────────────────────────────────────────────
    DeFlexStoreConfig dc;
    dc.C = uint32_t(A.C); dc.alpha = A.alpha; dc.b = uint32_t(A.b); dc.evict_every = uint32_t(A.evict_every);
    dc.eta = A.eta; dc.kappa = uint32_t(A.kappa); dc.eps_root = A.eps; dc.in_place = A.in_place != 0; dc.max_sweeping = uint32_t(A.max_sweeping);
    dc.merge_writes = A.merge_writes != 0;
    dc.query_slots = A.query_slots > 0 ? uint32_t(A.query_slots)
                   : dc.merge_writes ? bread + bwrite : std::max(bread, bwrite);
    dc.q_max = A.qmax > 0 ? uint32_t(A.qmax) : bwrite;
    dc.record_bytes = record_bytes; dc.init_fill = A.init_fill; dc.seed = uint64_t(A.seed);
    dc.Z = uint32_t(A.Z); dc.leaves_div = uint32_t(A.leaves_div); dc.sp_threads = unsigned(A.sp_threads);
    dc.parallel_shards = A.parallel != 0;
    dc.skip_empty = A.skip_empty != 0;
    dc.cache_levels = uint32_t(A.cache_levels);
    dc.ring_shards = A.ring != 0;
    dc.ring_Z = uint32_t(A.ring_z); dc.ring_S = uint32_t(A.ring_s); dc.ring_A = uint32_t(A.ring_a);
    dc.calls_per_epoch = uint32_t(A.R) + 1;   // engine epoch = R read sub-epochs + write batch
    dc.async_flush = A.async_flush != 0;
    dc.netFromEnv();
    {   // --sp-nodes: shards on remote deflex_sp_server nodes (real network)
        std::stringstream ss(A.sp_nodes);
        for (std::string x; std::getline(ss, x, ',');) if (!x.empty()) dc.sp_nodes.push_back(x);
    }
    DeFlexStore store(dc);
    {
        const auto t0 = std::chrono::steady_clock::now();
        std::vector<std::pair<ObjectKey, std::string>> rows;
        rows.reserve(total);
        for (auto& t : T)
            for (uint32_t i = 0; i < t.rows.size(); ++i) rows.push_back({t.key(i, t.rows[i]), t.rows[i]});
        store.load(rows);
        std::cout << "  DeFlex: C=" << dc.C << " alpha=" << dc.alpha << " b=" << dc.b << " W(evict)=" << dc.evict_every
                  << " eta=" << dc.eta << " kappa=" << dc.kappa << " eps_root=" << dc.eps_root << " in_place=" << dc.in_place << "  L_q=" << store.resolveListLen()
                  << " q_max=" << store.qMax() << "  S0=" << store.initialShards() << " shards ("
                  << (dc.ring_shards ? "Ring ORAM (RingCore, as the Obladi baseline) Z=" + std::to_string(dc.ring_Z) + " S=" +
                                           std::to_string(dc.ring_S) + " A=" + std::to_string(dc.ring_A) +
                                           ", write-back once per engine epoch"
                                     : "Path ORAM Z=" + std::to_string(dc.Z) + ", leaves=C/" + std::to_string(dc.leaves_div) +
                                           ", treetop cached levels=" + std::to_string(dc.cache_levels))
                  << ")  load "
                  << std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count() << " s\n";
        std::cout << "  network: " << store.describeNet() << "\n";
    }

    // ── 3. proxy indexes + workload (SidePart, unchanged) ──────────────────
    auto s = std::make_shared<StdCtx>();
    s->idx.build(T[2].rows, T[5].rows, T[4].rows);
    s->items = uint32_t(T[7].rows.size());
    s->hist_base = T[3].rows.size() + 1;
    if (const char* e = std::getenv("TPCC_ESCROW")) s->escrow = std::string(e) != "0";
    // s->sl_synopsis stays nullptr: no synopsis in DeFlex.
    std::cout << "  Payment escrow (W_YTD/D_YTD): " << (s->escrow ? "on" : "off")
              << "   Stock-Level: exact, through DeFlex (no synopsis)\n";

    tpcc_std::Config gc;
    gc.warehouses = W;
    gc.items = int(s->items);
    if (A.mix == "no_pay") gc.weight = {45.0 / 88.0, 43.0 / 88.0, 0.0, 0.0, 0.0};
    tpcc_std::Generator gen(gc, uint64_t(A.seed));
    const auto reqs = gen.generate(int(A.txns));
    const auto counts = gen.counts(int(A.txns));
    s->resetAssigned(reqs.size());
    std::vector<txn> requests;
    requests.reserve(reqs.size());
    for (size_t i = 0; i < reqs.size(); ++i) {
        txn t;
        t.txn_type = tid(reqs[i].type);
        t.params = reqs[i].params;
        t.params.push_back(int64_t(i));   // tag
        requests.push_back(std::move(t));
    }
    std::cout << "  " << int(A.txns) << " business txns -> " << requests.size() << " DB txns (NewOrder " << counts[0]
              << ", Payment " << counts[1] << ", OrderStatus " << counts[2] << ", Delivery " << counts[3]
              << " x10, StockLevel " << counts[4] << ")\n";

    // ── 4. engine on DeFlex ────────────────────────────────────────────────
    MultiRingORAM_Servers mrs;
    // every storage call is timed (profile: storage time per SidePart epoch)
    struct CallRec { double ms; uint32_t ops; bool write; };
    std::vector<CallRec> calls;
    mrs.setBackend([&store, &calls, bwrite](const std::vector<Operat>& ops, uint32_t bs, bool pad, bool) {
        const auto c0 = std::chrono::steady_clock::now();
        ExecutionResult er = store.execute(ops, bs, pad);
        calls.push_back({std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - c0).count(),
                         uint32_t(ops.size()), bs == bwrite});
        return er;
    });
    EpochConfig cfgE;
    cfgE.R = uint32_t(A.R); cfgE.bread = bread; cfgE.bwrite = bwrite; cfgE.sub_epoch_ms = uint32_t(A.sub_ms);
    cfgE.pad_batches = true;
    cfgE.pad_uncontacted_shards = false;
    cfgE.per_server_capacity = true;      // one logical store: bread / bwrite slots per DeFlex epoch
    cfgE.enforce_batch_capacity = true;
    cfgE.late_reads = A.late_reads != 0;
    cfgE.park_when_full = A.park_full != 0;
    if (A.park_full) {
        cfgE.write_admit_cap = uint32_t(A.write_cap);
        cfgE.write_estimate = [](const txn& t) -> uint32_t {
            switch (StdTxn(int(t.txn_type) - 1)) {
                case StdTxn::NEW_ORDER: return t.params.size() > 3 ? uint32_t(3 + 2 * t.params[3]) : 33;
                case StdTxn::PAYMENT:   return 4;    // CUSTOMER, HISTORY, W/D increments
                case StdTxn::DELIVERY:  return 18;   // NEW_ORDER, ORDERS, <=15 ORDER_LINE, CUSTOMER
                default:                return 0;    // OrderStatus, StockLevel: read-only
            }
        };
    }

    s->cx = std::make_shared<depart::DePartContext>();
    s->cx->route = [](const ObjectKey&) { return 0; };
    s->cx->fmt.tuple_width = record_bytes;
    if (s->sl_synopsis) { std::cerr << "internal: synopsis set\n"; return 2; }

    TxnEngine engine;
    registerStdTypes(engine, s);

    std::atomic<uint64_t> no_rollback{0}, no_ok{0}, dl_skipped{0};
    depart::DriverOptions opt;
    opt.offered_txn_s = A.offered;
    opt.max_retries   = uint32_t(A.max_retries);
    opt.max_epochs    = 1000000;
    opt.results_csv   = A.out + "_attempts.csv";
    opt.n_shards      = 1;
    opt.on_result = [s, &no_rollback, &no_ok, &dl_skipped](const txn& t, bool committed) {
        if (!committed) return;
        switch (onCommitted(*s, t)) {
            case CommitKind::NEWORDER_OK:       ++no_ok; break;
            case CommitKind::NEWORDER_ROLLBACK: ++no_rollback; break;
            case CommitKind::DELIVERY_SKIPPED:  ++dl_skipped; break;
            default: break;
        }
    };

    QueriesReceiving qr;
    if (A.district_sched != 0) {
        // hot row = DISTRICT (w, d): New-Order writes D_NEXT_O_ID, Delivery
        // reads it with a read marker and works on the district's oldest
        // order.  Payment (escrow, stable reads) never conflicts on it: key 0.
        // A txn is deferred only while a later start still leaves it enough
        // read rounds: New-Order needs 1, Delivery 2 (3 when the index runs
        // dry, rare).  sub = 0-based sub-epoch; rounds left now = R - sub.
        const uint32_t Rr = uint32_t(A.R);
        // --district-sched 2: also every STOCK row a New-Order writes
        // (params: w, d, c, ol_cnt, rbk, {i_id, supply_w, qty} x ol_cnt).
        const bool stock_keys = A.district_sched == 2;
        const bool no_keys    = A.district_sched != 3;
        qr.setAdmissionKeys([stock_keys, no_keys](const txn& t, uint32_t, std::vector<uint64_t>& out, uint32_t& hold) {
            const auto& p = t.params;
            auto district = [](int64_t w, int64_t d) { return (uint64_t(1) << 60) | (uint64_t(w) << 16) | uint64_t(d); };
            auto stock    = [](int64_t w, int64_t i) { return (uint64_t(2) << 60) | (uint64_t(w) << 24) | uint64_t(i); };
            // Deliveries of one district conflict with EACH OTHER (both update
            // the district's oldest ORDERS / NEW_ORDER rows), not with New-Order
            // (measured: New-Order aborts on DISTRICT, Delivery on ORDERS), so
            // they get their own per-district lane key.
            auto dlane    = [](int64_t w, int64_t d) { return (uint64_t(3) << 60) | (uint64_t(w) << 16) | uint64_t(d); };
            switch (StdTxn(int(t.txn_type) - 1)) {
                case StdTxn::NEW_ORDER: {          // 1 read round
                    if (p.size() < 5 || !no_keys) return;
                    out.push_back(district(p[0], p[1]));
                    if (stock_keys) {
                        const int64_t n = p[3];
                        for (int64_t j = 0; j < n && size_t(5 + 3 * j + 1) < p.size(); ++j)
                            out.push_back(stock(p[5 + 3 * j + 1], p[5 + 3 * j]));
                    }
                    hold = 1;
                    return;
                }
                case StdTxn::DELIVERY:             // 2 read rounds: writes land after round 2
                    if (p.size() < 3) return;
                    out.push_back(dlane(p[0], p[2]));
                    hold = 2;
                    return;
                // read-only multi-round txns: no key, but admitted only while
                // enough read rounds are left (else they end UNFINISHED)
                case StdTxn::ORDER_STATUS: hold = 3; return;   // 2, 3 when the district has in-epoch orders (usual)
                case StdTxn::STOCK_LEVEL:  hold = 3; return;
                default: return;
            }
        }, Rr);
        std::cout << "  conflict-aware admission: " << (A.district_sched == 3 ? "one Delivery per district" : "one New-Order/Delivery per district") << (A.district_sched == 2 ? " and per STOCK row" : "") << " per read sub-epoch\n";
    }
    {
        const long dl = A.drain_limit >= 0 ? long(A.drain_limit) : (A.park_full ? long(bread / 4) : 0);
        qr.set_drain_limit(size_t(dl));
        if (dl) std::cout << "  intake: at most " << dl << " txns taken per read sub-epoch\n";
    }
    if (A.late_reads) std::cout << "  late-bound reads: on\n";
    if (A.park_full)  std::cout << "  park when the read batch is full: on\n";
    auto stats = depart::runDePartBenchmark(qr, mrs, cfgE, engine, requests, opt);
    if (store.pendingWrites()) {                  // last epoch's staged writes
        const auto f = store.flush();
        if (!f.success) std::cerr << "final flush failed: " << f.error_message << "\n";
    }
    if (A.park_full)
        std::cout << "  park-full: " << qr.givenBack() << " admissions waited for a later read sub-epoch (read batch full)\n";
    if (A.district_sched != 0)
        std::cout << "  conflict-aware admission: deferred " << qr.deferredAdmissions() << " admissions within an epoch, "
                  << qr.carriedAdmissions() << " to the next epoch\n";

    // ── 5. report (SidePart's files and columns) ───────────────────────────
    const std::string sys = "deflex";
    const double min = stats.elapsed_ms / 60000.0;
    const double tpmC = min > 0 ? double(no_ok + no_rollback) / min : 0;
    const auto& ds = store.stats();
    std::cout << "\n[deflex] epochs=" << stats.epochs << "  committed=" << stats.committed << "  gave_up=" << stats.gave_up
              << "  dropped=" << stats.dropped << "  elapsed_s=" << stats.elapsed_ms / 1000
              << "  committed_tps=" << stats.throughput_tps() << "\n"
              << "  tpmC=" << tpmC << "  (NewOrder ok=" << no_ok << ", rolled back=" << no_rollback
              << ")  delivery districts skipped=" << dl_skipped << "  empty reads=" << s->bad_rows << "\n";
    {
        double store_ms = 0;
        for (const auto& p : store.profile()) store_ms += p.total_ms;
        const double sleep_ms = double(stats.epochs) * cfgE.R * cfgE.sub_epoch_ms;
        std::cout << "  time split: DeFlex store " << store_ms / 1000 << " s, intake windows " << sleep_ms / 1000
                  << " s, intake processing " << qr.collectMs() / 1000 << " s, engine/driver rest "
                  << (stats.elapsed_ms - store_ms - sleep_ms - qr.collectMs()) / 1000 << " s\n";
    }
    {
        struct rusage ru{};
        getrusage(RUSAGE_SELF, &ru);
        std::cout << "  peak RSS: " << double(ru.ru_maxrss) / (1024.0 * 1024.0) << " GB\n";
    }
    std::cout << "  abort reasons:";
    for (auto& [r, n] : stats.aborts_by_reason) std::cout << " " << toString(r) << "=" << n;
    std::cout << "\n";
    writeTypesCsv(stats, A.out + "_types.csv", sys, A.offered);

    double hot_sum = 0, imb_sum = 0; uint64_t active = 0, rounds_rej = 0, rej_slots = 0;
    {
        std::ofstream f(A.out + "_rounds.csv");
        f << "epoch,round,shard,real,rejected\n";
        for (const auto& rl : stats.read_rounds_load) {
            uint64_t tot = 0, rej = 0; uint32_t hot = 0, dmax = 0;
            for (size_t i = 0; i < rl.real.size(); ++i) {
                f << rl.epoch << ',' << rl.round << ',' << i << ',' << rl.real[i] << ',' << rl.rejected[i] << '\n';
                const uint32_t d = rl.real[i] + rl.rejected[i];
                tot += d; rej += rl.rejected[i];
                hot = std::max(hot, rl.real[i]); dmax = std::max(dmax, d);
            }
            if (tot == 0) continue;
            ++active; hot_sum += hot;
            imb_sum += double(dmax) / (double(tot) / double(rl.real.size()));
            if (rej > 0) ++rounds_rej;
            rej_slots += rej;
        }
    }
    const double hot_mean = active ? hot_sum / active : 0, imb_mean = active ? imb_sum / active : 0;
    const double rej_frac = active ? double(rounds_rej) / active : 0;
    uint64_t fan_n = 0, fan_sum = 0, fan_one = 0;
    for (size_t i = 0; i < stats.txn_fanout_hist.size(); ++i) {
        fan_n += stats.txn_fanout_hist[i]; fan_sum += i * stats.txn_fanout_hist[i];
        if (i == 1) fan_one = stats.txn_fanout_hist[i];
    }
    const double fan_mean = fan_n ? double(fan_sum) / fan_n : 0, fan_single = fan_n ? double(fan_one) / fan_n : 0;
    const double rr = stats.read_rounds ? double(stats.read_contacted) / stats.read_rounds : 0;
    const double wr = stats.write_rounds ? double(stats.write_contacted) / stats.write_rounds : 0;
    std::cout << std::fixed << std::setprecision(2) << "  read load: " << hot_mean << " / " << bread
              << " slots per read sub-epoch, rounds with READ_BATCH_FULL " << 100 * rej_frac << "%, refused slots "
              << rej_slots << "\n";
    {
        std::ofstream f(A.out + "_summary.csv");
        f << "system,k,W,offered_txn_s,bread,bwrite,elapsed_ms,epochs,committed,committed_tps,tpmC,"
             "neworder_ok,neworder_rollback,delivery_skipped,gave_up,dropped,shards_per_read_round,"
             "shards_per_write_round,slots_sent,slots_per_committed_txn,empty_reads,escrow,"
             "read_hot_shard_slots,read_imbalance,read_rounds_rejected_frac,read_rejected_slots,"
             "txn_shards_mean,txn_single_shard_frac,sl_synopsis,sl_eps,sl_queries,sl_releases,sl_mean_abs_err,sl_mean_exact,"
             "sl_sens,sl_mean_abs_err_noise,wh_per_part\n";
        f << sys << ',' << store.shards() << ',' << W << ',' << A.offered << ',' << bread << ',' << bwrite << ','
          << stats.elapsed_ms << ',' << stats.epochs << ',' << stats.committed << ',' << stats.throughput_tps() << ','
          << tpmC << ',' << no_ok << ',' << no_rollback << ',' << dl_skipped << ',' << stats.gave_up << ','
          << stats.dropped << ',' << rr << ',' << wr << ',' << stats.slots_sent << ','
          << (stats.committed ? double(stats.slots_sent) / stats.committed : 0) << ',' << s->bad_rows << ','
          << (s->escrow ? 1 : 0) << ',' << hot_mean << ',' << imb_mean << ',' << rej_frac << ',' << rej_slots << ','
          << fan_mean << ',' << fan_single << ",0,0,0,0,0,0,0,0,0\n";
    }
    {
        std::ofstream f(A.out + "_epochs.csv");
        f << "epoch,epoch_ms\n";
        for (size_t e = 0; e < stats.epoch_ms.size(); ++e) f << (e + 1) << ',' << stats.epoch_ms[e] << '\n';
    }
    const double dE = std::max<double>(1.0, double(store.deflexEpochs()));
    {
        std::ofstream f(A.out + "_deflex.csv");
        f << "system,W,offered_txn_s,mix,C,alpha,b,evict_every,eta,kappa,eps_root,L_q,q_max,record_bytes,"
             "shards_init,shards_final,merges,deflex_epochs,sp_ops,real_ops,pad_ops,reads,updates,inserts,"
             "storage_rounds_per_deflex_epoch,mbytes_per_deflex_epoch,net_ms_per_deflex_epoch,compute_ms_per_deflex_epoch,"
             "evictions,peak_qp_stash,peak_shard_stash,failed_calls,truncated_values,rtt_ms,bw_mbps,skip_empty,skipped_calls,"
             "count_write_bytes\n";
        f << sys << ',' << W << ',' << A.offered << ',' << A.mix << ',' << dc.C << ',' << dc.alpha << ',' << dc.b << ','
          << dc.evict_every << ',' << dc.eta << ',' << dc.kappa << ',' << dc.eps_root << ',' << store.resolveListLen() << ','
          << store.qMax() << ',' << record_bytes << ',' << store.initialShards() << ',' << store.shards() << ','
          << store.merges() << ',' << store.deflexEpochs() << ',' << store.spOps() << ',' << ds.real_ops << ','
          << ds.pad_ops << ',' << ds.reads << ',' << ds.updates << ',' << ds.inserts << ','
          << ds.storage_rounds / dE << ',' << ds.bytes / dE / 1e6 << ',' << ds.net_ms / dE << ',' << ds.compute_ms / dE << ','
          << ds.evictions << ',' << ds.peak_qp_stash << ',' << ds.peak_shard_stash << ',' << ds.failed_calls << ','
          << ds.truncated_values << ',' << dc.rtt_ms << ',' << dc.bw_mbps << ',' << (dc.skip_empty ? 1 : 0) << ','
          << ds.skipped_empty << ',' << (dc.count_write_bytes ? 1 : 0) << '\n';
    }
    std::cout << "  DeFlex: " << store.deflexEpochs() << " DeFlex epochs, shards " << store.initialShards() << " -> "
              << store.shards() << ", merges " << store.merges() << ", idle sub-epochs skipped " << ds.skipped_empty
              << "; per DeFlex epoch: "
              << ds.storage_rounds / dE << " storage rounds, " << ds.bytes / dE / 1e6 << " MB, network "
              << ds.net_ms / dE << " ms, compute " << ds.compute_ms / dE << " ms\n"
              << "  peak QP stash " << ds.peak_qp_stash << ", peak shard stash " << ds.peak_shard_stash
              << ", failed dispatches " << ds.failed_calls << ", possibly truncated values " << ds.truncated_values << "\n"
              << "Wrote " << A.out << "_{summary,types,attempts,epochs,rounds,deflex}.csv\n";

    // ── 6. profile ─────────────────────────────────────────────────────────
    // (a) per SidePart epoch: intake windows / storage / engine.  The engine
    //     calls executeOramOps R times (read sub-epochs) + once (write batch)
    //     per epoch, so calls are grouped R+1 at a time.
    const uint32_t Rn = uint32_t(A.R);
    const double intake_ms = double(Rn) * A.sub_ms;     // read sub-epoch collection windows (nominal)
    const bool grouped = calls.size() == stats.epoch_ms.size() * (Rn + 1);
    if (!grouped)
        std::cout << "  [profile] note: " << calls.size() << " storage calls for " << stats.epoch_ms.size()
                  << " epochs (expected R+1 per epoch); per-epoch split uses totals only\n";
    double sum_storage = 0, sum_read_st = 0, sum_write_st = 0, sum_engine = 0, sum_epoch = 0;
    {
        std::ofstream f(A.out + "_profile_epochs.csv");
        f << "epoch,epoch_ms,intake_windows_ms,storage_read_ms,storage_write_ms,engine_ms\n";
        for (size_t e = 0; e < stats.epoch_ms.size(); ++e) {
            double rd = 0, wr2 = 0;
            if (grouped)
                for (uint32_t k = 0; k <= Rn; ++k) {
                    const CallRec& c = calls[e * (Rn + 1) + k];
                    (k == Rn ? wr2 : rd) += c.ms;
                }
            const double eng = std::max(0.0, stats.epoch_ms[e] - rd - wr2 - intake_ms);
            sum_storage += rd + wr2; sum_read_st += rd; sum_write_st += wr2; sum_engine += eng; sum_epoch += stats.epoch_ms[e];
            f << (e + 1) << ',' << stats.epoch_ms[e] << ',' << intake_ms << ',' << rd << ',' << wr2 << ',' << eng << '\n';
        }
    }
    if (!grouped) {
        for (const auto& c : calls) { sum_storage += c.ms; (c.write ? sum_write_st : sum_read_st) += c.ms; }
        sum_epoch = 0; for (double x : stats.epoch_ms) sum_epoch += x;
        sum_engine = std::max(0.0, sum_epoch - sum_storage - intake_ms * stats.epoch_ms.size());
    }
    // (b) per DeFlex epoch: QP planning, resolve, SP ORAM, eviction, network
    DeFlexEpochProfile tot;
    double qpt[10] = {0};
    uint64_t peak_stash_qp = 0;
    {
        std::ofstream f(A.out + "_profile_deflex.csv");
        f << "call,kind,real_ops,padded_ops,evicted,shards,qp_plan_ms,resolve_ms,resolve_sp_max_ms,access_ms,"
             "access_sp_max_ms,net_access_ms,evict_ms,evict_sp_max_ms,net_evict_ms,control_ms,net_other_ms,"
             "bytes_access,bytes_evict,storage_rounds_access,storage_rounds_evict,total_ms,"
             "qp_provision,qp_resolve_build,qp_resolve_round,qp_dedup,qp_plan,qp_access_round,qp_apply,"
             "qp_evict_plan,qp_evict_round,qp_evict_finish,qp_stash,qp_probes,qp_plan_ops\n";
        for (const auto& p : store.profile()) {
            f << p.call << ',' << (p.write_call ? "write" : "read") << ',' << p.real << ',' << p.padded << ','
              << p.evicted << ',' << p.shards << ',' << p.qp_plan_ms << ',' << p.resolve_ms << ',' << p.resolve_sp_max_ms << ','
              << p.access_ms << ',' << p.access_sp_max_ms << ',' << p.net_access_ms << ',' << p.evict_ms << ','
              << p.evict_sp_max_ms << ',' << p.net_evict_ms << ',' << p.control_ms << ',' << p.net_other_ms << ','
              << p.bytes_access << ',' << p.bytes_evict << ',' << p.storage_rounds_access << ','
              << p.storage_rounds_evict << ',' << p.total_ms << ',' << p.qp_provision << ',' << p.qp_resolve_build << ','
              << p.qp_resolve_round << ',' << p.qp_dedup << ',' << p.qp_plan << ',' << p.qp_access_round << ','
              << p.qp_apply << ',' << p.qp_evict_plan << ',' << p.qp_evict_round << ',' << p.qp_evict_finish << ','
              << p.qp_stash << ',' << p.qp_probes << ',' << p.qp_plan_ops << '\n';
            qpt[0] += p.qp_provision; qpt[1] += p.qp_resolve_build; qpt[2] += p.qp_resolve_round; qpt[3] += p.qp_dedup;
            qpt[4] += p.qp_plan; qpt[5] += p.qp_access_round; qpt[6] += p.qp_apply; qpt[7] += p.qp_evict_plan;
            qpt[8] += p.qp_evict_round; qpt[9] += p.qp_evict_finish; peak_stash_qp = std::max(peak_stash_qp, p.qp_stash);
            tot.qp_plan_ms += p.qp_plan_ms; tot.resolve_ms += p.resolve_ms; tot.access_ms += p.access_ms;
            tot.access_sp_max_ms += p.access_sp_max_ms; tot.net_access_ms += p.net_access_ms;
            tot.evict_ms += p.evict_ms; tot.evict_sp_max_ms += p.evict_sp_max_ms; tot.net_evict_ms += p.net_evict_ms;
            tot.control_ms += p.control_ms; tot.net_other_ms += p.net_other_ms + p.net_qpsp_ms;
            tot.bytes_access += p.bytes_access; tot.bytes_evict += p.bytes_evict; tot.total_ms += p.total_ms;
            tot.real += p.real; tot.padded += p.padded;
        }
    }
    // (c) aborts and give-ups from the per-attempt CSV (final reason of every txn that gave up)
    std::map<std::string, uint64_t> abort_reason, gaveup_reason;
    std::map<uint64_t, std::string> last_reason;
    std::map<uint64_t, bool> ok;
    std::map<uint64_t, uint64_t> attempts_per_epoch;
    {
        std::ifstream f(A.out + "_attempts.csv");
        std::string line;
        std::getline(f, line);
        while (std::getline(f, line)) {
            std::vector<std::string> c; std::string x; std::stringstream ss(line);
            while (std::getline(ss, x, ',')) c.push_back(x);
            if (c.size() < 6) continue;
            const uint64_t ep = std::stoull(c[0]), id = std::stoull(c[1]);
            ++attempts_per_epoch[ep];
            if (c[4] == "1") ok[id] = true;
            else { ++abort_reason[c[5]]; last_reason[id] = c[5]; if (!ok.count(id)) ok[id] = false; }
        }
        for (auto& [id, good] : ok) if (!good) ++gaveup_reason[last_reason[id]];
    }
    // (d) queue waiting: arrival -> first admission (e2e - latency, same committed txn)
    std::vector<double> qwait, svc;
    for (const auto& [ty, lat] : stats.latency_ms_by_type) {
        auto it = stats.e2e_latency_ms_by_type.find(ty);
        if (it == stats.e2e_latency_ms_by_type.end()) continue;
        for (size_t i = 0; i < lat.size() && i < it->second.size(); ++i) {
            qwait.push_back(std::max(0.0, it->second[i] - lat[i])); svc.push_back(lat[i]);
        }
    }
    const double E = std::max<double>(1.0, double(stats.epoch_ms.size()));
    const double bytes_tot = double(tot.bytes_access + tot.bytes_evict);
    uint64_t aborted_attempts = 0; for (auto& [r, n] : abort_reason) aborted_attempts += n;
    auto rs = [&](const std::map<std::string, uint64_t>& m) {
        std::string o; for (auto& [r, n] : m) o += (o.empty() ? "" : " ") + r + "=" + std::to_string(n); return o.empty() ? std::string("-") : o; };
    {
        std::ofstream f(A.out + "_profile.csv");
        f << "system,W,offered_txn_s,epochs,epoch_ms_mean,intake_windows_ms_per_epoch,engine_ms_per_epoch,"
             "storage_ms_per_epoch,storage_read_ms_per_epoch,storage_write_ms_per_epoch,deflex_epochs_run,"
             "qp_plan_ms_per_epoch,resolve_ms_per_epoch,sp_access_ms_per_epoch,net_access_ms_per_epoch,"
             "sp_evict_ms_per_epoch,net_evict_ms_per_epoch,control_ms_per_epoch,"
             "queue_wait_p50_ms,queue_wait_p95_ms,queue_wait_mean_ms,service_latency_p50_ms,"
             "committed,aborted_attempts,gave_up,dropped,aborts_READ_BATCH_FULL,aborts_WRITE_TOO_LATE,"
             "gave_up_READ_BATCH_FULL,gave_up_WRITE_TOO_LATE,attempts_per_epoch_mean,"
             "slot_utilization,mbytes_per_epoch,bytes_per_committed_txn\n";
        auto g = [](const std::map<std::string, uint64_t>& m, const char* k) { auto it = m.find(k); return it == m.end() ? 0ull : (unsigned long long)it->second; };
        double ape = 0; for (auto& [e, n] : attempts_per_epoch) ape += n; ape /= E;
        f << "deflex," << W << ',' << A.offered << ',' << stats.epoch_ms.size() << ',' << sum_epoch / E << ','
          << intake_ms << ',' << sum_engine / E << ',' << sum_storage / E << ',' << sum_read_st / E << ','
          << sum_write_st / E << ',' << store.profile().size() << ',' << tot.qp_plan_ms / E << ','
          << tot.resolve_ms / E << ',' << tot.access_ms / E << ',' << tot.net_access_ms / E << ','
          << tot.evict_ms / E << ',' << tot.net_evict_ms / E << ',' << (tot.control_ms + tot.net_other_ms) / E << ','
          << depart::quantileOf(qwait, .5) << ',' << depart::quantileOf(qwait, .95) << ','
          << (qwait.empty() ? 0.0 : std::accumulate(qwait.begin(), qwait.end(), 0.0) / qwait.size()) << ','
          << depart::quantileOf(svc, .5) << ',' << stats.committed << ',' << aborted_attempts << ',' << stats.gave_up << ','
          << stats.dropped << ',' << g(abort_reason, "READ_BATCH_FULL") << ',' << g(abort_reason, "WRITE_TOO_LATE") << ','
          << g(gaveup_reason, "READ_BATCH_FULL") << ',' << g(gaveup_reason, "WRITE_TOO_LATE") << ',' << ape << ','
          << (tot.padded ? double(tot.real) / tot.padded : 0.0) << ',' << bytes_tot / E / 1e6 << ','
          << (stats.committed ? bytes_tot / stats.committed : 0.0) << '\n';
    }
    std::printf("\n  ── profile (ms per SidePart epoch, mean over %zu epochs) ──\n", stats.epoch_ms.size());
    std::printf("  epoch total                         %9.1f\n", sum_epoch / E);
    std::printf("    intake windows (R x %.0f ms)        %9.1f\n", A.sub_ms, intake_ms);
    std::printf("    engine: stages + MVTSO validation  %9.1f\n", sum_engine / E);
    std::printf("    storage (DeFlex, all calls)        %9.1f   (read sub-epochs %.1f, write batch %.1f)\n",
                sum_storage / E, sum_read_st / E, sum_write_st / E);
    std::printf("      QP epoch planning                %9.1f\n", tot.qp_plan_ms / E);
    std::printf("      QP->SP resolve (probe round)     %9.1f\n", tot.resolve_ms / E);
    std::printf("      SP ORAM access (compute)         %9.1f   network %.1f\n", tot.access_ms / E, tot.net_access_ms / E);
    std::printf("      eviction (compute)               %9.1f   network %.1f\n", tot.evict_ms / E, tot.net_evict_ms / E);
    std::printf("      commit/control                   %9.1f\n", (tot.control_ms + tot.net_other_ms) / E);
    std::printf("    QueryProxy::runEpoch phases (ms per SidePart epoch; rounds include SP time):\n"
                "      provision %.1f | resolve list %.1f | resolve seal+round+merge %.1f | dedup %.1f | planEpoch %.1f\n"
                "      access build+seal+round+open %.1f | applyResults %.1f | evict plan %.1f round %.1f finish %.1f"
                " | peak QP stash %llu\n",
                qpt[0] / E, qpt[1] / E, qpt[2] / E, qpt[3] / E, qpt[4] / E, qpt[5] / E, qpt[6] / E, qpt[7] / E,
                qpt[8] / E, qpt[9] / E, (unsigned long long)peak_stash_qp);
    std::printf("  queue wait (arrival -> admission)    p50 %.0f  p95 %.0f ms;  service latency p50 %.0f ms\n",
                depart::quantileOf(qwait, .5), depart::quantileOf(qwait, .95), depart::quantileOf(svc, .5));
    std::printf("  attempts: committed %llu, aborted %llu [%s]\n", (unsigned long long)stats.committed,
                (unsigned long long)aborted_attempts, rs(abort_reason).c_str());
    std::printf("  gave up after %u retries: %llu, by final abort reason [%s]\n", opt.max_retries,
                (unsigned long long)stats.gave_up, rs(gaveup_reason).c_str());
    std::printf("  slot utilization (real / padded) %.1f%%, %.1f MB per epoch, %.2f MB per committed txn\n",
                100.0 * (tot.padded ? double(tot.real) / tot.padded : 0.0), bytes_tot / E / 1e6,
                stats.committed ? bytes_tot / stats.committed / 1e6 : 0.0);
    {   // where do write-time aborts happen? (txn type x table of the conflicting row)
        static const char* tbl[] = {"?", "WAREHOUSE", "DISTRICT", "CUSTOMER", "HISTORY", "NEW_ORDER",
                                    "ORDERS", "ORDER_LINE", "ITEM", "STOCK"};
        std::ofstream f(A.out + "_write_aborts.csv");
        f << "txn_type,table,reason,aborts\n";
        std::printf("  write-time aborts by txn type x table of the conflicting row:\n");
        for (const auto& [k, n] : writeAbortsByTypeTable()) {
            const auto [ty, tb, late] = k;
            const char* tn = (ty >= 1 && ty <= 5) ? tpcc_std::txnName(StdTxn(ty - 1)) : "?";
            const char* bn = (tb >= 0 && tb <= 9) ? tbl[tb] : "?";
            const char* rn = late ? "WRITE_TOO_LATE" : "INTERMEDIATE_OBSERVED";
            f << tn << ',' << bn << ',' << rn << ',' << n << '\n';
            std::printf("    %-11s %-11s %-22s %llu\n", tn, bn, rn, (unsigned long long)n);
        }
    }
    std::cout << "Wrote " << A.out << "_profile{,_epochs,_deflex,_write_aborts}.csv\n";
    return ds.failed_calls == 0 ? 0 : 3;
}

}  // namespace stdrun

int main(int argc, char** argv) {
    try { return stdrun::runMain(argc, argv); }
    catch (const std::exception& e) { std::cerr << "error: " << e.what() << "\n"; return 1; }
}
