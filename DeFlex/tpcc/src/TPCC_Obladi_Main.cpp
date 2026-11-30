// ============================================================================
// TPCC_Obladi_Main.cpp — TPC-C on the Obladi baseline (10/25/26).
//
// IDENTICAL to TPCC_DeFlex_Main.cpp above the storage interface: same
// workload generator, stage functions, EpochRunner (MVTSO, late-bound reads,
// conflict-aware admission, park-when-full, write budget), same driver and
// output files.  Only executeOramOps goes to ObladiStore (one batched Ring
// ORAM; parameters from Snoopy's Obladi baseline, see ObladiStore.h) instead
// of DeFlexStore.  All engine flags have the same names and defaults; DeFlex
// flags are accepted and ignored, so the same EXTRA string works for both.
//
// Obladi flags
//   --oram-z 100 --oram-s 196 --oram-a 168    Ring ORAM (Snoopy batch-500.json)
//   --extra-blocks 1000000   ORAM capacity = initial rows + this (inserts)
//   --oram-threads 0         crypto threads (0 = whole pool, same pool as DeFlex)
//   --storage host:port      ORAM storage on a remote obladi_storage_server (multi-machine)
//   --skip-empty 1           as DeFlex: 0 = every call is a full padded batch
//   --async-flush 0          1 = the epoch's write-back is encrypted in the background,
//                            overlapped with the next epoch (same option in tpcc_deflex)
// Output: <out>_{summary,types,attempts,epochs,rounds,profile,...}.csv with
// system = "obladi", plus <out>_obladi.csv (ORAM counters).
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
#include "DeFlexStore.h"   // DeFlexEpochProfile (profile aggregation only)
#include "ObladiStore.h"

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
    std::string data = "my_tpcc_input", out = "tpcc_obladi", mix = "no_pay", storage;
    double W = 4, txns = 2000, offered = 400, bread = 1024, bwrite = 2048, R = 4, sub_ms = 60, seed = 42;
    double C = 65536, alpha = 0.4, b = 60, evict_every = 10, eta = 0.25, kappa = 1, eps = 1, max_sweeping = 16;
    double qmax = 0, init_fill = 0.8, record_bytes = 0, Z = 4, leaves_div = 4, sp_threads = 1, parallel = 1, skip_empty = 1, query_slots = 0, cache_levels = 0, max_retries = 3, district_sched = 0, merge_writes = 0, late_reads = 0, park_full = 0, drain_limit = -1, write_cap = 0;
    double oram_z = 100, oram_s = 196, oram_a = 168, extra_blocks = 1000000, oram_threads = 0, async_flush = 0;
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
        {"--oram-z", &a.oram_z}, {"--oram-s", &a.oram_s}, {"--oram-a", &a.oram_a}, {"--extra-blocks", &a.extra_blocks}, {"--oram-threads", &a.oram_threads}, {"--async-flush", &a.async_flush}};
    for (int i = 1; i < argc; ++i) {
        const std::string f = argv[i];
        if (f == "-h" || f == "--help") { std::cout << "see the headers of tpcc/src/TPCC_Obladi_Main.cpp and TPCC_DeFlex_Main.cpp\n"; std::exit(0); }
        if (i + 1 >= argc) { std::cerr << "missing value for " << f << "\n"; std::exit(2); }
        if (f == "--data") { a.data = argv[++i]; continue; }
        if (f == "--out") { a.out = argv[++i]; continue; }
        if (f == "--mix") { a.mix = argv[++i]; continue; }
        if (f == "--storage") { a.storage = argv[++i]; continue; }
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
        std::cerr << "TPCC_SL_SYNOPSIS=1: no synopsis in this comparison; unset it.\n";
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

    std::cout << "TPC-C on Obladi   data=" << A.data << "  W=" << W << "  mix=" << A.mix << "  business_txns="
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

    // ── 2. Obladi store ────────────────────────────────────────────────────
    ObladiStoreConfig oc;
    oc.Z = uint32_t(A.oram_z); oc.S = uint32_t(A.oram_s); oc.A = uint32_t(A.oram_a);
    oc.extra_blocks = uint64_t(A.extra_blocks); oc.record_bytes = record_bytes; oc.seed = uint64_t(A.seed);
    oc.threads = unsigned(A.oram_threads); oc.skip_empty = A.skip_empty != 0;
    oc.async_flush = A.async_flush != 0;
    oc.calls_per_epoch = uint32_t(A.R) + 1;   // engine epoch = R read sub-epochs + write batch: one write-back
    oc.netFromEnv();
    oc.storage = A.storage;   // --storage host:port: ORAM slots on obladi_storage_server (real network)
    ObladiStore store(oc);
    {
        const auto t0 = std::chrono::steady_clock::now();
        std::vector<std::pair<ObjectKey, std::string>> rows;
        rows.reserve(total);
        for (auto& t : T)
            for (uint32_t i = 0; i < t.rows.size(); ++i) rows.push_back({t.key(i, t.rows[i]), t.rows[i]});
        store.load(rows);
        std::cout << "  Obladi: " << store.describe() << "  load "
                  << std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count() << " s\n";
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

    // ── 4. engine on Obladi ────────────────────────────────────────────────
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
    if (A.park_full)
        std::cout << "  park-full: " << qr.givenBack() << " admissions waited for a later read sub-epoch (read batch full)\n";
    if (A.district_sched != 0)
        std::cout << "  conflict-aware admission: deferred " << qr.deferredAdmissions() << " admissions within an epoch, "
                  << qr.carriedAdmissions() << " to the next epoch\n";

    // ── 5. report (SidePart's files and columns) ───────────────────────────
    const std::string sys = "obladi";
    const double min = stats.elapsed_ms / 60000.0;
    const double tpmC = min > 0 ? double(no_ok + no_rollback) / min : 0;
    const auto& ds = store.stats();
    std::cout << "\n[obladi] epochs=" << stats.epochs << "  committed=" << stats.committed << "  gave_up=" << stats.gave_up
              << "  dropped=" << stats.dropped << "  elapsed_s=" << stats.elapsed_ms / 1000
              << "  committed_tps=" << stats.throughput_tps() << "\n"
              << "  tpmC=" << tpmC << "  (NewOrder ok=" << no_ok << ", rolled back=" << no_rollback
              << ")  delivery districts skipped=" << dl_skipped << "  empty reads=" << s->bad_rows << "\n";
    {
        double store_ms = 0;
        for (const auto& p : store.profile()) store_ms += p.total_ms;
        const double sleep_ms = double(stats.epochs) * cfgE.R * cfgE.sub_epoch_ms;
        std::cout << "  time split: Obladi store " << store_ms / 1000 << " s, intake windows " << sleep_ms / 1000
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
        f << sys << ',' << 1 << ',' << W << ',' << A.offered << ',' << bread << ',' << bwrite << ','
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
    {
        std::ofstream f(A.out + "_obladi.csv");
        f << "system,W,offered_txn_s,mix,Z,S,A,leaves,levels,record_bytes,slot_bytes,calls,skipped_calls,accesses,"
             "real_ops,pad_ops,reads,updates,inserts,evictions,early_reshuffles,slot_reads,slot_writes,decrypts,encrypts,"
             "storage_rounds,mbytes,net_ms,compute_ms,read_ms,evict_ms,peak_stash,failed_calls,rtt_ms,bw_mbps,skip_empty\n";
        f << sys << ',' << W << ',' << A.offered << ',' << A.mix << ',' << oc.Z << ',' << oc.S << ',' << oc.A << ','
          << store.leaves() << ',' << store.levels() << ',' << record_bytes << ',' << store.slotBytes() << ','
          << ds.calls << ',' << ds.skipped_empty << ',' << ds.accesses << ',' << ds.real_ops << ',' << ds.pad_ops << ','
          << ds.reads << ',' << ds.updates << ',' << ds.inserts << ',' << ds.evictions << ',' << ds.reshuffles << ','
          << ds.slot_reads << ',' << ds.slot_writes << ',' << ds.decrypts << ',' << ds.encrypts << ','
          << ds.storage_rounds << ',' << ds.bytes / 1e6 << ',' << ds.net_ms << ',' << ds.compute_ms << ','
          << ds.read_ms << ',' << ds.evict_ms << ',' << ds.peak_stash << ',' << ds.failed_calls << ','
          << oc.rtt_ms << ',' << oc.bw_mbps << ',' << (oc.skip_empty ? 1 : 0) << '\n';
    }
    {
        const double nC = std::max<double>(1.0, double(store.profile().size()));
        std::cout << "  Obladi: " << store.profile().size() << " ORAM batches (" << ds.accesses << " accesses), "
                  << ds.evictions << " evictions, " << ds.reshuffles << " early reshuffles, idle sub-epochs skipped "
                  << ds.skipped_empty << "; per batch: " << double(ds.storage_rounds) / nC << " storage rounds, "
                  << double(ds.bytes) / nC / 1e6 << " MB, network " << ds.net_ms / nC << " ms, compute "
                  << ds.compute_ms / nC << " ms\n"
                  << "  peak stash " << ds.peak_stash << ", failed dispatches " << ds.failed_calls << "\n"
                  << "Wrote " << A.out << "_{summary,types,attempts,epochs,rounds,obladi}.csv\n";
    }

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
    // (b) per ORAM batch: path reads (+ early reshuffles), evictions, network
    DeFlexEpochProfile tot;
    double qpt[10] = {0};
    uint64_t peak_stash_qp = 0;
    {
        std::ofstream f(A.out + "_profile_obladi.csv");
        f << "call,kind,real_ops,padded_ops,evictions,reshuffles,read_ms,evict_ms,net_ms,bytes,rounds,stash,total_ms\n";
        for (const auto& p : store.profile()) {
            f << p.call << ',' << (p.write_call ? "write" : "read") << ',' << p.real << ',' << p.padded << ','
              << p.evictions << ',' << p.reshuffles << ',' << p.read_ms << ',' << p.evict_ms << ',' << p.net_ms << ','
              << p.bytes << ',' << p.rounds << ',' << p.stash << ',' << p.total_ms << '\n';
            tot.access_ms += p.read_ms; tot.evict_ms += p.evict_ms; tot.net_access_ms += p.net_ms;
            tot.bytes_access += p.bytes; tot.total_ms += p.total_ms; tot.real += p.real; tot.padded += p.padded;
            peak_stash_qp = std::max<uint64_t>(peak_stash_qp, p.stash);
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
        f << "obladi," << W << ',' << A.offered << ',' << stats.epoch_ms.size() << ',' << sum_epoch / E << ','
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
    std::printf("    storage (Obladi, all calls)        %9.1f   (read sub-epochs %.1f, write batch %.1f)\n",
                sum_storage / E, sum_read_st / E, sum_write_st / E);
    std::printf("      batches (reads, reshuffles, evictions, decrypt) %6.1f   network %.1f\n", tot.access_ms / E, tot.net_access_ms / E);
    std::printf("      epoch write-back (encrypt modified buckets) %6.1f\n", tot.evict_ms / E);
    std::printf("      peak stash %llu\n", (unsigned long long)peak_stash_qp);
    (void)qpt;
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
    std::cout << "Wrote " << A.out << "_profile{,_epochs,_obladi,_write_aborts}.csv\n";
    return ds.failed_calls == 0 ? 0 : 3;
}

}  // namespace stdrun

int main(int argc, char** argv) {
    try { return stdrun::runMain(argc, argv); }
    catch (const std::exception& e) { std::cerr << "error: " << e.what() << "\n"; return 1; }
}
