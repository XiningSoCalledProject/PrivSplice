#include <cstdio>
// ============================================================================
// YCSB_DeFlex_Main.cpp — YCSB (read / update) on DeFlex, NO transactions.
//
// For the comparison with Snoopy and OasisDB, which are key-value stores with
// per-key linearizability and no multi-key transactions.  SidePart's engine
// (EpochRunner / MVTSO, read sub-epochs + write batch) is NOT used: every
// DeFlex epoch is one DeFlexStore::execute() call built by this driver.
//
// Per-key semantics inside one epoch (what Snoopy's load balancer does):
//   * all requests on one key are collapsed into ONE slot (one ORAM access);
//   * several UPDATEs of a key: the last one to arrive wins;
//   * every READ of the key returns the key's value at the END of the epoch
//     (the winning update's value if the key was written in this epoch).
// All requests of an epoch complete together at its end, so they are mutually
// concurrent and this order is linearizable.  --dedup 0 (ablation) keeps the
// semantics but gives every duplicate request its own (dummy) slot, which is
// what OasisDB's PathORAM executor does for a key seen before in a batch.
//
// Every executed epoch carries exactly --epoch-slots slots (padded with dummy
// reads); an epoch with no request is skipped (DeFlex's skip_empty).
//
// Clients (in this process, no RPC):
//   --mode closed --inflight K   K outstanding requests; a client issues its
//                                next request when the previous one completes
//                                (OasisDB's -s, Snoopy's threads x batch)
//   --mode open --rate R         Poisson arrivals at R req/s (no coordinated
//                                omission: latency includes queueing)
//   --drain-s D                  (open) after the window, stop arrivals and keep
//                                running epochs for up to D s so that requests
//                                that arrived in the window still complete and
//                                count (no tail censoring); leftovers are
//                                reported as unfinished
//   --epoch-ms T                 an epoch starts at most every T ms (fixed
//                                schedule, like Snoopy's epoch_ms / OasisDB's
//                                batch timeout); 0 = back to back
//
// Shards: --shards E sets the shard capacity C so that DeFlex starts with
// exactly E shards (E a power of two); --sp-nodes spreads them over SP nodes
// (shard s on node (s-1) mod N, as in the TPC-C runs).
//
// Output (<out>_*.csv): summary (throughput, latency percentiles, overhead per
// request), epochs (one row per DeFlex epoch), lat (raw latencies, optional).
// ============================================================================
#include "DeFlexStore.h"
#include "DpOramStore.h"   // (11/05/26) DP-ORAM baseline: --system dporam
#include "MultiRingORAM_Servers.h"
#include "YcsbGen.h"

#include <sys/resource.h>

#include <algorithm>
#include <cstdlib>
#include <chrono>
#include <cmath>
#include <deque>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <numeric>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace {

constexpr uint16_t kYcsbTable = 100;

struct Args {
    // workload
    uint64_t records = 1000000;
    uint32_t value_bytes = 160;
    std::string dist = "zipfian";
    double theta = 0.99, read_prop = 0.5;
    std::string trace;               // replay this trace instead of generating
    uint64_t seed = 42;
    // clients
    std::string mode = "closed";
    uint32_t inflight = 4096;
    double rate = 10000;
    double epoch_ms = 0;
    double warmup_s = 5, duration_s = 30;
    double drain_s = 120;            // (11/06/26) open loop: drain the arrived requests after the window
    uint32_t epoch_slots = 4096;
    bool dedup = true, verify = false, dump_lat = false;
    std::string out = "ycsb_deflex";
    std::string window_hook;         // run "<hook> start|end <out>" at the window edges (node counters)
    // DeFlex
    uint32_t shards = 0;             // E (power of two); 0 = use --C
    uint32_t C = 0;
    double alpha = 0.4, init_fill = 0.8, eta = 0.25, eps = 1;
    uint32_t b = 60, evict_every = 10, kappa = 1, max_sweeping = 0;
    uint32_t ring = 1, ring_z = 100, ring_s = 196, ring_a = 168, flush_every = 1, async_flush = 0;
    uint32_t Z = 4, leaves_div = 4, sp_threads = 1, parallel = 1, cache_levels = 0;
    uint32_t in_place = 1;           // (v8.9 Def 3.17) 0 = v8.8 behaviour (always EXTRACT)
    std::string sp_nodes;
    // (11/05/26) system under test: deflex | dporam (Root ORAM over the same shards)
    std::string system = "deflex";
    uint32_t dp_writeback = 1, dp_pad = 1;
    // (11/05/26) growing database: vertical growth steps (0 = off), threshold, settling per window
    uint32_t grow_max = 0, settle_ex = 0, stop_at_max = 0;
    double alpha_grow = 0;
    // (11/08/26) multi-server growth: block placement, shard cap, DP-ORAM repartition step
    uint32_t shards_per_node = 0, max_shards = 0, repart_add = 0, init_shards = 0;
    uint64_t reserve_keys = 0;   // (11/09/26) final key count: size the QP key map once (no mid-run rehash)
};

void usage() {
    std::cerr <<
"ycsb_deflex [flags]\n"
"  workload : --records 1000000 --value-bytes 160 --dist zipfian|uniform --theta 0.99\n"
"             --read-prop 0.5 --seed 42 | --trace file.trc (from ycsb_trace)\n"
"  clients  : --mode closed --inflight 4096 | --mode open --rate 10000\n"
"             --epoch-ms 0 --epoch-slots 4096 --warmup-s 5 --duration-s 30 --drain-s 120 (open)\n"
"             --dedup 1 --verify 0 --dump-lat 0 --out ycsb_deflex --window-hook <script>\n"
"  DeFlex   : --shards E (power of 2) | --C cap   --alpha 0.4 --init-fill 0.8 --b 60\n"
"             --evict-every 10 --eta 0.25 --kappa 1 --eps 1 --in-place 1 --max-sweeping 0\n"
"             --ring 1 --ring-z 100 --ring-s 196 --ring-a 168 --flush-every 1 --async-flush 0\n"
"             --Z 4 --leaves-div 4 --sp-threads 1 --parallel 1 --cache-levels 0\n"
"             --sp-nodes ip:7100,ip:7100   (empty = all shards in this process)\n"
"  placement: --shards-per-node k (0 = round robin; k = block: shards 1..k on node 0, ...)  --max-shards M (0 = no cap)\n"
"             --repart-add k (dporam repartition S -> S+k; 0 = S -> 2S)  --init-shards S (dporam: start with exactly S subtrees, use with --C)\n"
"  growth   : --stop-at-max 1 (dporam: stop the run at C_max instead of repartitioning)  --grow-max G (0 = off) --alpha-grow a_g (< alpha) --settle-ex e_x   (inserts in the trace: ycsb_trace / YcsbOfficialTrace insertprop)\n"
"  system   : --system deflex|dporam   DP-ORAM: --dp-writeback 1 --dp-pad 1 (uses --shards/--C, --eps, ring flags)\n";
}

Args parse(int argc, char** argv) {
    Args a;
    for (int i = 1; i < argc; ++i) {
        const std::string k = argv[i];
        if (k == "-h" || k == "--help") { usage(); std::exit(0); }
        if (i + 1 >= argc) { usage(); throw std::runtime_error("missing value for " + k); }
        const std::string v = argv[++i];
        auto U = [&] { return uint32_t(std::stoul(v)); };
        auto D = [&] { return std::stod(v); };
        if (k == "--records") a.records = std::stoull(v);
        else if (k == "--value-bytes") a.value_bytes = U();
        else if (k == "--dist") a.dist = v;
        else if (k == "--theta") a.theta = D();
        else if (k == "--read-prop") a.read_prop = D();
        else if (k == "--trace") a.trace = v;
        else if (k == "--seed") a.seed = std::stoull(v);
        else if (k == "--mode") a.mode = v;
        else if (k == "--inflight") a.inflight = U();
        else if (k == "--rate") a.rate = D();
        else if (k == "--epoch-ms") a.epoch_ms = D();
        else if (k == "--epoch-slots") a.epoch_slots = U();
        else if (k == "--warmup-s") a.warmup_s = D();
        else if (k == "--duration-s") a.duration_s = D();
        else if (k == "--drain-s") a.drain_s = D();
        else if (k == "--dedup") a.dedup = U() != 0;
        else if (k == "--verify") a.verify = U() != 0;
        else if (k == "--dump-lat") a.dump_lat = U() != 0;
        else if (k == "--out") a.out = v;
        else if (k == "--window-hook") a.window_hook = v;
        else if (k == "--shards") a.shards = U();
        else if (k == "--C") a.C = U();
        else if (k == "--alpha") a.alpha = D();
        else if (k == "--init-fill") a.init_fill = D();
        else if (k == "--eta") a.eta = D();
        else if (k == "--eps") a.eps = D();
        else if (k == "--in-place") a.in_place = U();
        else if (k == "--b") a.b = U();
        else if (k == "--evict-every") a.evict_every = U();
        else if (k == "--kappa") a.kappa = U();
        else if (k == "--max-sweeping") a.max_sweeping = U();
        else if (k == "--ring") a.ring = U();
        else if (k == "--ring-z") a.ring_z = U();
        else if (k == "--ring-s") a.ring_s = U();
        else if (k == "--ring-a") a.ring_a = U();
        else if (k == "--flush-every") a.flush_every = U();
        else if (k == "--async-flush") a.async_flush = U();
        else if (k == "--Z") a.Z = U();
        else if (k == "--leaves-div") a.leaves_div = U();
        else if (k == "--sp-threads") a.sp_threads = U();
        else if (k == "--parallel") a.parallel = U();
        else if (k == "--cache-levels") a.cache_levels = U();
        else if (k == "--sp-nodes") a.sp_nodes = v;
        else if (k == "--system") a.system = v;
        else if (k == "--dp-writeback") a.dp_writeback = U();
        else if (k == "--dp-pad") a.dp_pad = U();
        else if (k == "--grow-max") a.grow_max = U();
        else if (k == "--alpha-grow") a.alpha_grow = D();
        else if (k == "--settle-ex") a.settle_ex = U();
        else if (k == "--stop-at-max") a.stop_at_max = U();
        else if (k == "--shards-per-node") a.shards_per_node = U();
        else if (k == "--max-shards") a.max_shards = U();
        else if (k == "--repart-add") a.repart_add = U();
        else if (k == "--init-shards") a.init_shards = U();
        else if (k == "--reserve-keys") a.reserve_keys = std::stoull(v);
        else { usage(); throw std::runtime_error("unknown flag " + k); }
    }
    if (a.mode != "closed" && a.mode != "open") throw std::runtime_error("--mode must be closed or open");
    if (a.epoch_slots == 0) throw std::runtime_error("--epoch-slots must be > 0");
    return a;
}

ObjectKey keyOf(uint32_t k) { ObjectKey o; o.table_id = kYcsbTable; o.logical_id = k; return o; }

std::vector<std::string> splitComma(const std::string& s) {
    std::vector<std::string> v; std::stringstream ss(s); std::string x;
    while (std::getline(ss, x, ',')) if (!x.empty()) v.push_back(x);
    return v;
}

// Shard capacity C such that DeFlexStore::load() picks S0 = E:
// S0 = max(2, nextPow2(ceil(rows / (init_fill*alpha*C)))).
uint32_t capacityForShards(uint64_t rows, uint32_t E, double init_fill, double alpha) {
    if (E < 2 || (E & (E - 1))) throw std::runtime_error("--shards must be a power of two >= 2");
    uint64_t C = uint64_t(std::ceil(double(rows) / (init_fill * alpha * double(E))));
    auto s0 = [&](uint64_t c) {
        const uint64_t need = uint64_t(std::ceil(double(rows) / (init_fill * alpha * double(c))));
        uint64_t p = 1; while (p < need) p <<= 1;
        return std::max<uint64_t>(2, p);
    };
    while (s0(C) > E) ++C;
    if (s0(C) != E) throw std::runtime_error("cannot hit exactly " + std::to_string(E) + " shards with these records");
    if (C > 0xFFFFFFFFull) throw std::runtime_error("shard capacity too large");
    return uint32_t(C);
}

// /proc readers (Linux): this machine's NIC bytes and this process' CPU time
uint64_t nicBytes() {
    std::ifstream f("/proc/net/dev");
    std::string line; uint64_t sum = 0;
    while (std::getline(f, line)) {
        const auto c = line.find(':');
        if (c == std::string::npos) continue;
        std::string ifc = line.substr(0, c); ifc.erase(0, ifc.find_first_not_of(' '));
        if (ifc == "lo") continue;
        std::istringstream is(line.substr(c + 1));
        uint64_t v[16] = {0};
        for (int i = 0; i < 16 && (is >> v[i]); ++i) {}
        sum += v[0] + v[8];   // rx bytes + tx bytes
    }
    return sum;
}
double cpuSeconds() {
    rusage u{}; getrusage(RUSAGE_SELF, &u);
    return double(u.ru_utime.tv_sec + u.ru_stime.tv_sec) + 1e-6 * double(u.ru_utime.tv_usec + u.ru_stime.tv_usec);
}

double pct(std::vector<float>& v, double p) {
    if (v.empty()) return 0;
    const size_t i = std::min(v.size() - 1, size_t(p / 100.0 * double(v.size())));
    std::nth_element(v.begin(), v.begin() + long(i), v.end());
    return v[i];
}

struct Pending {
    uint64_t seq;          // issue order (= stream position)
    uint32_t key;
    ycsb::Op op;
    double   issue_ms;
    uint32_t client;
};

struct EpochRow {
    uint64_t epoch; double start_ms, idle_ms, exec_ms;
    uint32_t requests, distinct, reads, updates, slots, contacted;
    bool evicted;
    uint64_t bytes_access, bytes_evict;
    double qp_plan_ms, resolve_ms, access_ms, evict_ms;
    // QP-side phases (QueryProxy::PhaseTimes): where the single-threaded planning time goes
    double ph_provision, ph_resolve_build, ph_dedup, ph_plan, ph_apply, ph_evict_plan, ph_evict_finish;
    uint64_t qp_stash;
    uint32_t occ_max, occ_min_rem;   // (10/28/26) per-shard occupancy after the epoch
};

}  // namespace

int main(int argc, char** argv) {
    std::setvbuf(stdout, nullptr, _IOLBF, 0);         // (11/06/26) line-buffered even into a pipe: logs survive a kill
    try {
        Args a = parse(argc, argv);
        using clk = std::chrono::steady_clock;

        // ── request stream ────────────────────────────────────────────────
        ycsb::Spec spec;
        spec.records = a.records; spec.value_bytes = a.value_bytes; spec.read_prop = a.read_prop;
        spec.theta = a.theta; spec.seed = a.seed;
        spec.dist = (a.dist == "uniform" || a.theta == 0.0) ? ycsb::Dist::UNIFORM : ycsb::Dist::ZIPFIAN;
        if (spec.dist == ycsb::Dist::UNIFORM) spec.theta = 0.0;
        std::unique_ptr<ycsb::Generator> gen;
        std::unique_ptr<ycsb::TraceReader> trace;
        if (!a.trace.empty()) {
            trace.reset(new ycsb::TraceReader(a.trace));
            spec = trace->spec();
            a.records = spec.records; a.value_bytes = spec.value_bytes;
        } else {
            gen.reset(new ycsb::Generator(spec));
        }
        uint64_t next_seq = 0;
        auto draw = [&](ycsb::Request& r) -> bool {
            if (trace) return trace->next(r);
            r = gen->next();
            return true;
        };

        // ── DeFlex store ──────────────────────────────────────────────────
        DeFlexStoreConfig cfg;
        cfg.C = a.shards ? capacityForShards(a.records, a.shards, a.init_fill, a.alpha) : (a.C ? a.C : 65536);
        cfg.alpha = a.alpha; cfg.b = a.b; cfg.evict_every = a.evict_every; cfg.eta = a.eta; cfg.kappa = a.kappa;
        cfg.eps_root = a.eps; cfg.in_place = a.in_place != 0; cfg.max_sweeping = a.max_sweeping;
        cfg.query_slots = a.epoch_slots;
        cfg.q_max = 0;                                     // default: min(epoch slots, floor(alpha*2C)) inserts per epoch
        cfg.record_bytes = a.value_bytes;
        cfg.init_fill = a.init_fill; cfg.seed = a.seed;
        cfg.Z = a.Z; cfg.leaves_div = a.leaves_div; cfg.sp_threads = a.sp_threads; cfg.cache_levels = a.cache_levels;
        cfg.parallel_shards = a.parallel != 0;
        cfg.skip_empty = true; cfg.merge_writes = false;
        cfg.ring_shards = a.ring != 0; cfg.ring_Z = a.ring_z; cfg.ring_S = a.ring_s; cfg.ring_A = a.ring_a;
        cfg.calls_per_epoch = a.flush_every; cfg.async_flush = a.async_flush != 0;
        cfg.sp_nodes = splitComma(a.sp_nodes);
        cfg.grow_max = a.grow_max; cfg.alpha_grow = a.alpha_grow; cfg.settle_ex = a.settle_ex; cfg.stop_at_max = a.stop_at_max != 0;
        cfg.shards_per_node = a.shards_per_node; cfg.max_shards = a.max_shards; cfg.reserve_keys = a.reserve_keys;
        cfg.netFromEnv();

        std::cout << "[ycsb] records=" << a.records << " value=" << a.value_bytes << "B dist="
                  << (spec.dist == ycsb::Dist::UNIFORM ? "uniform" : "zipfian") << " theta=" << spec.theta
                  << " read_prop=" << spec.read_prop << (trace ? " (trace " + a.trace + ")" : std::string()) << "\n";
        if (gen && gen->zipf())
            std::cout << "[ycsb] hottest key share " << gen->zipf()->prob(0) << ", top-10 share "
                      << [&] { double s = 0; for (int r = 0; r < 10; ++r) s += gen->zipf()->prob(r); return s; }() << "\n";

        // (11/05/26) the run is generic over the store: DeFlexStore or DpOramStore (same driver, same columns)
        auto run = [&](auto& store) -> int {
        {
            const auto t0 = clk::now();
            std::vector<std::pair<ObjectKey, std::string>> rows;
            rows.reserve(a.records);
            for (uint64_t k = 0; k < a.records; ++k) rows.push_back({keyOf(uint32_t(k)), ycsb::valueFor(uint32_t(k), 0, a.value_bytes)});
            store.load(rows);
            std::cout << "[ycsb] " << a.system << ": C=" << cfg.C << " S0=" << store.initialShards() << " shards, epoch_slots=" << a.epoch_slots
                      << " L_q=" << store.resolveListLen() << " ring=" << a.ring << " flush_every=" << a.flush_every
                      << "  load " << std::chrono::duration<double>(clk::now() - t0).count() << " s\n"
                      << "[ycsb] network: " << store.describeNet() << "\n";
            if (a.shards && store.initialShards() != a.shards) throw std::runtime_error("S0 != --shards");
        }

        // shadow state for --verify: version of every key (0 = loaded value)
        std::vector<uint64_t> version;
        if (a.verify) version.assign(a.records, 0);
        // (11/05/26) growing database: keys a.records, a.records+1, ... are inserted in trace order
        uint64_t next_new_key = a.records;
        // per-second timeline (growing-DB plots): completions, inserts, latency, store size
        struct Sec { uint64_t done = 0, ins = 0, arr = 0, backlog = 0; double lat_sum = 0; std::vector<float> lat; size_t shards = 0; uint64_t keys = 0;
                     uint32_t g = 0, C = 0; bool growing = false; double stall_ms = 0, cpu_end = -1; };
        std::vector<Sec> timeline;
        uint32_t last_g = 0; bool last_growing = false; bool stopped_at_max = false;
        // (11/06/26) growth events: one row per epoch during which the shard count or the growth step changed
        struct GrowEv { double t_start_ms, t_end_ms, epoch_ms; size_t shards_before, shards_after; uint32_t g_before, g_after, C_before, C_after; uint64_t keys; };
        std::vector<GrowEv> grow_events;
        size_t ev_shards = 0; uint32_t ev_g = 0, ev_C = 0;   // state as of the previous epoch (set after load)

        // ── clients ───────────────────────────────────────────────────────
        ev_shards = store.shards(); ev_g = store.growth().g; ev_C = store.growth().C;
        const bool closed = a.mode == "closed";
        std::deque<Pending> queue;
        const auto T0 = clk::now();
        auto nowMs = [&] { return std::chrono::duration<double, std::milli>(clk::now() - T0).count(); };
        bool stream_done = false;
        auto issue = [&](uint32_t client, double t) {
            ycsb::Request r;
            if (!draw(r)) { stream_done = true; return; }
            if (r.op == ycsb::Op::INSERT) {
                if (r.key != next_new_key) throw std::runtime_error("trace: inserts must use consecutive new keys");
                ++next_new_key;
            } else if (r.key >= next_new_key) throw std::runtime_error("request key out of range");
            queue.push_back(Pending{next_seq++, r.key, r.op, t, client});
            const size_t si = size_t(t / 1000.0);
            if (timeline.size() <= si) timeline.resize(si + 1);
            ++timeline[si].arr;
        };
        std::mt19937_64 arr_rng(a.seed * 31 + 5);
        std::exponential_distribution<double> gap(a.rate / 1000.0);   // per ms
        double next_arrival = 0;
        if (closed) for (uint32_t c = 0; c < a.inflight; ++c) issue(c, 0.0);

        const double warm_ms = a.warmup_s * 1000.0, end_ms = (a.warmup_s + a.duration_s) * 1000.0;
        // (11/06/26) open loop: admit every arrival scheduled up to `upto` (none after the window end)
        auto admit = [&](double upto) {
            while (!stream_done && next_arrival <= upto && next_arrival < end_ms) { issue(0, next_arrival); next_arrival += gap(arr_rng); }
        };
        std::vector<float> lat;
        lat.reserve(1 << 20);
        std::vector<EpochRow> rows;
        uint64_t done_window = 0, done_total = 0, verify_checked = 0;
        // window snapshots
        bool in_window = false;
        DeFlexStoreStats st0{};
        DeFlexEpsStats es0{};
        double cpu0 = 0, nic0_t = 0; uint64_t nic0 = 0; size_t rows0 = 0;
        double last_start = -1e18, last_print = 0;
        std::vector<uint32_t> completed_clients;

        while (true) {
            double now = nowMs();
            if (!in_window && now >= warm_ms) {
                in_window = true;
                if (!a.window_hook.empty() && std::system((a.window_hook + " start " + a.out).c_str()) != 0)
                    std::cerr << "[ycsb] WARNING: window hook (start) failed\n";
                st0 = store.stats(); es0 = store.epsStats(); cpu0 = cpuSeconds(); nic0 = nicBytes(); nic0_t = now;
                rows0 = rows.size();
            }
            // closed: stop at the window end.  open: stop admitting at the window end, then drain the
            // already-arrived requests for up to --drain-s (their latency would otherwise be censored)
            if (now >= end_ms && (closed || queue.empty() || now >= end_ms + a.drain_s * 1000.0)) break;
            if (stream_done && queue.empty()) break;
            // fixed epoch schedule
            double start = now;
            if (a.epoch_ms > 0 && now < last_start + a.epoch_ms) {
                std::this_thread::sleep_for(std::chrono::microseconds(int64_t((last_start + a.epoch_ms - now) * 1000)));
                start = nowMs();
            }
            if (!closed) {
                admit(start);
                if (queue.empty()) {                       // idle: nothing to run (skip_empty)
                    if (start >= end_ms) break;            // window over, nothing left to drain
                    const double wait = std::min(next_arrival, end_ms) - nowMs();
                    if (wait > 0) std::this_thread::sleep_for(std::chrono::microseconds(int64_t(wait * 1000)));
                    continue;
                }
            }
            if (queue.empty()) break;

            // ── take requests: FIFO, up to epoch_slots slots ─────────────
            std::unordered_map<uint32_t, uint32_t> slot_of;   // key -> index in keys
            std::vector<uint32_t> keys;
            std::vector<int64_t> last_upd;                     // per key: index in batch of the winning update (-1 none)
            std::vector<char> has_ins;                         // per key: an INSERT of this key is in the batch
            std::vector<Pending> batch;
            uint32_t slots_used = 0, dups = 0;
            while (!queue.empty()) {
                const Pending& p = queue.front();
                auto it = slot_of.find(p.key);
                const bool fresh = it == slot_of.end();
                const uint32_t need = fresh ? 1 : (a.dedup ? 0 : 1);
                if (slots_used + need > a.epoch_slots) break;
                slots_used += need;
                uint32_t ki;
                if (fresh) { ki = uint32_t(keys.size()); slot_of.emplace(p.key, ki); keys.push_back(p.key); last_upd.push_back(-1); has_ins.push_back(0); }
                else { ki = it->second; ++dups; }
                if (p.op != ycsb::Op::READ) last_upd[ki] = int64_t(batch.size());
                if (p.op == ycsb::Op::INSERT) has_ins[ki] = 1;
                batch.push_back(p);
                queue.pop_front();
            }

            // ── one DeFlex epoch ─────────────────────────────────────────
            std::vector<Operat> ops;
            ops.reserve(slots_used);
            uint32_t n_upd_slots = 0;
            for (size_t i = 0; i < keys.size(); ++i) {
                Operat o;
                o.table_id = kYcsbTable; o.logical_id = keys[i];
                if (last_upd[i] >= 0) {
                    const Pending& w = batch[size_t(last_upd[i])];
                    o.type = has_ins[i] ? OpType::INSERT : OpType::UPDATE;
                    o.data_value = ycsb::valueFor(w.key, w.seq + 1, a.value_bytes);
                    ++n_upd_slots;
                } else {
                    o.type = OpType::READ;
                }
                ops.push_back(std::move(o));
            }
            if (!a.dedup) for (uint32_t d = 0; d < dups; ++d) { Operat o; o.is_dummy = true; ops.push_back(o); }
            const double t_exec0 = nowMs();
            ExecutionResult er = store.execute(ops, a.epoch_slots, /*pad=*/true);
            if (!er.success && er.error_message.find("CAPACITY_REACHED") != std::string::npos) {   // (11/08/26) also DeFlex at --max-shards   // (11/06/26) baseline stops at C_max
                std::cout << "[ycsb] STOPPED at t=" << nowMs() / 1000 << "s: " << er.error_message << "\n";
                stopped_at_max = true;
                break;
            }
            if (!er.success) throw std::runtime_error("DeFlex epoch failed: " + er.error_message);
            const double t_done = nowMs();
            if (!closed) admit(t_done);                    // (11/06/26) arrivals during this epoch (e.g. a repartition stall)

            // ── complete every request of the epoch ──────────────────────
            uint32_t n_reads = 0, n_upds = 0;
            if (a.verify && version.size() < next_new_key) version.resize(next_new_key, 0);
            const size_t sec_i = size_t(t_done / 1000.0);
            if (timeline.size() <= sec_i) timeline.resize(sec_i + 1);
            Sec& sec = timeline[sec_i];
            sec.shards = store.shards(); sec.keys = store.keys();
            sec.backlog = std::max<uint64_t>(sec.backlog, queue.size());   // requests arrived but not yet served
            {
                const auto gi = store.growth();
                if (store.shards() != ev_shards || gi.g != ev_g || gi.C != ev_C) {
                    grow_events.push_back(GrowEv{t_exec0, t_done, t_done - t_exec0, ev_shards, store.shards(), ev_g, gi.g, ev_C, gi.C, uint64_t(store.keys())});
                    ev_shards = store.shards(); ev_g = gi.g; ev_C = gi.C;
                }
                if (gi.g != last_g || gi.growing != last_growing)
                    std::cout << "[ycsb] t=" << t_done / 1000 << "s growth: g=" << gi.g << (gi.growing ? " (settling)" : "") << " C=" << gi.C
                              << " shards=" << store.shards() << " keys=" << store.keys() << "\n";
                last_g = gi.g; last_growing = gi.growing;
                sec.g = gi.g; sec.C = gi.C; sec.growing = sec.growing || gi.growing;
                sec.stall_ms = std::max(sec.stall_ms, t_done - t_exec0);
                sec.cpu_end = cpuSeconds();
            }
            for (const Pending& p : batch) {
                ++sec.done; sec.lat_sum += t_done - p.issue_ms; sec.lat.push_back(float(t_done - p.issue_ms));
                if (p.op == ycsb::Op::INSERT) ++sec.ins;
                const uint32_t ki = slot_of.at(p.key);
                if (p.op == ycsb::Op::READ) {
                    ++n_reads;
                    if (a.verify) {
                        std::string got = last_upd[ki] >= 0
                            ? ycsb::valueFor(p.key, batch[size_t(last_upd[ki])].seq + 1, a.value_bytes)
                            : er.per_slot_results[ki];
                        const std::string want = last_upd[ki] >= 0 ? got : ycsb::valueFor(p.key, version[p.key], a.value_bytes);
                        if (got != want)
                            throw std::runtime_error("VERIFY FAILED: key " + std::to_string(p.key) + " read '" + got.substr(0, 40) +
                                                     "' expected '" + want.substr(0, 40) + "'");
                        ++verify_checked;
                    }
                } else ++n_upds;
                ++done_total;
                // closed: completed inside the window.  open: ARRIVED inside the window (completion may be in
                // the drain phase) — otherwise the requests stuck behind a stall near the end are dropped.
                const bool counted = closed ? (p.issue_ms >= warm_ms && t_done <= end_ms)
                                            : (p.issue_ms >= warm_ms && p.issue_ms < end_ms);
                if (in_window && counted) { lat.push_back(float(t_done - p.issue_ms)); ++done_window; }
                if (closed) issue(p.client, t_done);
            }
            if (a.verify) for (size_t i = 0; i < keys.size(); ++i) if (last_upd[i] >= 0) version[keys[i]] = batch[size_t(last_upd[i])].seq + 1;

            const DeFlexEpochProfile& pf = store.profile().back();
            const DeFlexEpsStats es_now = store.epsStats();
            rows.push_back(EpochRow{rows.size() + 1, start, start - std::max(0.0, last_start), t_done - t_exec0,
                                    uint32_t(batch.size()), uint32_t(keys.size()), n_reads, n_upds, a.epoch_slots, pf.contacted,
                                    pf.evicted, pf.bytes_access, pf.bytes_evict, pf.qp_plan_ms, pf.resolve_ms, pf.access_ms, pf.evict_ms,
                                    pf.qp_provision, pf.qp_resolve_build, pf.qp_dedup, pf.qp_plan, pf.qp_apply, pf.qp_evict_plan,
                                    pf.qp_evict_finish, pf.qp_stash, es_now.occ_max, es_now.occ_min_remaining});
            last_start = start;
            (void)n_upd_slots;
            if (t_done - last_print > 5000) {
                last_print = t_done;
                std::cout << "[ycsb] t=" << std::fixed << std::setprecision(1) << t_done / 1000 << "s epochs=" << rows.size()
                          << " done=" << done_total << " last epoch: " << batch.size() << " req, " << keys.size() << " keys, "
                          << pf.contacted << "/" << store.shards() << " shards, " << std::setprecision(1) << (t_done - t_exec0) << " ms\n"
                          << std::defaultfloat << std::setprecision(6);
            }
        }
        const double t_end = nowMs();
        uint64_t unfinished = 0;                           // (11/06/26) open: arrived in the window, not served by the end of the drain
        if (!closed) for (const Pending& p : queue) if (p.issue_ms >= warm_ms && p.issue_ms < end_ms) ++unfinished;
        if (unfinished) std::cout << "[ycsb] WARNING: " << unfinished << " requests that arrived in the window were not served within --drain-s "
                                  << a.drain_s << " (counted as unfinished, not in the latency numbers)\n";
        {   // (11/06/26) growth events: <out>_events.csv
            std::ofstream ef(a.out + "_events.csv");
            ef << "seq,t_start_s,t_end_s,epoch_ms,shards_before,shards_after,grow_g_before,grow_g_after,capacity_before,capacity_after,keys\n";
            for (size_t i = 0; i < grow_events.size(); ++i) {
                const GrowEv& g = grow_events[i];
                ef << i << ',' << g.t_start_ms / 1000 << ',' << g.t_end_ms / 1000 << ',' << g.epoch_ms << ',' << g.shards_before << ','
                   << g.shards_after << ',' << g.g_before << ',' << g.g_after << ',' << g.C_before << ',' << g.C_after << ',' << g.keys << '\n';
            }
        }
        {   // (11/05/26) per-second timeline: <out>_timeline.csv
            std::ofstream tf(a.out + "_timeline.csv");
            tf << "second,completed,inserts,lat_mean_ms,lat_p50_ms,lat_p99_ms,lat_max_ms,shards,keys,grow_g,capacity,growing,max_epoch_ms,cpu_s,arrivals,backlog\n";
            double cpu_prev = -1;
            for (size_t s = 0; s < timeline.size(); ++s) {
                Sec& x = timeline[s];
                const double cpu_s = (x.cpu_end >= 0 && cpu_prev >= 0) ? x.cpu_end - cpu_prev : 0;
                if (x.cpu_end >= 0) cpu_prev = x.cpu_end;
                double p50 = 0, p99 = 0, mx = 0;
                if (!x.lat.empty()) {
                    std::sort(x.lat.begin(), x.lat.end());
                    p50 = x.lat[x.lat.size() / 2]; p99 = x.lat[std::min(x.lat.size() - 1, size_t(0.99 * x.lat.size()))]; mx = x.lat.back();
                }
                tf << s << "," << x.done << "," << x.ins << "," << (x.done ? x.lat_sum / x.done : 0) << "," << p50 << "," << p99 << ","
                   << mx << "," << x.shards << "," << x.keys << "," << x.g << "," << x.C << "," << int(x.growing) << "," << x.stall_ms << "," << cpu_s
                   << "," << x.arr << "," << x.backlog << "\n";
            }
        }
        if (in_window && !a.window_hook.empty() && std::system((a.window_hook + " end " + a.out).c_str()) != 0)
            std::cerr << "[ycsb] WARNING: window hook (end) failed\n";
        if (!in_window) throw std::runtime_error("run ended before the warm-up finished (more --ops / longer --duration-s)");
        const double win_s = (std::min(t_end, end_ms) - warm_ms) / 1000.0;
        if (stream_done && t_end < end_ms)
            std::cout << "[ycsb] WARNING: the trace ran out after " << next_seq << " requests; the window is only "
                      << win_s << " s (make a longer trace)\n";
        const DeFlexStoreStats st1 = store.stats();
        const DeFlexEpsStats es1 = store.epsStats();
        const double cpu = cpuSeconds() - cpu0;
        const uint64_t nic = nicBytes() - nic0;
        (void)nic0_t;

        // end-of-run spot check: committed values of a sample of keys
        if (a.verify) {
            std::mt19937_64 r(7);
            uint32_t bad = 0, n = std::min<uint64_t>(2000, a.records);
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t k = uint32_t(r() % a.records);
                std::string v;
                if (!store.peek(keyOf(k), v) || v != ycsb::valueFor(k, version[k], a.value_bytes)) ++bad;
            }
            std::cout << "[ycsb] verify: " << verify_checked << " reads checked during the run, end-of-run sample "
                      << (n - bad) << "/" << n << " keys correct\n";
            if (bad) throw std::runtime_error("VERIFY FAILED at end of run");
        }

        // ── window aggregates ─────────────────────────────────────────────
        uint64_t w_req = 0, w_keys = 0, w_slots = 0, w_contacted = 0, w_epochs = 0, w_evicted = 0;
        double w_exec = 0;
        // (10/28/26) eps sensitivity: eviction time, QP stash, shard occupancy over the window
        double w_evict_time = 0, w_stash_sum = 0; uint64_t w_stash_max = 0; uint32_t w_occ_max = 0, w_occ_min_rem = UINT32_MAX;
        for (size_t i = rows0; i < rows.size(); ++i) {
            const auto& r = rows[i];
            if (r.start_ms + r.exec_ms > end_ms) continue;
            w_evict_time += r.evict_ms + r.ph_evict_plan + r.ph_evict_finish;
            w_stash_sum += double(r.qp_stash); w_stash_max = std::max<uint64_t>(w_stash_max, r.qp_stash);
            w_occ_max = std::max(w_occ_max, r.occ_max); w_occ_min_rem = std::min(w_occ_min_rem, r.occ_min_rem);
            ++w_epochs; w_req += r.requests; w_keys += r.distinct; w_slots += r.slots; w_contacted += r.contacted;
            w_evicted += r.evicted; w_exec += r.exec_ms;
        }
        const double req = double(std::max<uint64_t>(1, done_window));
        const uint64_t sr = st1.slot_reads - st0.slot_reads, sw = st1.slot_writes - st0.slot_writes;
        const uint64_t bytes = st1.bytes - st0.bytes;
        std::vector<float> l = lat;
        const double mean = l.empty() ? 0 : std::accumulate(l.begin(), l.end(), 0.0) / double(l.size());
        const double p50 = pct(l, 50), p95 = pct(l, 95), p99 = pct(l, 99), mx = l.empty() ? 0 : *std::max_element(l.begin(), l.end());
        const double tput = double(done_window) / win_s;
        const uint32_t nodes = uint32_t(cfg.sp_nodes.size());

        // eps_root columns: theory (r, eps*, stay prob for the mean VRO size, eviction
        // coefficient r/(r+m-1)) and measured counterparts over the window.
        const double r_root = std::exp(a.eps / 2.0);
        const double eps_star = std::log(r_root * r_root * (r_root * r_root + 2 * r_root - 1) / (r_root + 1));
        const double m_vro = es1.mean_vro_shards;
        const double stay_th = m_vro > 0 ? r_root / (r_root + m_vro - 1) : 0;
        const uint64_t d_remap = es1.remaps - es0.remaps, d_stay = es1.remap_stay - es0.remap_stay;
        const uint64_t d_er = es1.evict_writes_real - es0.evict_writes_real, d_ed = es1.evict_writes_dummy - es0.evict_writes_dummy;
        const uint64_t d_ev = es1.evictions - es0.evictions, d_spops = es1.sp_ops - es0.sp_ops;
        const uint64_t d_eb = es1.evict_bytes - es0.evict_bytes, d_ab = es1.access_bytes - es0.access_bytes;
        const double w_n = double(std::max<uint64_t>(1, w_epochs));

        const auto gi_end = store.growth();
        std::ofstream s(a.out + "_summary.csv");
        s << "system,records,value_bytes,dist,theta,read_prop,shards,sp_nodes,epoch_slots,epoch_ms,mode,inflight,rate,dedup,"
             "window_s,completed,throughput_ops_s,lat_mean_ms,lat_p50_ms,lat_p95_ms,lat_p99_ms,lat_max_ms,"
             "epochs,epoch_exec_mean_ms,req_per_epoch,keys_per_epoch,dedup_ratio,pad_frac,"
             "contacted_mean,contacted_frac,evictions,"
             "oram_slot_reads_per_req,oram_slot_writes_per_req,oram_bytes_per_req,qp_nic_bytes_per_req,qp_cpu_ms_per_req,"
             "eps_root,r,eps_star,vro_shards_mean,stay_prob_theory,stay_frac_measured,evict_coef,"
             "evictions_window,evict_writes_real_per_req,evict_writes_dummy_per_req,evict_dummy_frac,evict_bytes_per_req,"
             "access_bytes_per_req,sp_ops_per_req,evict_time_frac,evict_time_ms_per_epoch,"
             "qp_stash_mean,qp_stash_max,occ_max,occ_mean_end,occ_min_remaining,shard_capacity,occ_max_frac,seed,in_place,retain_frac,"
             "access_writes_real_per_req,access_writes_dummy_per_req,sweep_slots_per_req,sweep_records_per_req,"
             "final_shards,final_keys,grow_max,alpha_grow,settle_ex,grow_steps,grow_catchups_or_reparts,final_capacity,stopped_at_max,"
             "unfinished,drain_s,run_s\n";
        s << a.system << "," << a.records << ',' << a.value_bytes << ',' << (spec.dist == ycsb::Dist::UNIFORM ? "uniform" : "zipfian") << ','
          << spec.theta << ',' << spec.read_prop << ',' << store.initialShards() << ',' << nodes << ',' << a.epoch_slots << ','
          << a.epoch_ms << ',' << a.mode << ',' << (closed ? a.inflight : 0) << ',' << (closed ? 0.0 : a.rate) << ',' << a.dedup << ','
          << win_s << ',' << done_window << ',' << tput << ',' << mean << ',' << p50 << ',' << p95 << ',' << p99 << ',' << mx << ','
          << w_epochs << ',' << (w_epochs ? w_exec / double(w_epochs) : 0) << ',' << (w_epochs ? double(w_req) / double(w_epochs) : 0) << ','
          << (w_epochs ? double(w_keys) / double(w_epochs) : 0) << ',' << (w_keys ? double(w_req) / double(w_keys) : 0) << ','
          << (w_slots ? 1.0 - double(w_keys) / double(w_slots) : 0) << ','
          << (w_epochs ? double(w_contacted) / double(w_epochs) : 0) << ','
          << (w_epochs ? double(w_contacted) / double(w_epochs) / double(store.shards()) : 0) << ',' << w_evicted << ','
          << double(sr) / req << ',' << double(sw) / req << ',' << double(bytes) / req << ',' << double(nic) / req << ','
          << cpu * 1000.0 / req << ','
          << a.eps << ',' << r_root << ',' << eps_star << ',' << m_vro << ',' << stay_th << ','
          << (d_remap ? double(d_stay) / double(d_remap) : 0) << ',' << (a.in_place ? stay_th / r_root : stay_th) << ','
          << d_ev << ',' << double(d_er) / req << ',' << double(d_ed) / req << ','
          << ((d_er + d_ed) ? double(d_ed) / double(d_er + d_ed) : 0) << ',' << double(d_eb) / req << ','
          << double(d_ab) / req << ',' << double(d_spops) / req << ','
          << (w_exec > 0 ? w_evict_time / w_exec : 0) << ',' << w_evict_time / w_n << ','
          << w_stash_sum / w_n << ',' << w_stash_max << ',' << w_occ_max << ',' << es1.occ_mean << ','
          << (w_occ_min_rem == UINT32_MAX ? 0 : w_occ_min_rem) << ',' << cfg.C << ','
          << (cfg.C ? double(w_occ_max) / double(cfg.C) : 0) << ',' << a.seed << ',' << a.in_place << ','
          << (d_remap ? double(es1.retains - es0.retains) / double(d_remap) : 0) << ','
          << double(es1.access_ops_real - es0.access_ops_real) / req << ',' << double(es1.access_ops_dummy - es0.access_ops_dummy) / req << ','
          << double(es1.sweep_slots - es0.sweep_slots) / req << ',' << double(es1.sweep_records - es0.sweep_records) / req << ','
          << store.shards() << ',' << store.keys() << ',' << a.grow_max << ',' << a.alpha_grow << ',' << a.settle_ex << ','
          << gi_end.g << ',' << gi_end.catchups << ',' << gi_end.C << ',' << int(stopped_at_max) << ','
          << unfinished << ',' << (closed ? 0.0 : a.drain_s) << ',' << t_end / 1000.0 << '\n';
        s.close();

        std::ofstream e(a.out + "_epochs.csv");
        e << "epoch,start_ms,since_prev_ms,exec_ms,requests,distinct_keys,reads,updates,slots,contacted_shards,evicted,"
             "bytes_access,bytes_evict,qp_plan_ms,resolve_ms,access_ms,evict_ms,"
             "ph_provision,ph_resolve_build,ph_dedup,ph_plan,ph_apply,ph_evict_plan,ph_evict_finish,qp_stash,occ_max,occ_min_remaining\n";
        for (const auto& r : rows)
            e << r.epoch << ',' << r.start_ms << ',' << r.idle_ms << ',' << r.exec_ms << ',' << r.requests << ',' << r.distinct << ','
              << r.reads << ',' << r.updates << ',' << r.slots << ',' << r.contacted << ',' << r.evicted << ',' << r.bytes_access << ','
              << r.bytes_evict << ',' << r.qp_plan_ms << ',' << r.resolve_ms << ',' << r.access_ms << ',' << r.evict_ms << ','
              << r.ph_provision << ',' << r.ph_resolve_build << ',' << r.ph_dedup << ',' << r.ph_plan << ',' << r.ph_apply << ','
              << r.ph_evict_plan << ',' << r.ph_evict_finish << ',' << r.qp_stash << ',' << r.occ_max << ',' << r.occ_min_rem << '\n';
        if (a.dump_lat) { std::ofstream f(a.out + "_lat.csv"); f << "lat_ms\n"; for (float x : lat) f << x << '\n'; }

        std::cout << "[ycsb] window " << win_s << " s: " << done_window << " req, throughput " << tput << " ops/s, latency mean "
                  << mean << " p50 " << p50 << " p95 " << p95 << " p99 " << p99 << " ms\n"
                  << "[ycsb] per epoch: " << (w_epochs ? double(w_req) / double(w_epochs) : 0) << " req, "
                  << (w_epochs ? double(w_keys) / double(w_epochs) : 0) << " keys (dedup x" << (w_keys ? double(w_req) / double(w_keys) : 0)
                  << "), " << (w_epochs ? double(w_contacted) / double(w_epochs) : 0) << "/" << store.shards() << " shards contacted, "
                  << (w_epochs ? w_exec / double(w_epochs) : 0) << " ms\n"
                  << "[ycsb] per request: " << double(sr) / req << " slot reads, " << double(sw) / req << " slot writes, "
                  << double(bytes) / req << " ORAM B, " << double(nic) / req << " QP NIC B, " << cpu * 1000.0 / req << " QP CPU ms\n"
                  << "[ycsb] eps_root=" << a.eps << " r=" << r_root << " eps*=" << eps_star << " |V|=" << m_vro
                  << " stay " << (d_remap ? double(d_stay) / double(d_remap) : 0) << " (theory " << stay_th << "), evict writes/req "
                  << double(d_er) / req << " real + " << double(d_ed) / req << " dummy, evict time " << (w_exec > 0 ? 100 * w_evict_time / w_exec : 0)
                  << "%, QP stash mean " << w_stash_sum / w_n << " max " << w_stash_max << ", shard occ max " << w_occ_max << "/" << cfg.C << "\n"
                  << "[ycsb] growth: g=" << gi_end.g << " C=" << gi_end.C << " shards=" << store.shards() << " keys=" << store.keys()
                  << (a.system == "dporam" ? " repartitions=" : " catch-ups=") << gi_end.catchups << "\n"
                  << "[ycsb] wrote " << a.out << "_summary.csv, " << a.out << "_epochs.csv, _timeline.csv, _events.csv" << (a.dump_lat ? ", _lat.csv" : "") << "\n";
        return 0;
        };
        if (a.system == "dporam") {
            DpOramConfig dc; dc.base = cfg; dc.writeback = a.dp_writeback; dc.pad = a.dp_pad != 0; dc.repart_add = a.repart_add; dc.init_shards = a.init_shards;
            DpOramStore st(dc);
            return run(st);
        }
        if (a.init_shards) throw std::runtime_error("--init-shards is for --system dporam only");
        if (a.system != "deflex") throw std::runtime_error("--system must be deflex or dporam");
        DeFlexStore st(cfg);
        return run(st);
    } catch (const std::exception& ex) {
        std::cerr << "ycsb_deflex: " << ex.what() << "\n";
        return 1;
    }
}
