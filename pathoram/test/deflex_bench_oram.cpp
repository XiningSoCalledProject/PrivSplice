// deflex_bench_oram.cpp - the DeFlex cost benchmark with a choice of shard ORAM:
//
//   --oram ring : ServerProxy + DeFlex RingORAM (every SP op = READ + W access,
//                 executed one after the other)            [as test/deflex_bench]
//   --oram path : PathServerProxy + BatchPathORAM (every SP op = one path; a
//                 batch reads the union of its paths in ONE round trip and
//                 writes it back in ONE)
//
// The query proxy, the workload and all DeFlex parameters are identical, so the
// DeFlex-level SP op counts are the same for both backends (checked when the
// summary line of both runs is compared); only the physical cost differs.
//
// Flags: as test/deflex_bench (--C --alpha --b --W --eta --kappa --eps --epochs
// --q --txn-size --insert --write --zipf --init-shards --init-fill
// --record-bytes --max-sweeping --Lq --qmax --seed --interval --csv --check
// --summary) plus
//   --oram ring|path       (default path)
//   --Z 4                  Path ORAM bucket size
//   --sp-threads 1         Path ORAM: threads for bucket en/decryption
//   --cache-levels 0       Path ORAM: treetop levels kept in SP memory
//   --storage mem|conn     Path ORAM storage: built-in memory, or through the
//                          NetIOConnector interface (find_slots / insert_slot /
//                          bulk_init_tree_stream) - the test connector here,
//                          the real seal-oram-netio connector in deployment
//
// Physical metrics (summed over shards, per useful client op unless noted):
//   slot reads / writes    every slot of every bucket moved to / from storage
//   read RTTs              storage read round trips
//   critical-path RTTs     per epoch, the max over shards of that shard's
//                          storage read round trips (shards run in parallel,
//                          a shard's round trips are sequential), summed over
//                          epochs.  For Path ORAM the write-back round of each
//                          batch is reported separately (it can overlap with
//                          the reply to the query proxy).
#include "Query_Proxy.h"
#include "Server_Proxy.h"
#include "RingORAM.h"
#include "DeFlexBootstrap.h"
#include "BatchPathORAM.h"
#include "PathServerProxy.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <deque>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <random>
#include <string>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; if (failures < 20) std::cerr << "FAIL: " << msg << "\n"; } } while (0)

static ChannelKey key() { ChannelKey k{}; for (size_t i = 0; i < k.size(); ++i) k[i] = static_cast<uint8_t>(7 * i + 3); return k; }

struct Phys { uint64_t slot_reads = 0, slot_writes = 0, read_rtts = 0, write_rtts = 0; };

struct Shard {
    // ring backend
    std::unique_ptr<NetIOConnector> conn;
    std::unique_ptr<RingORAM> ring;
    std::unique_ptr<ServerProxy> rsp;
    // path backend (storage declared first: it must outlive the ORAM)
    std::unique_ptr<NetIOConnector> pconn;          // --storage conn
    std::unique_ptr<PathStorage> pstore;
    std::unique_ptr<BatchPathORAM> path;
    std::unique_ptr<PathServerProxy> psp;

    std::pair<ProxyOp, std::string> handle(ProxyOp op, const std::string& s) {
        return rsp ? rsp->handleSealed(op, s) : psp->handleSealed(op, s);
    }
    Phys phys() const {
        Phys p;
        if (rsp) { p.slot_reads = conn->slot_reads; p.slot_writes = conn->slot_writes; p.read_rtts = conn->read_round_trips; }
        else { const auto& s = path->stats(); p.slot_reads = s.slot_reads; p.slot_writes = s.slot_writes; p.read_rtts = s.read_round_trips; p.write_rtts = s.write_round_trips; }
        return p;
    }
    bool value(uint32_t k, std::string& v) const {
        if (rsp) {
            if (!ring->pos_map_contains(k)) return false;
            v = ServerProxy::unframeStored(ring->get(k));
            return true;
        }
        return psp->peekValue(k, v);
    }
};

class InProc : public ShardTransport {
public:
    std::map<uint32_t, Shard>* sm = nullptr;
    void send(uint32_t s, ProxyOp op, const std::string& sealed) override { q_[s].push_back(sm->at(s).handle(op, sealed)); }
    ProxyOp recv(uint32_t s, std::string& sealed) override { auto r = q_[s].front(); q_[s].pop_front(); sealed = r.second; return r.first; }
    std::vector<uint32_t> shards() const override { std::vector<uint32_t> o; for (auto& kv : *sm) o.push_back(kv.first); return o; }
private:
    std::map<uint32_t, std::deque<std::pair<ProxyOp, std::string>>> q_;
};

struct Args {
    double C = 364, alpha = 0.3, b = 60, W = 5, eta = 0.5, kappa = 1, eps = 1;
    double epochs = 400, q = 200, txn_size = 4, insert = 0.1, write = 0.3, zipf = 0;
    double init_shards = 8, init_fill = 0.8, record_bytes = 64, max_sweeping = 16, Lq = 0, qmax = 0;
    double seed = 1, interval = 10, check = 1, Z = 4, sp_threads = 1, cache_levels = 0;
    std::string oram = "path", storage = "mem", csv = "deflex_bench_oram.csv", summary;
};

static Args parse(int argc, char** argv) {
    Args a;
    std::map<std::string, double*> num = {
        {"--C", &a.C}, {"--alpha", &a.alpha}, {"--b", &a.b}, {"--W", &a.W}, {"--eta", &a.eta},
        {"--kappa", &a.kappa}, {"--eps", &a.eps}, {"--epochs", &a.epochs}, {"--q", &a.q},
        {"--txn-size", &a.txn_size}, {"--insert", &a.insert}, {"--write", &a.write}, {"--zipf", &a.zipf},
        {"--init-shards", &a.init_shards}, {"--init-fill", &a.init_fill}, {"--record-bytes", &a.record_bytes},
        {"--max-sweeping", &a.max_sweeping}, {"--Lq", &a.Lq}, {"--qmax", &a.qmax}, {"--seed", &a.seed},
        {"--interval", &a.interval}, {"--check", &a.check}, {"--Z", &a.Z}, {"--sp-threads", &a.sp_threads}, {"--cache-levels", &a.cache_levels}};
    for (int i = 1; i < argc; ++i) {
        std::string f = argv[i];
        if (f == "-h" || f == "--help") { std::printf("see the header of pathoram/test/deflex_bench_oram.cpp\n"); std::exit(0); }
        if (i + 1 >= argc) { std::fprintf(stderr, "missing value for %s\n", f.c_str()); std::exit(2); }
        if (f == "--csv") { a.csv = argv[++i]; continue; }
        if (f == "--summary") { a.summary = argv[++i]; continue; }
        if (f == "--oram") { a.oram = argv[++i]; continue; }
        if (f == "--storage") { a.storage = argv[++i]; continue; }
        auto it = num.find(f);
        if (it == num.end()) { std::fprintf(stderr, "unknown flag %s\n", f.c_str()); std::exit(2); }
        *it->second = std::atof(argv[++i]);
    }
    if (a.oram != "ring" && a.oram != "path") { std::fprintf(stderr, "--oram must be ring or path\n"); std::exit(2); }
    if (a.storage != "mem" && a.storage != "conn") { std::fprintf(stderr, "--storage must be mem or conn\n"); std::exit(2); }
    if (a.Lq <= 0) a.Lq = a.q + a.b * a.max_sweeping;
    if (a.qmax <= 0) {
        const double m = a.q * a.insert, sd = std::sqrt(a.q * a.insert * (1 - a.insert));
        a.qmax = std::min(a.q, std::ceil(m + 6 * sd + 1));
    }
    if (a.qmax > std::floor(a.alpha * 2 * a.C)) {
        std::fprintf(stderr, "q_max = %.0f exceeds floor(alpha*2C) = %.0f\n", a.qmax, std::floor(a.alpha * 2 * a.C));
        std::exit(2);
    }
    int is = static_cast<int>(a.init_shards);
    if (is < 2 || (is & (is - 1))) { std::fprintf(stderr, "--init-shards must be a power of two >= 2\n"); std::exit(2); }
    return a;
}

class KeySampler {
public:
    explicit KeySampler(double theta) : theta_(theta) {}
    void add(uint32_t k) {
        keys_.push_back(k);
        if (theta_ > 0) cdf_.push_back((cdf_.empty() ? 0.0 : cdf_.back()) + std::pow(double(keys_.size()), -theta_));
    }
    uint32_t pick(std::mt19937_64& rng) const {
        if (theta_ <= 0) return keys_[rng() % keys_.size()];
        std::uniform_real_distribution<double> u(0.0, cdf_.back());
        size_t i = std::upper_bound(cdf_.begin(), cdf_.end(), u(rng)) - cdf_.begin();
        return keys_[std::min(i, keys_.size() - 1)];
    }
private:
    double theta_;
    std::vector<uint32_t> keys_;
    std::vector<double> cdf_;
};

int main(int argc, char** argv) {
    const Args A = parse(argc, argv);
    const bool use_path = (A.oram == "path");
    DeFlexParams P;
    P.eps_root = A.eps; P.shard_capacity = static_cast<uint32_t>(A.C); P.alpha_load = A.alpha;
    P.sweep_per_epoch = static_cast<uint32_t>(A.b); P.evict_every = static_cast<uint32_t>(A.W);
    P.eta = A.eta; P.kappa = static_cast<uint32_t>(A.kappa);
    P.resolve_list_len = static_cast<uint32_t>(A.Lq); P.q_max = static_cast<uint32_t>(A.qmax);
    P.record_bytes = static_cast<uint32_t>(A.record_bytes);
    const uint32_t ring_block = 4 + P.record_bytes + Util::aes_block_size + 2 * sizeof(uint32_t);
    const uint32_t path_value = 4 + P.record_bytes;   // framed value

    std::printf("DeFlex bench [%s ORAM]: C=%u alpha=%.2f b=%u W=%u eta=%.2f kappa=%u eps_root=%.2f | q=%d/epoch "
                "insert=%.2f write=%.2f zipf=%.2f | L_q=%u q_max=%u | epochs=%d\n",
                A.oram.c_str(), P.shard_capacity, P.alpha_load, P.sweep_per_epoch, P.evict_every, P.eta, P.kappa, P.eps_root,
                int(A.q), A.insert, A.write, A.zipf, P.resolve_list_len, P.q_max, int(A.epochs));
    std::fflush(stdout);

    std::map<uint32_t, Shard> shards;
    InProc tr; tr.sm = &shards;
    QueryProxy qp;
    auto addShard = [&](uint32_t id, const std::vector<std::pair<uint32_t, std::string>>& recs) {
        if (shards.count(id)) return;
        Shard& s = shards[id];
        if (use_path) {
            PathStorage* st = nullptr;
            if (A.storage == "conn") {
                // Path ORAM through the NetIOConnector interface (find_slots /
                // insert_slot / bulk_init_tree_stream); here the test connector.
                s.pconn.reset(new NetIOConnector());
                s.pconn->bucket_size = static_cast<uint32_t>(A.Z);
                s.pstore.reset(new ConnectorPathStorage<NetIOConnector, SlotPayload>(
                    s.pconn.get(), "pshard" + std::to_string(id), BatchPathORAM::slotBytes(path_value)));
                st = s.pstore.get();
            }
            uint32_t Lh = 0; while ((1u << Lh) < std::max<uint32_t>(2, P.shard_capacity)) ++Lh;
            s.path.reset(new BatchPathORAM(P.shard_capacity, static_cast<uint32_t>(A.Z), path_value, 0, 0,
                                           static_cast<unsigned>(A.sp_threads), st,
                                           std::min<uint32_t>(static_cast<uint32_t>(A.cache_levels), Lh)));
            PathServerProxy::bulkBootstrap(*s.path, recs);
            s.psp.reset(new PathServerProxy(id, s.path.get()));
            s.psp->setChannelKey(key());
            s.psp->setFixedValueBytes(P.record_bytes);
        } else {
            s.conn.reset(new NetIOConnector());
            s.conn->bucket_size = 8;
            const std::string name = "shard" + std::to_string(id);
            {
                NetIOConnector::SilentScope quiet(s.conn.get());
                s.ring.reset(new RingORAM(P.shard_capacity + 1, 8, name, ring_block, s.conn.get(), 4));
            }
            deflexBulkBootstrap(*s.ring, *s.conn, name, recs, P.shard_capacity);
            s.rsp.reset(new ServerProxy(id, 0, s.ring.get(), true, P.shard_capacity + 1));
            s.rsp->setChannelKey(key());
            s.rsp->setFixedValueBytes(P.record_bytes);
        }
    };
    qp.configure(P, static_cast<uint64_t>(A.seed) * 7919 + 1);
    qp.setChannelKey(key());
    qp.setTransport(&tr);
    qp.setIooProvisioner([&](uint32_t a, uint32_t b) { addShard(a, {}); addShard(b, {}); });

    const uint32_t S0 = static_cast<uint32_t>(A.init_shards);
    std::vector<uint32_t> init_ids;
    for (uint32_t i = 1; i <= S0; ++i) init_ids.push_back(i);
    qp.bootstrapShards(init_ids);

    KeySampler ks(A.zipf);
    std::unordered_map<uint32_t, std::string> ref;
    std::vector<uint32_t> init_keys;
    const uint32_t n0 = static_cast<uint32_t>(A.init_fill * A.alpha * A.C * S0);
    for (uint32_t k = 1; k <= n0; ++k) init_keys.push_back(k);
    auto layout = qp.planInitialLayout(init_keys);
    std::map<uint32_t, std::vector<std::pair<uint32_t, std::string>>> per_shard;
    for (auto& p : layout) {
        std::string v = "i" + std::to_string(p.key);
        per_shard[p.shard].push_back({p.key, v});
        ref[p.key] = v;
        ks.add(p.key);
    }
    for (uint32_t id : init_ids) addShard(id, per_shard[id]);
    qp.installInitialLayout(layout);
    qp.finishBootstrap();
    qp.resetCostStats();
    // zero the physical counters after bootstrap
    std::map<uint32_t, Phys> base;
    for (auto& sh : shards) base[sh.first] = sh.second.phys();
    auto physOf = [&](uint32_t id, const Shard& s) {
        Phys p = s.phys(); auto b = base.find(id);
        if (b != base.end()) { p.slot_reads -= b->second.slot_reads; p.slot_writes -= b->second.slot_writes;
                               p.read_rtts -= b->second.read_rtts; p.write_rtts -= b->second.write_rtts; }
        return p;
    };
    auto totalPhys = [&]() { Phys t; for (auto& sh : shards) { Phys p = physOf(sh.first, sh.second);
        t.slot_reads += p.slot_reads; t.slot_writes += p.slot_writes; t.read_rtts += p.read_rtts; t.write_rtts += p.write_rtts; } return t; };

    std::ofstream csv(A.csv);
    csv << "epoch,oram,shards,sp_ops,useful_ops,amplification,slot_reads_per_useful,slot_writes_per_useful,"
           "read_rtts_per_epoch,critical_read_rtts_per_epoch,wall_ms\n";

    std::mt19937_64 rng(static_cast<uint64_t>(A.seed));
    uint32_t next_key = n0 + 1;
    uint64_t checked = 0, critical_rtts = 0, critical_wrtts = 0, max_sweeping_seen = 0, peak_qp_stash = 0;
    QueryProxy::CostStats prev{};
    Phys prevT{};
    uint64_t prev_crit = 0;
    std::map<uint32_t, Phys> last;   // per-shard counters at the previous epoch
    auto t_int = std::chrono::steady_clock::now(), t_all = t_int;
    const int E = static_cast<int>(A.epochs), Q = static_cast<int>(A.q), TS = std::max(1, int(A.txn_size));

    for (int e = 1; e <= E; ++e) {
        EpochNode n; n.epoch_id = static_cast<uint64_t>(e);
        int left = Q; uint32_t tid = 0, inserts = 0;
        while (left > 0) {
            Txn tx; tx.client_id = tid % 16; tx.txn_id = static_cast<uint32_t>(e) * 100000u + tid; ++tid;
            const int nq = std::min(left, 1 + static_cast<int>(rng() % TS));
            for (int i = 0; i < nq; ++i) {
                Query qr; qr.received = true; qr.last_one = (i == nq - 1);
                std::uniform_real_distribution<double> u(0, 1);
                const double x = u(rng);
                if (x < A.insert && inserts < P.q_max) { qr.op = QueryOp::INSERT; qr.obj_key = next_key++; ++inserts; }
                else { qr.obj_key = ks.pick(rng); qr.op = (u(rng) < A.write) ? QueryOp::UPDATE : QueryOp::READ; }
                if (qr.op != QueryOp::READ) qr.val = "v" + std::to_string(qr.obj_key) + "@" + std::to_string(e);
                tx.queries.push_back(qr);
            }
            left -= nq;
            n.txns.push_back(tx);
        }
        uint32_t sw = 0;
        for (uint32_t id : qp.vros().aliveIds()) if (!qp.vros().vro(id).sweep_done) ++sw;
        max_sweeping_seen = std::max<uint64_t>(max_sweeping_seen, sw);
        QueryProxy::EpochOutcome out;
        try { out = qp.runEpoch(n); }
        catch (const std::exception& ex) {
            std::fprintf(stderr, "epoch %d aborted: %s (sweeping VROs %u)\n", e, ex.what(), sw);
            return 3;
        }
        peak_qp_stash = std::max<uint64_t>(peak_qp_stash, qp.stash().size());
        // critical path: max over shards of this epoch's storage round trips
        uint64_t mr = 0, mw = 0;
        for (auto& sh : shards) {
            Phys p = physOf(sh.first, sh.second), l = last.count(sh.first) ? last[sh.first] : Phys();
            mr = std::max<uint64_t>(mr, p.read_rtts - l.read_rtts);
            mw = std::max<uint64_t>(mw, p.write_rtts - l.write_rtts);
            last[sh.first] = p;
        }
        critical_rtts += mr; critical_wrtts += mw;

        if (A.check) for (auto& kv : out.pre_epoch_values) {
            ++checked;
            auto it = ref.find(kv.first);
            CHECK(it != ref.end() && it->second == kv.second, "epoch " << e << ": wrong value for key " << kv.first);
        }
        std::unordered_map<uint32_t, std::string> fv;
        for (auto& t : out.dedup.oram_ops.txns) for (auto& qq : t.queries)
            if (qq.op == QueryOp::INSERT || qq.op == QueryOp::UPDATE) fv[qq.obj_key] = qq.val;
        for (auto& kv : out.dedup.final_state) {
            if (kv.second == QueryProxy::ObjFinalState::TERMINAL_DELETE || kv.second == QueryProxy::ObjFinalState::ABSENT) ref.erase(kv.first);
            else if (fv.count(kv.first)) { if (!ref.count(kv.first)) ks.add(kv.first); ref[kv.first] = fv[kv.first]; }
        }

        if (e % static_cast<int>(A.interval) == 0 || e == E) {
            const auto& c = qp.costStats();
            Phys T = totalPhys();
            const double ep = double(c.epochs - prev.epochs);
            const double useful = double(c.slots_workload_real - prev.slots_workload_real) + double(c.slots_insert - prev.slots_insert);
            const double spops = double(c.sp_ops - prev.sp_ops);
            auto now = std::chrono::steady_clock::now();
            char line[512];
            std::snprintf(line, sizeof line, "%d,%s,%zu,%.2f,%.2f,%.3f,%.1f,%.1f,%.1f,%.2f,%.0f\n",
                e, A.oram.c_str(), shards.size(), spops / ep, useful / ep, spops / std::max(1.0, useful),
                double(T.slot_reads - prevT.slot_reads) / std::max(1.0, useful), double(T.slot_writes - prevT.slot_writes) / std::max(1.0, useful),
                double(T.read_rtts - prevT.read_rtts) / ep, double(critical_rtts - prev_crit) / ep,
                std::chrono::duration<double, std::milli>(now - t_int).count());
            csv << line; csv.flush();
            std::printf("  epoch %4d: shards %4zu  amp %.2fx  slot writes/useful %.0f  critical-path read RTTs/epoch %.1f\n",
                        e, shards.size(), spops / std::max(1.0, useful), double(T.slot_writes - prevT.slot_writes) / std::max(1.0, useful),
                        double(critical_rtts - prev_crit) / ep);
            std::fflush(stdout);
            prev = c; prevT = T; prev_crit = critical_rtts; t_int = now;
        }
    }

    const auto& c = qp.costStats();
    Phys T = totalPhys();
    const double Ep = double(c.epochs), useful = double(c.slots_workload_real + c.slots_insert), tot = double(c.sp_ops);
    uint64_t peak_stash = 0;
    if (use_path) for (auto& sh : shards) peak_stash = std::max<uint64_t>(peak_stash, sh.second.path->stats().peak_stash);
    std::printf("\n=== %s ORAM: summary over %d epochs (%.1f s wall) ===\n", A.oram.c_str(), E,
                std::chrono::duration<double>(std::chrono::steady_clock::now() - t_all).count());
    std::printf("final: %zu shards, %llu merges, max concurrently sweeping VROs %llu\n",
                shards.size(), (unsigned long long)c.merges, (unsigned long long)max_sweeping_seen);
    std::printf("DeFlex layer (same for both ORAMs): %.2f SP ops/epoch, %.2f useful ops/epoch -> %.2fx\n", tot / Ep, useful / Ep, tot / std::max(1.0, useful));
    std::printf("physical, per SP op       : %.1f slot reads, %.1f slot writes\n", T.slot_reads / std::max(1.0, tot), T.slot_writes / std::max(1.0, tot));
    std::printf("physical, per useful op   : %.0f slot reads, %.0f slot writes\n", T.slot_reads / std::max(1.0, useful), T.slot_writes / std::max(1.0, useful));
    std::printf("storage read RTTs / epoch : %.1f total over shards, %.1f on the critical path (max over shards)\n",
                T.read_rtts / Ep, critical_rtts / Ep);
    std::printf("QP stash                  : peak %llu records at the end of an epoch (W=%u; bound K*x + W*L_q, see proof_checks/param_check_w.py)\n",
                (unsigned long long)peak_qp_stash, P.evict_every);
    if (use_path && A.storage == "conn") {
        uint64_t cr = 0, cw = 0, crt = 0;
        for (auto& sh : shards) { cr += sh.second.pconn->slot_reads; cw += sh.second.pconn->slot_writes; crt += sh.second.pconn->read_round_trips; }
        std::printf("NetIOConnector (incl. bulk upload): %llu slot reads, %llu slot writes, %llu FIND_SLOTS round trips\n",
                    (unsigned long long)cr, (unsigned long long)cw, (unsigned long long)crt);
    }
    if (use_path)
        std::printf("Path ORAM                 : %.1f write-back rounds/epoch on the critical path, peak stash %llu blocks\n",
                    critical_wrtts / Ep, (unsigned long long)peak_stash);
    if (A.check) {
        uint64_t where_bad = 0, val_bad = 0;
        for (auto& kv : ref) {
            int where = 0; std::string val;
            auto st = qp.stash().find(kv.first);
            if (st != qp.stash().end()) { ++where; val = st->second.val; }
            for (auto& s : shards) { std::string v; if (s.second.value(kv.first, v)) { ++where; val = v; } }
            if (where != 1) ++where_bad; else if (val != kv.second) ++val_bad;
        }
        CHECK(where_bad == 0, where_bad << " keys not stored exactly once");
        CHECK(val_bad == 0, val_bad << " keys with a wrong final value");
        std::printf("correctness: %llu returned values checked, %zu live keys verified\n", (unsigned long long)checked, ref.size());
    }
    if (!A.summary.empty()) {
        std::ofstream js(A.summary, std::ios::app);
        char buf[1024];
        std::snprintf(buf, sizeof buf,
            "{\"oram\":\"%s\",\"C\":%u,\"alpha\":%g,\"b\":%u,\"eta\":%g,\"q\":%d,\"insert\":%g,\"epochs\":%d,\"seed\":%d,"
            "\"shards\":%zu,\"sp_ops\":%llu,\"amp\":%.4f,\"slot_reads_per_sp_op\":%.3f,\"slot_writes_per_sp_op\":%.3f,"
            "\"slot_reads_per_useful\":%.2f,\"slot_writes_per_useful\":%.2f,\"read_rtts_per_epoch\":%.2f,"
            "\"critical_read_rtts_per_epoch\":%.3f,\"critical_write_rtts_per_epoch\":%.3f,\"peak_stash\":%llu,\"peak_qp_stash\":%llu,\"W\":%u,\"failures\":%d}\n",
            A.oram.c_str(), P.shard_capacity, P.alpha_load, P.sweep_per_epoch, P.eta, int(A.q), A.insert, E, int(A.seed),
            shards.size(), (unsigned long long)c.sp_ops, tot / std::max(1.0, useful),
            T.slot_reads / std::max(1.0, tot), T.slot_writes / std::max(1.0, tot),
            T.slot_reads / std::max(1.0, useful), T.slot_writes / std::max(1.0, useful), T.read_rtts / Ep,
            critical_rtts / Ep, critical_wrtts / Ep, (unsigned long long)peak_stash, (unsigned long long)peak_qp_stash, P.evict_every, failures);
        js << buf;
    }
    std::printf("CSV written to %s\n", A.csv.c_str());
    std::cout << (failures ? "FAILURES: " : "BENCH OK ") << failures << "\n";
    return failures ? 1 : 0;
}
