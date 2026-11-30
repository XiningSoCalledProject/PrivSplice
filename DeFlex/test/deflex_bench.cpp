// deflex_bench.cpp - parameterised cost benchmark of the full DeFlex pipeline
// (QP + SPs + DeFlex RingORAM, in-memory connector), original design:
// full formation-snapshot sweep with fixed public duration D(V) = ceil(|V|C/b).
//
// Usage (all flags optional):
//   deflex_bench --C 364 --alpha 0.3 --b 60 --W 5 --eta 0.5 --kappa 1 --eps 1
//                --epochs 400 --q 200 --txn-size 4 --insert 0.1 --write 0.3
//                --zipf 0 --init-shards 8 --init-fill 0.8 --record-bytes 64
//                --max-sweeping 16 [--Lq N] [--qmax N] --seed 1
//                --interval 10 --csv bench.csv --check 1 [--summary results.jsonl]
//
//   --q          received queries per epoch (public batch size)
//   --insert     fraction of queries that INSERT a new key (drives growth)
//   --write      fraction of the remaining queries that are UPDATE (rest READ)
//   --zipf       0 = uniform over live keys, >0 = Zipf(theta) over insertion rank
//   --Lq         Resolve list length; default q + b * max-sweeping (eq. Lq)
//   --qmax       public cap on inserts per epoch (IOO provisioning); default
//                mean + 6 sigma of Binomial(q, insert); must be <= floor(alpha*2C)
//   --check      1 = verify every returned value and the final state vs. an oracle
//
// Output: per-interval CSV rows + a final two-layer cost summary
//   DeFlex layer : SP ops per useful client op (= write amplification at the
//                  SP level, every SP op writes back)
//   ORAM layer   : slot reads / writes per RingORAM access and per useful op
#include "Query_Proxy.h"
#include "Server_Proxy.h"
#include "RingORAM.h"
#include "DeFlexBootstrap.h"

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

struct Shard {
    std::unique_ptr<NetIOConnector> conn;
    std::unique_ptr<RingORAM> oram;
    std::unique_ptr<ServerProxy> sp;
};

class InProc : public ShardTransport {
public:
    std::map<uint32_t, Shard>* sm = nullptr;
    void send(uint32_t s, ProxyOp op, const std::string& sealed) override { q_[s].push_back(sm->at(s).sp->handleSealed(op, sealed)); }
    ProxyOp recv(uint32_t s, std::string& sealed) override { auto r = q_[s].front(); q_[s].pop_front(); sealed = r.second; return r.first; }
    std::vector<uint32_t> shards() const override { std::vector<uint32_t> o; for (auto& kv : *sm) o.push_back(kv.first); return o; }
private:
    std::map<uint32_t, std::deque<std::pair<ProxyOp, std::string>>> q_;
};

struct Args {
    double C = 364, alpha = 0.3, b = 60, W = 5, eta = 0.5, kappa = 1, eps = 1;
    double epochs = 400, q = 200, txn_size = 4, insert = 0.1, write = 0.3, zipf = 0;
    double init_shards = 8, init_fill = 0.8, record_bytes = 64, max_sweeping = 16, Lq = 0, qmax = 0;
    double seed = 1, interval = 10, check = 1;
    std::string csv = "deflex_bench.csv";
    std::string summary;          // optional: append one JSON line with the final numbers
};

static Args parse(int argc, char** argv) {
    Args a;
    std::map<std::string, double*> num = {
        {"--C", &a.C}, {"--alpha", &a.alpha}, {"--b", &a.b}, {"--W", &a.W}, {"--eta", &a.eta},
        {"--kappa", &a.kappa}, {"--eps", &a.eps}, {"--epochs", &a.epochs}, {"--q", &a.q},
        {"--txn-size", &a.txn_size}, {"--insert", &a.insert}, {"--write", &a.write}, {"--zipf", &a.zipf},
        {"--init-shards", &a.init_shards}, {"--init-fill", &a.init_fill}, {"--record-bytes", &a.record_bytes},
        {"--max-sweeping", &a.max_sweeping}, {"--Lq", &a.Lq}, {"--qmax", &a.qmax}, {"--seed", &a.seed},
        {"--interval", &a.interval}, {"--check", &a.check}};
    for (int i = 1; i < argc; ++i) {
        std::string f = argv[i];
        if (f == "-h" || f == "--help") {
            std::printf("see the header of test/deflex_bench.cpp for all flags\n"); std::exit(0);
        }
        if (i + 1 >= argc) { std::fprintf(stderr, "missing value for %s\n", f.c_str()); std::exit(2); }
        if (f == "--csv") { a.csv = argv[++i]; continue; }
        if (f == "--summary") { a.summary = argv[++i]; continue; }
        auto it = num.find(f);
        if (it == num.end()) { std::fprintf(stderr, "unknown flag %s\n", f.c_str()); std::exit(2); }
        *it->second = std::atof(argv[++i]);
    }
    if (a.Lq <= 0) a.Lq = a.q + a.b * a.max_sweeping;
    if (a.qmax <= 0) {
        // Public per-epoch insert cap: mean + 6 sigma of Binomial(q, insert), at most q.
        const double m = a.q * a.insert, sd = std::sqrt(a.q * a.insert * (1 - a.insert));
        a.qmax = std::min(a.q, std::ceil(m + 6 * sd + 1));
    }
    if (a.qmax > std::floor(a.alpha * 2 * a.C)) {
        std::fprintf(stderr, "q_max = %.0f exceeds floor(alpha*2C) = %.0f (headroom of one new IOO): "
                     "lower --q / --insert / --qmax or raise --C / --alpha\n", a.qmax, std::floor(a.alpha * 2 * a.C));
        std::exit(2);
    }
    int is = static_cast<int>(a.init_shards);
    if (is < 2 || (is & (is - 1))) { std::fprintf(stderr, "--init-shards must be a power of two >= 2\n"); std::exit(2); }
    return a;
}

// Key sampler: uniform, or Zipf(theta) over insertion rank (oldest = hottest).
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
    size_t size() const { return keys_.size(); }
private:
    double theta_;
    std::vector<uint32_t> keys_;
    std::vector<double> cdf_;
};

int main(int argc, char** argv) {
    const Args A = parse(argc, argv);
    DeFlexParams P;
    P.eps_root = A.eps; P.shard_capacity = static_cast<uint32_t>(A.C); P.alpha_load = A.alpha;
    P.sweep_per_epoch = static_cast<uint32_t>(A.b); P.evict_every = static_cast<uint32_t>(A.W);
    P.eta = A.eta; P.kappa = static_cast<uint32_t>(A.kappa);
    P.resolve_list_len = static_cast<uint32_t>(A.Lq); P.q_max = static_cast<uint32_t>(A.qmax);
    P.record_bytes = static_cast<uint32_t>(A.record_bytes);
    const uint32_t block_size = 4 + P.record_bytes + Util::aes_block_size + 2 * sizeof(uint32_t);

    std::printf("DeFlex bench: C=%u alpha=%.2f b=%u W=%u eta=%.2f kappa=%u eps_root=%.2f | q=%d/epoch "
                "insert=%.2f write=%.2f zipf=%.2f | L_q=%u q_max=%u | epochs=%d\n",
                P.shard_capacity, P.alpha_load, P.sweep_per_epoch, P.evict_every, P.eta, P.kappa, P.eps_root,
                int(A.q), A.insert, A.write, A.zipf, P.resolve_list_len, P.q_max, int(A.epochs));

    std::map<uint32_t, Shard> shards;
    InProc tr; tr.sm = &shards;
    QueryProxy qp;
    auto addShard = [&](uint32_t id, const std::vector<std::pair<uint32_t, std::string>>& recs) {
        if (shards.count(id)) return;
        Shard& s = shards[id];
        s.conn.reset(new NetIOConnector());
        s.conn->bucket_size = 8;
        const std::string name = "shard" + std::to_string(id);
        {
            NetIOConnector::SilentScope quiet(s.conn.get());
            s.oram.reset(new RingORAM(P.shard_capacity + 1, 8, name, block_size, s.conn.get(), 4));
        }
        deflexBulkBootstrap(*s.oram, *s.conn, name, recs, P.shard_capacity);
        s.sp.reset(new ServerProxy(id, 0, s.oram.get(), true, P.shard_capacity + 1));
        s.sp->setChannelKey(key());
        s.sp->setFixedValueBytes(P.record_bytes);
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
    for (auto& sh : shards) { sh.second.conn->slot_reads = sh.second.conn->slot_writes = sh.second.conn->read_round_trips = 0; }

    std::ofstream csv(A.csv);
    csv << "epoch,shards,vros_alive,max_level,sweeping_vros,merges_cum,live_keys,"
           "sp_workload_real,sp_insert,sp_workload_dummy,sp_sweep_record,sp_sweep_pad,sp_evict_real,sp_evict_pad,"
           "sp_ops,useful_ops,amplification,slot_reads,slot_writes,oram_accesses,slot_writes_per_useful,"
           "bytes_resolve,bytes_access,bytes_evict,wall_ms\n";

    std::mt19937_64 rng(static_cast<uint64_t>(A.seed));
    uint32_t next_key = n0 + 1;
    uint64_t checked = 0, max_sweeping_seen = 0;
    QueryProxy::CostStats prev{};
    uint64_t prev_rd = 0, prev_wr = 0;
    auto t_int = std::chrono::steady_clock::now();
    auto t_all = t_int;
    const int E = static_cast<int>(A.epochs), Q = static_cast<int>(A.q), TS = std::max(1, int(A.txn_size));

    auto vroStats = [&](uint32_t& alive, uint32_t& maxlvl, uint32_t& sweeping) {
        alive = 0; maxlvl = 0; sweeping = 0;
        for (uint32_t id : qp.vros().aliveIds()) {
            const Vro& v = qp.vros().vro(id);
            ++alive; maxlvl = std::max(maxlvl, v.level);
            if (!v.sweep_done) ++sweeping;
        }
    };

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
                // Inserts are capped at the public q_max per epoch; excess ones become UPDATEs.
                if (x < A.insert && inserts < P.q_max) { qr.op = QueryOp::INSERT; qr.obj_key = next_key++; ++inserts; }
                else {
                    qr.obj_key = ks.pick(rng);
                    qr.op = (u(rng) < A.write) ? QueryOp::UPDATE : QueryOp::READ;
                }
                if (qr.op != QueryOp::READ) qr.val = "v" + std::to_string(qr.obj_key) + "@" + std::to_string(e);
                tx.queries.push_back(qr);
            }
            left -= nq;
            n.txns.push_back(tx);
        }
        uint32_t al, ml, sw; vroStats(al, ml, sw);
        max_sweeping_seen = std::max<uint64_t>(max_sweeping_seen, sw);
        QueryProxy::EpochOutcome out;
        try {
            out = qp.runEpoch(n);
        } catch (const std::exception& ex) {
            std::fprintf(stderr, "epoch %d aborted: %s\n(sweeping VROs now %u; if this is the L_q check, "
                         "rerun with a larger --Lq or --max-sweeping)\n", e, ex.what(), sw);
            return 3;
        }
        if (A.check) {
            for (auto& kv : out.pre_epoch_values) {
                ++checked;
                auto it = ref.find(kv.first);
                CHECK(it != ref.end() && it->second == kv.second, "epoch " << e << ": wrong value for key " << kv.first);
            }
        }
        std::unordered_map<uint32_t, std::string> fv;
        for (auto& t : out.dedup.oram_ops.txns) for (auto& qq : t.queries)
            if (qq.op == QueryOp::INSERT || qq.op == QueryOp::UPDATE) fv[qq.obj_key] = qq.val;
        for (auto& kv : out.dedup.final_state) {
            if (kv.second == QueryProxy::ObjFinalState::TERMINAL_DELETE || kv.second == QueryProxy::ObjFinalState::ABSENT) {
                ref.erase(kv.first);
            } else if (fv.count(kv.first)) {
                if (!ref.count(kv.first)) ks.add(kv.first);
                ref[kv.first] = fv[kv.first];
            }
        }

        if (e % static_cast<int>(A.interval) == 0 || e == E) {
            const auto& c = qp.costStats();
            uint64_t rd = 0, wr = 0;
            for (auto& sh : shards) { rd += sh.second.conn->slot_reads; wr += sh.second.conn->slot_writes; }
            auto d = [&](uint64_t now, uint64_t before) { return double(now - before); };
            const double ep = d(c.epochs, prev.epochs);
            const double useful = d(c.slots_workload_real, prev.slots_workload_real) + d(c.slots_insert, prev.slots_insert);
            const double spops = d(c.sp_ops, prev.sp_ops);
            const double oacc = 2.0 * spops;
            auto now = std::chrono::steady_clock::now();
            vroStats(al, ml, sw);
            char line[1024];
            std::snprintf(line, sizeof line,
                "%d,%zu,%u,%u,%u,%llu,%zu,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.3f,%.1f,%.1f,%.1f,%.1f,%.0f,%.0f,%.0f,%.0f\n",
                e, shards.size(), al, ml, sw, (unsigned long long)c.merges, ref.size(),
                2 * d(c.slots_workload_real, prev.slots_workload_real) / ep, 2 * d(c.slots_insert, prev.slots_insert) / ep,
                2 * d(c.slots_workload_dummy, prev.slots_workload_dummy) / ep,
                2 * d(c.slots_sweep_record, prev.slots_sweep_record) / ep, 2 * d(c.slots_sweep_padding, prev.slots_sweep_padding) / ep,
                d(c.evict_writes_real, prev.evict_writes_real) / ep, d(c.evict_writes_dummy, prev.evict_writes_dummy) / ep,
                spops / ep, useful / ep, spops / std::max(1.0, useful),
                d(rd, prev_rd) / ep, d(wr, prev_wr) / ep, oacc / ep, d(wr, prev_wr) / std::max(1.0, useful),
                d(c.resolve_bytes, prev.resolve_bytes) / ep, d(c.access_bytes, prev.access_bytes) / ep,
                d(c.evict_bytes, prev.evict_bytes) / ep,
                std::chrono::duration<double, std::milli>(now - t_int).count());
            csv << line; csv.flush();
            std::printf("  epoch %4d: shards %4zu  VROs %3u (max level %u, sweeping %u)  amp %.2fx  slot writes/useful op %.0f\n",
                        e, shards.size(), al, ml, sw, spops / std::max(1.0, useful), d(wr, prev_wr) / std::max(1.0, useful));
            std::fflush(stdout);
            prev = c; prev_rd = rd; prev_wr = wr; t_int = now;
        }
    }

    // ---- Final summary ------------------------------------------------------
    const auto& c = qp.costStats();
    uint64_t rd = 0, wr = 0, rtt = 0;
    for (auto& sh : shards) { rd += sh.second.conn->slot_reads; wr += sh.second.conn->slot_writes; rtt += sh.second.conn->read_round_trips; }
    const double Ep = double(c.epochs);
    const double useful = double(c.slots_workload_real + c.slots_insert);
    const double oacc = 2.0 * double(c.sp_ops);
    const double tot = double(c.sp_ops);
    auto pct = [&](double v) { return 100.0 * v / std::max(1.0, tot); };
    const double wr_real = 2.0 * c.slots_workload_real, ins = 2.0 * c.slots_insert, dum = 2.0 * c.slots_workload_dummy;
    const double swr = 2.0 * c.slots_sweep_record, swp = 2.0 * c.slots_sweep_padding;
    const double evr = double(c.evict_writes_real), evp = double(c.evict_writes_dummy);
    std::printf("\n=== summary over %d epochs (%.1f s wall) ===\n", E,
                std::chrono::duration<double>(std::chrono::steady_clock::now() - t_all).count());
    std::printf("final: %zu shards, %llu IOO activations, %llu merges, max concurrently sweeping VROs %llu, live keys %zu\n",
                shards.size(), (unsigned long long)c.ioo_activations, (unsigned long long)c.merges,
                (unsigned long long)max_sweeping_seen, ref.size());
    std::printf("DeFlex layer, SP ops per epoch (every SP op writes back):\n");
    std::printf("  workload real access  %9.2f  (%5.1f%%)  1 real + 1 sibling cover per slot\n", wr_real / Ep, pct(wr_real));
    std::printf("  insert                %9.2f  (%5.1f%%)\n", ins / Ep, pct(ins));
    std::printf("  dummy workload slot   %9.2f  (%5.1f%%)\n", dum / Ep, pct(dum));
    std::printf("  sweep record / pad    %9.2f / %.2f  (%5.1f%%)\n", swr / Ep, swp / Ep, pct(swr + swp));
    std::printf("  eviction real / pad   %9.2f / %.2f  (%5.1f%%)\n", evr / Ep, evp / Ep, pct(evr + evp));
    std::printf("  total                 %9.2f   useful client ops %.2f\n", tot / Ep, useful / Ep);
    // Every access slot (workload or sweep) leaves one record in the stash that
    // eviction must write back, so eviction work is attributed to sweep in
    // proportion to its share of access slots.
    const double access_slots = (wr_real + ins + dum + swr + swp) / 2.0;
    const double evict_per_slot = (evr + evp) / std::max(1.0, access_slots);
    const double sweep_slots = (swr + swp) / 2.0;
    const double sweep_total = (swr + swp) + sweep_slots * evict_per_slot;
    std::printf("  => SP-level write amplification      %.2fx\n", tot / std::max(1.0, useful));
    std::printf("     eviction writes per access slot   %.2f   (cf. (1+eta)*r = %.2f)\n",
                evict_per_slot, (1 + P.eta) * std::exp(P.eps_root / 2));
    std::printf("     sweep slots per useful op         %.2f\n", sweep_slots / std::max(1.0, useful));
    std::printf("     sweep incl. its eviction          %.2fx of the %.2fx (%.0f%%); without sweep %.2fx\n",
                sweep_total / std::max(1.0, useful), tot / std::max(1.0, useful), 100.0 * sweep_total / std::max(1.0, tot),
                (tot - sweep_total) / std::max(1.0, useful));
    std::printf("ORAM layer: %.1f slot reads + %.1f slot writes + %.2f read RTTs per RingORAM access\n",
                rd / std::max(1.0, oacc), wr / std::max(1.0, oacc), rtt / std::max(1.0, oacc));
    std::printf("  => physical slot writes per useful op %.0f  (slot reads %.0f)\n",
                wr / std::max(1.0, useful), rd / std::max(1.0, useful));
    std::printf("QP->SP sealed bytes per epoch: resolve %.0f, access %.0f, evict %.0f\n",
                c.resolve_bytes / Ep, c.access_bytes / Ep, c.evict_bytes / Ep);
    if (max_sweeping_seen > A.max_sweeping)
        std::printf("NOTE: %llu VROs swept concurrently > --max-sweeping %.0f used for param_check's L_q condition\n",
                    (unsigned long long)max_sweeping_seen, A.max_sweeping);

    if (A.check) {
        uint64_t where_bad = 0, val_bad = 0;
        for (auto& kv : ref) {
            int where = 0; std::string val;
            auto st = qp.stash().find(kv.first);
            if (st != qp.stash().end()) { ++where; val = st->second.val; }
            const uint32_t sh = 0; (void)sh;
            for (auto& s : shards)
                if (s.second.oram->pos_map_contains(kv.first)) { ++where; val = ServerProxy::unframeStored(s.second.oram->get(kv.first)); }
            if (where != 1) ++where_bad;
            else if (val != kv.second) ++val_bad;
        }
        CHECK(where_bad == 0, where_bad << " keys not stored exactly once");
        CHECK(val_bad == 0, val_bad << " keys with a wrong final value");
        std::printf("correctness: %llu returned values checked, %zu live keys verified\n", (unsigned long long)checked, ref.size());
    }
    if (!A.summary.empty()) {
        std::ofstream js(A.summary, std::ios::app);
        char buf[2048];
        auto per_useful = [&](double v) { return v / std::max(1.0, useful); };
        std::snprintf(buf, sizeof buf,
            "{\"C\":%u,\"alpha\":%g,\"b\":%u,\"W\":%u,\"eta\":%g,\"kappa\":%u,\"eps_root\":%g,"
            "\"q\":%d,\"insert\":%g,\"write\":%g,\"zipf\":%g,\"epochs\":%d,\"seed\":%d,"
            "\"shards\":%zu,\"merges\":%llu,\"max_sweeping\":%llu,\"live_keys\":%zu,"
            "\"amp\":%.4f,\"amp_no_sweep\":%.4f,\"amp_sweep\":%.4f,\"evict_per_slot\":%.4f,\"sweep_slots_per_useful\":%.4f,\"max_sweeping_limit\":%g,"
            "\"pu_access\":%.4f,\"pu_sweep_record\":%.4f,\"pu_sweep_pad\":%.4f,"
            "\"pu_evict_real\":%.4f,\"pu_evict_pad\":%.4f,\"pu_dummy\":%.4f,"
            "\"slot_writes_per_access\":%.3f,\"slot_reads_per_access\":%.3f,"
            "\"slot_writes_per_useful\":%.2f,\"slot_reads_per_useful\":%.2f,"
            "\"bytes_per_useful\":%.1f,\"failures\":%d}\n",
            P.shard_capacity, P.alpha_load, P.sweep_per_epoch, P.evict_every, P.eta, P.kappa, P.eps_root,
            int(A.q), A.insert, A.write, A.zipf, E, int(A.seed),
            shards.size(), (unsigned long long)c.merges, (unsigned long long)max_sweeping_seen, ref.size(),
            tot / std::max(1.0, useful), (tot - sweep_total) / std::max(1.0, useful), sweep_total / std::max(1.0, useful),
            evict_per_slot, sweep_slots / std::max(1.0, useful), A.max_sweeping,
            per_useful(wr_real + ins), per_useful(swr), per_useful(swp), per_useful(evr), per_useful(evp), per_useful(dum),
            wr / std::max(1.0, oacc), rd / std::max(1.0, oacc), per_useful(double(wr)), per_useful(double(rd)),
            per_useful(double(c.resolve_bytes + c.access_bytes + c.evict_bytes)), failures);
        js << buf;
    }
    std::printf("CSV written to %s\n", A.csv.c_str());
    std::cout << (failures ? "FAILURES: " : "BENCH OK ") << failures << "\n";
    return failures ? 1 : 0;
}
