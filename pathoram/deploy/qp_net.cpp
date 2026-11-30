// qp_net.cpp - the DeFlex query proxy over real sockets, driving pre-launched
// server proxies (deflex_sp_server), with the deflex_bench workload.
//
//   deflex_qp_net --sp-hosts 10.0.0.2,10.0.0.3 --sp-base-port 9000 --boot-offset 1000 \
//                 --max-shards 64 --C 1154 --alpha 0.4 --eta 0.25 --W 10 --b 60 \
//                 --epochs 200 --q 200 [--pace-us 0] [--key <64 hex>] --csv net.csv
//
// Shard i (1-based) lives on host sp-hosts[(i-1) % H], QP port sp-base-port+i,
// boot port sp-base-port+i+boot-offset.  New IOOs are activated on the next
// pre-launched shards (fail if more than --max-shards are needed).
//
// Per epoch it records the wall-clock latency of runEpoch (Resolve, access,
// eviction rounds over the network), and reports p50/p90/p99, throughput,
// pacing deadline misses (event E_time, when --pace-us > 0) and the
// DeFlex-level cost.  Returned values are checked against an oracle.
#include "Query_Proxy.h"
#include "NetFraming.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <random>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

using Clock = std::chrono::steady_clock;

struct Args {
    std::vector<std::string> hosts{"127.0.0.1"};
    int base_port = 9000, boot_offset = 1000, max_shards = 64;
    double C = 1154, alpha = 0.4, b = 60, W = 10, eta = 0.25, kappa = 1, eps = 1;
    double epochs = 200, q = 200, txn_size = 4, insert = 0.1, write = 0.3, zipf = 0;
    double init_shards = 8, init_fill = 0.8, record_bytes = 64, max_sweeping = 16, Lq = 0, qmax = 0;
    double seed = 1, pace_us = 0, check = 1, warmup = 5;
    std::string keyhex, csv = "deflex_net.csv";
};

static Args parse(int argc, char** argv) {
    Args a;
    std::map<std::string, double*> num = {
        {"--C", &a.C}, {"--alpha", &a.alpha}, {"--b", &a.b}, {"--W", &a.W}, {"--eta", &a.eta}, {"--kappa", &a.kappa},
        {"--eps", &a.eps}, {"--epochs", &a.epochs}, {"--q", &a.q}, {"--txn-size", &a.txn_size}, {"--insert", &a.insert},
        {"--write", &a.write}, {"--zipf", &a.zipf}, {"--init-shards", &a.init_shards}, {"--init-fill", &a.init_fill},
        {"--record-bytes", &a.record_bytes}, {"--max-sweeping", &a.max_sweeping}, {"--Lq", &a.Lq}, {"--qmax", &a.qmax},
        {"--seed", &a.seed}, {"--pace-us", &a.pace_us}, {"--check", &a.check}, {"--warmup", &a.warmup}};
    for (int i = 1; i < argc; ++i) {
        std::string f = argv[i];
        if (i + 1 >= argc) { std::fprintf(stderr, "missing value for %s\n", f.c_str()); std::exit(2); }
        std::string v = argv[++i];
        if (f == "--sp-hosts") { a.hosts.clear(); std::stringstream ss(v); std::string h; while (std::getline(ss, h, ',')) if (!h.empty()) a.hosts.push_back(h); }
        else if (f == "--sp-base-port") a.base_port = std::stoi(v);
        else if (f == "--boot-offset") a.boot_offset = std::stoi(v);
        else if (f == "--max-shards") a.max_shards = std::stoi(v);
        else if (f == "--key") a.keyhex = v;
        else if (f == "--csv") a.csv = v;
        else { auto it = num.find(f); if (it == num.end()) { std::fprintf(stderr, "unknown flag %s\n", f.c_str()); std::exit(2); } *it->second = std::atof(v.c_str()); }
    }
    if (a.Lq <= 0) a.Lq = a.q + a.b * a.max_sweeping;
    if (a.qmax <= 0) { const double m = a.q * a.insert, sd = std::sqrt(a.q * a.insert * (1 - a.insert)); a.qmax = std::min(a.q, std::ceil(m + 6 * sd + 1)); }
    return a;
}

class KeySampler {
public:
    explicit KeySampler(double t) : theta_(t) {}
    void add(uint32_t k) { keys_.push_back(k); if (theta_ > 0) cdf_.push_back((cdf_.empty() ? 0.0 : cdf_.back()) + std::pow(double(keys_.size()), -theta_)); }
    uint32_t pick(std::mt19937_64& r) const {
        if (theta_ <= 0) return keys_[r() % keys_.size()];
        std::uniform_real_distribution<double> u(0.0, cdf_.back());
        size_t i = std::upper_bound(cdf_.begin(), cdf_.end(), u(r)) - cdf_.begin();
        return keys_[std::min(i, keys_.size() - 1)];
    }
private:
    double theta_; std::vector<uint32_t> keys_; std::vector<double> cdf_;
};

static double pct(std::vector<double> v, double p) {
    if (v.empty()) return 0; std::sort(v.begin(), v.end());
    return v[std::min(v.size() - 1, static_cast<size_t>(p * (v.size() - 1) + 0.5))];
}

int main(int argc, char** argv) {
    const Args A = parse(argc, argv);
    const ChannelKey key = A.keyhex.empty() ? dxnet::testKey() : dxnet::parseKeyHex(A.keyhex);
    if (A.keyhex.empty()) std::fprintf(stderr, "[QP] WARNING: fixed test channel key (pass --key for a deployment)\n");
    DeFlexParams P;
    P.eps_root = A.eps; P.shard_capacity = static_cast<uint32_t>(A.C); P.alpha_load = A.alpha;
    P.sweep_per_epoch = static_cast<uint32_t>(A.b); P.evict_every = static_cast<uint32_t>(A.W);
    P.eta = A.eta; P.kappa = static_cast<uint32_t>(A.kappa);
    P.resolve_list_len = static_cast<uint32_t>(A.Lq); P.q_max = static_cast<uint32_t>(A.qmax);
    P.record_bytes = static_cast<uint32_t>(A.record_bytes); P.pace_round_us = static_cast<uint32_t>(A.pace_us);

    auto hostOf = [&](uint32_t id) { return A.hosts[(id - 1) % A.hosts.size()]; };
    auto portOf = [&](uint32_t id) { return A.base_port + static_cast<int>(id); };
    std::map<uint32_t, bool> booted;
    // BOOT one shard: exactly C entries (M7), then register its protocol link.
    QueryProxy qp;
    auto boot = [&](uint32_t id, const std::vector<std::pair<uint32_t, std::string>>& recs) {
        if (booted.count(id)) return;
        if (static_cast<int>(id) > A.max_shards)
            throw std::runtime_error("shard " + std::to_string(id) + " needed but only --max-shards " + std::to_string(A.max_shards) + " launched");
        std::unique_ptr<emp::NetIO> bio(new emp::NetIO(hostOf(id).c_str(), portOf(id) + A.boot_offset, true));
        dxnet::sendFramed(bio.get(), dxnet::BOOT, encryptBuffer(dxnet::encodeBoot(recs, P.shard_capacity, P.record_bytes), key, dxnet::BOOT));
        std::string ack;
        if (dxnet::recvFramed(bio.get(), ack) != dxnet::BOOT_ACK) throw std::runtime_error("bad BOOT_ACK from shard " + std::to_string(id));
        (void)decryptBuffer(ack, key, dxnet::BOOT_ACK);
        qp.addServerProxy(id, hostOf(id), portOf(id));
        booted[id] = true;
    };

    std::printf("DeFlex over the network: %zu SP host(s), C=%u alpha=%.2f b=%u W=%u eta=%.2f | q=%d/epoch insert=%.2f write=%.2f | "
                "L_q=%u q_max=%u pace=%u us | epochs=%d\n", A.hosts.size(), P.shard_capacity, P.alpha_load, P.sweep_per_epoch,
                P.evict_every, P.eta, int(A.q), A.insert, A.write, P.resolve_list_len, P.q_max, P.pace_round_us, int(A.epochs));
    std::fflush(stdout);
    try {
        qp.configure(P, static_cast<uint64_t>(A.seed) * 7919 + 1);
        qp.setChannelKey(key);
        qp.setIooProvisioner([&](uint32_t a, uint32_t b) { boot(a, {}); boot(b, {}); qp.connectToServerProxies(); });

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
        std::map<uint32_t, std::vector<std::pair<uint32_t, std::string>>> per;
        for (auto& p : layout) { std::string v = "i" + std::to_string(p.key); per[p.shard].push_back({p.key, v}); ref[p.key] = v; ks.add(p.key); }
        auto tb = Clock::now();
        for (uint32_t id : init_ids) boot(id, per[id]);
        qp.connectToServerProxies();
        qp.installInitialLayout(layout);
        qp.finishBootstrap();
        qp.resetCostStats();
        std::printf("[QP] bootstrapped %u shards with %u records in %.2f s\n", S0, n0, std::chrono::duration<double>(Clock::now() - tb).count());

        std::ofstream csv(A.csv);
        csv << "epoch,shards,latency_ms,sp_ops,evicted\n";
        std::mt19937_64 rng(static_cast<uint64_t>(A.seed));
        uint32_t next_key = n0 + 1;
        uint64_t checked = 0, bad = 0, prev_ops = 0;
        std::vector<double> lat, lat_evict, lat_plain;
        const int E = static_cast<int>(A.epochs), Q = static_cast<int>(A.q), TS = std::max(1, int(A.txn_size));
        const auto t_all = Clock::now();
        for (int e = 1; e <= E; ++e) {
            EpochNode n; n.epoch_id = static_cast<uint64_t>(e);
            int left = Q; uint32_t tid = 0, inserts = 0;
            while (left > 0) {
                Txn tx; tx.client_id = tid % 16; tx.txn_id = static_cast<uint32_t>(e) * 100000u + tid; ++tid;
                const int nq = std::min(left, 1 + static_cast<int>(rng() % TS));
                for (int i = 0; i < nq; ++i) {
                    Query qr; qr.received = true; qr.last_one = (i == nq - 1);
                    std::uniform_real_distribution<double> u(0, 1);
                    if (u(rng) < A.insert && inserts < P.q_max) { qr.op = QueryOp::INSERT; qr.obj_key = next_key++; ++inserts; }
                    else { qr.obj_key = ks.pick(rng); qr.op = (u(rng) < A.write) ? QueryOp::UPDATE : QueryOp::READ; }
                    if (qr.op != QueryOp::READ) qr.val = "v" + std::to_string(qr.obj_key) + "@" + std::to_string(e);
                    tx.queries.push_back(qr);
                }
                left -= nq; n.txns.push_back(tx);
            }
            const auto t0 = Clock::now();
            auto out = qp.runEpoch(n);
            const double ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
            if (e > A.warmup) { lat.push_back(ms); (out.evicted ? lat_evict : lat_plain).push_back(ms); }
            const auto& c = qp.costStats();
            csv << e << "," << booted.size() << "," << ms << "," << (c.sp_ops - prev_ops) << "," << (out.evicted ? 1 : 0) << "\n";
            prev_ops = c.sp_ops;
            if (A.check) for (auto& kv : out.pre_epoch_values) {
                ++checked; auto it = ref.find(kv.first);
                if (it == ref.end() || it->second != kv.second) ++bad;
            }
            std::unordered_map<uint32_t, std::string> fv;
            for (auto& t : out.dedup.oram_ops.txns) for (auto& qq : t.queries)
                if (qq.op == QueryOp::INSERT || qq.op == QueryOp::UPDATE) fv[qq.obj_key] = qq.val;
            for (auto& kv : out.dedup.final_state) {
                if (kv.second == QueryProxy::ObjFinalState::TERMINAL_DELETE || kv.second == QueryProxy::ObjFinalState::ABSENT) ref.erase(kv.first);
                else if (fv.count(kv.first)) { if (!ref.count(kv.first)) ks.add(kv.first); ref[kv.first] = fv[kv.first]; }
            }
            if (e % 20 == 0 || e == E)
                std::printf("  epoch %4d: shards %3zu  latency %.1f ms (p50 so far %.1f ms)\n", e, booted.size(), ms, pct(lat, 0.5));
            std::fflush(stdout);
        }
        const double total_s = std::chrono::duration<double>(Clock::now() - t_all).count();
        const auto& c = qp.costStats();
        double mean = 0; for (double x : lat) mean += x; mean /= std::max<size_t>(1, lat.size());
        std::printf("\n=== %d epochs over the network (%.1f s) ===\n", E, total_s);
        std::printf("shards %zu, merges %llu; DeFlex amplification %.2fx\n", booted.size(), (unsigned long long)c.merges,
                    double(c.sp_ops) / std::max<double>(1, double(c.slots_workload_real + c.slots_insert)));
        std::printf("epoch latency (after %d warm-up epochs): mean %.2f ms, p50 %.2f, p90 %.2f, p99 %.2f, max %.2f ms\n",
                    int(A.warmup), mean, pct(lat, 0.5), pct(lat, 0.9), pct(lat, 0.99), pct(lat, 1.0));
        std::printf("   epochs without eviction p50 %.2f ms, with eviction p50 %.2f ms\n", pct(lat_plain, 0.5), pct(lat_evict, 0.5));
        std::printf("throughput: %.0f client queries/s (q=%d per epoch, back-to-back epochs)\n", A.q * 1000.0 / std::max(1e-9, mean), Q);
        if (A.pace_us > 0) std::printf("pacing: %llu deadline misses (E_time)\n", (unsigned long long)qp.paceMisses());
        if (A.check) std::printf("correctness: %llu returned values checked, %llu wrong\n", (unsigned long long)checked, (unsigned long long)bad);
        std::printf("CSV written to %s\n", A.csv.c_str());
        std::cout << (bad ? "NET RUN FAILED\n" : "NET RUN OK\n");
        return bad ? 1 : 0;
    } catch (const std::exception& ex) {
        std::fprintf(stderr, "[QP] fatal: %s\n", ex.what());
        return 1;
    }
}
