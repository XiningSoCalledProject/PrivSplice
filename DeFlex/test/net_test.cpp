// net_test.cpp - the DeFlex proxies over REAL emp::NetIO sockets (loopback).
//
// Every server proxy runs ServerProxy::serveOneConnection() in its own thread;
// the query proxy uses its built-in NetIO transport (addServerProxy /
// connectToServerProxies, no setTransport).  IOO activation starts new server
// threads from the provisioner.  The same workload is also run through an
// in-process transport with the same seed; both runs must produce identical
// per-epoch results and identical final stores.
//
// build (emp-tool >= 1.0 needs C++20; RingORAM is still the in-memory stub):
//   g++ -std=c++20 -O2 -march=native -Isrc -I<emp-tool> -I<dir with RingORAM.h> \
//       src/Relocation.cpp src/Server_Proxy.cpp src/Query_Proxy.cpp test/net_test.cpp \
//       -lcrypto -lssl -pthread -o test/net
#include "Query_Proxy.h"
#include "Server_Proxy.h"
#include "RingORAM.h"

#include <emp-tool/emp-tool.h>
#include <deque>
#include <iostream>
#include <map>
#include <memory>
#include <random>
#include <thread>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

static ChannelKey key() { ChannelKey k{}; for (size_t i = 0; i < k.size(); ++i) k[i] = static_cast<uint8_t>(5 * i + 3); return k; }

static DeFlexParams params() {
    DeFlexParams P;
    P.eps_root = 1.0; P.shard_capacity = 200; P.alpha_load = 0.4;
    P.sweep_per_epoch = 60; P.evict_every = 5; P.eta = 0.5; P.kappa = 1;
    P.resolve_list_len = 400; P.q_max = 40; P.record_bytes = 64;
    return P;
}

struct Shard { std::unique_ptr<RingORAM> oram; std::unique_ptr<ServerProxy> sp; std::thread th; };

static std::vector<EpochNode> workload(uint32_t epochs) {
    std::mt19937_64 rng(4242);
    std::vector<EpochNode> out;
    std::vector<uint32_t> keys;
    for (uint32_t k = 1; k <= 100; ++k) keys.push_back(k);
    uint32_t next = 101;
    for (uint32_t e = 1; e <= epochs; ++e) {
        EpochNode n; n.epoch_id = e;
        for (uint32_t t = 0; t < 12; ++t) {
            Txn tx; tx.client_id = t % 3; tx.txn_id = e * 1000 + t;
            int nq = 1 + static_cast<int>(rng() % 3);
            for (int i = 0; i < nq; ++i) {
                Query q; q.received = true; q.last_one = (i == nq - 1);
                int o = static_cast<int>(rng() % 10);
                if (o < 2) { q.op = QueryOp::INSERT; q.obj_key = next++; keys.push_back(q.obj_key); }
                else { q.obj_key = keys[rng() % keys.size()]; q.op = o < 6 ? QueryOp::READ : QueryOp::UPDATE; }
                if (q.op != QueryOp::READ) q.val = "v" + std::to_string(q.obj_key) + "@" + std::to_string(e);
                tx.queries.push_back(q);
            }
            n.txns.push_back(tx);
        }
        out.push_back(n);
    }
    return out;
}

using Store = std::map<uint32_t, std::string>;
using Results = std::vector<std::map<uint32_t, std::string>>;

static Store collect(std::map<uint32_t, Shard>& shards, const QueryProxy& qp) {
    Store s;
    for (auto& kv : shards) for (auto& r : kv.second.oram->m) if (r.first != kReservedDummyKey) s[r.first] = ServerProxy::unframeStored(r.second);
    for (auto& kv : qp.stash()) s[kv.first] = kv.second.val;
    return s;
}

static void bootstrap(QueryProxy& qp, std::map<uint32_t, Shard>& shards) {
    qp.bootstrapShards({1, 2, 3, 4});
    std::vector<uint32_t> keys; for (uint32_t k = 1; k <= 100; ++k) keys.push_back(k);
    auto layout = qp.planInitialLayout(keys);
    for (auto& p : layout) shards[p.shard].oram->access(p.key, OpType::INSERT, ServerProxy::frameStored("init" + std::to_string(p.key)));
    qp.installInitialLayout(layout);
    qp.finishBootstrap();
}

static std::map<uint32_t, std::string> sorted(const std::unordered_map<uint32_t, std::string>& u) {
    return std::map<uint32_t, std::string>(u.begin(), u.end());
}

// ---------------------------------------------------------------- network run
static void runNetwork(const std::vector<EpochNode>& wl, Store& store, Results& res, size_t& nshards) {
    const DeFlexParams P = params();
    const int base_port = 23000 + static_cast<int>(getpid() % 2000) * 10;
    std::map<uint32_t, Shard> shards;
    std::unique_ptr<QueryProxy> qp(new QueryProxy());
    auto startShard = [&](uint32_t id) {
        if (shards.count(id)) return;                       // idempotent provisioner
        Shard& s = shards[id];
        s.oram.reset(new RingORAM());
        s.sp.reset(new ServerProxy(id, base_port + static_cast<int>(id), s.oram.get(), true, P.shard_capacity + 1));
        s.sp->setChannelKey(key());
        s.sp->setFixedValueBytes(P.record_bytes);
        ServerProxy* sp = s.sp.get();
        s.th = std::thread([sp] { sp->serveOneConnection(); });
        qp->addServerProxy(id, "127.0.0.1", base_port + static_cast<int>(id));
    };
    qp->configure(P, 777);
    qp->setChannelKey(key());
    qp->setIooProvisioner([&](uint32_t a, uint32_t b) { startShard(a); startShard(b); qp->connectToServerProxies(); });
    for (uint32_t id = 1; id <= 4; ++id) startShard(id);
    qp->connectToServerProxies();
    bootstrap(*qp, shards);
    for (const auto& n : wl) res.push_back(sorted(qp->runEpoch(n).pre_epoch_values));
    Store stash;
    for (auto& kv : qp->stash()) stash[kv.first] = kv.second.val;
    qp.reset();                                             // sends CLOSE on every link
    for (auto& kv : shards) kv.second.th.join();
    for (auto& kv : shards) for (auto& r : kv.second.oram->m) if (r.first != kReservedDummyKey) store[r.first] = ServerProxy::unframeStored(r.second);
    for (auto& kv : stash) store[kv.first] = kv.second;
    nshards = shards.size();
}

// ---------------------------------------------------------------- in-process run
class InProc : public ShardTransport {
public:
    std::map<uint32_t, Shard>* sm = nullptr;
    void send(uint32_t s, ProxyOp op, const std::string& sealed) override { q_[s].push_back(sm->at(s).sp->handleSealed(op, sealed)); }
    ProxyOp recv(uint32_t s, std::string& sealed) override { auto r = q_[s].front(); q_[s].pop_front(); sealed = r.second; return r.first; }
    std::vector<uint32_t> shards() const override { std::vector<uint32_t> o; for (auto& kv : *sm) o.push_back(kv.first); return o; }
private:
    std::map<uint32_t, std::deque<std::pair<ProxyOp, std::string>>> q_;
};

static void runInProcess(const std::vector<EpochNode>& wl, Store& store, Results& res, size_t& nshards) {
    const DeFlexParams P = params();
    std::map<uint32_t, Shard> shards;
    InProc tr; tr.sm = &shards;
    QueryProxy qp;
    auto addShard = [&](uint32_t id) {
        if (shards.count(id)) return;
        Shard& s = shards[id];
        s.oram.reset(new RingORAM());
        s.sp.reset(new ServerProxy(id, 0, s.oram.get(), true, P.shard_capacity + 1));
        s.sp->setChannelKey(key()); s.sp->setFixedValueBytes(P.record_bytes);
    };
    qp.configure(P, 777);
    qp.setChannelKey(key());
    qp.setTransport(&tr);
    qp.setIooProvisioner([&](uint32_t a, uint32_t b) { addShard(a); addShard(b); });
    for (uint32_t id = 1; id <= 4; ++id) addShard(id);
    bootstrap(qp, shards);
    for (const auto& n : wl) res.push_back(sorted(qp.runEpoch(n).pre_epoch_values));
    store = collect(shards, qp);
    nshards = shards.size();
}

int main() {
    const auto wl = workload(120);
    Store s_net, s_mem; Results r_net, r_mem; size_t n_net = 0, n_mem = 0;
    runInProcess(wl, s_mem, r_mem, n_mem);
    runNetwork(wl, s_net, r_net, n_net);
    CHECK(r_net.size() == wl.size(), "network run stopped early");
    size_t diff = 0;
    for (size_t i = 0; i < std::min(r_net.size(), r_mem.size()); ++i) diff += (r_net[i] != r_mem[i]);
    CHECK(diff == 0, diff << " epochs return different pre-epoch values over NetIO");
    CHECK(s_net == s_mem, "final stores differ between NetIO and in-process runs");
    CHECK(n_net == n_mem && n_net > 4, "IOO activation over the network");
    std::cout << "NetIO run: " << wl.size() << " epochs, " << n_net << " shards (" << (n_net - 4)
              << " started by the provisioner), " << s_net.size() << " live keys; "
              << "identical to the in-process run: " << ((diff == 0 && s_net == s_mem) ? "yes" : "NO") << "\n";
    std::cout << (failures ? "FAILURES: " : "ALL NET CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
