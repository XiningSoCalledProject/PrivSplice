// ringoram_integration.cpp - the full DeFlex pipeline on seal-oram-netio's
// RingORAM (uniform access path) instead of the in-memory stub.
//
// Build against the DeFlex variant of seal-oram-netio's RingORAM
// (tools/ringoram_harness/deflex) and the test connector / Util
// (tools/ringoram_harness/harness):
//   g++ -std=c++17 -O2 -Isrc -Itools/ringoram_harness/deflex -Itools/ringoram_harness/harness
//       -Itools/trace_equivalence -Itest/stubs src/Relocation.cpp src/Server_Proxy.cpp
//       src/Query_Proxy.cpp tools/ringoram_harness/deflex/RingORAM.cpp
//       test/ringoram_integration.cpp -lcrypto -lcryptopp -o ringoram_integration
//   (-Itest/stubs only supplies the emp-tool stub; RingORAM.h comes from deflex/.)
//
// Checks, over 150 epochs with IOO activations, merges and evictions:
//   * every value returned to clients (pre-epoch values) equals the oracle;
//   * at the end every live key is readable from exactly one place (QP stash
//     or one shard's RingORAM) with the oracle value;
#include "Query_Proxy.h"
#include "Server_Proxy.h"
#include "RingORAM.h"
#include "DeFlexBootstrap.h"

#include <cmath>
#include <deque>
#include <iostream>
#include <map>
#include <memory>
#include <random>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

static ChannelKey key() { ChannelKey k{}; for (size_t i = 0; i < k.size(); ++i) k[i] = static_cast<uint8_t>(7 * i + 1); return k; }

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

int main() {
    DeFlexParams P;
    P.eps_root = 1.0; P.shard_capacity = 200; P.alpha_load = 0.4;
    P.sweep_per_epoch = 60; P.evict_every = 5; P.eta = 0.5; P.kappa = 1;
    P.resolve_list_len = 400; P.q_max = 40; P.record_bytes = 64;
    // RingORAM block must hold one framed record: 4 (frame) + record_bytes,
    // plus Util's IV (16) - as in RingORAM_helper.cpp (+ 2*4 slack).
    const uint32_t block_size = 4 + P.record_bytes + Util::aes_block_size + 2 * sizeof(uint32_t);

    std::map<uint32_t, Shard> shards;
    InProc tr; tr.sm = &shards;
    QueryProxy qp;
    // Deployment path (M7): silent construction + one fixed-size bulk upload.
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
    qp.configure(P, 777);
    qp.setChannelKey(key());
    qp.setTransport(&tr);
    qp.setIooProvisioner([&](uint32_t a, uint32_t b) { addShard(a, {}); addShard(b, {}); });
    qp.bootstrapShards({1, 2, 3, 4});
    std::map<uint32_t, std::string> ref;
    std::vector<uint32_t> keys;
    for (uint32_t k = 1; k <= 100; ++k) keys.push_back(k);
    auto layout = qp.planInitialLayout(keys);
    std::map<uint32_t, std::vector<std::pair<uint32_t, std::string>>> per_shard;
    for (auto& p : layout) {
        std::string v = "init" + std::to_string(p.key);
        per_shard[p.shard].push_back({p.key, v});
        ref[p.key] = v;
    }
    for (uint32_t id = 1; id <= 4; ++id) addShard(id, per_shard[id]);
    uint64_t init_writes = 0;
    for (auto& sh : shards) {
        if (init_writes == 0) init_writes = sh.second.conn->slot_writes;
        CHECK(sh.second.conn->slot_writes == init_writes, "(M7) initial upload size differs between shards");
    }
    qp.installInitialLayout(layout);
    qp.finishBootstrap();

    std::mt19937_64 rng(4242);
    uint32_t next = 101;
    uint64_t checked = 0, evictions = 0;
    for (uint32_t e = 1; e <= 150; ++e) {
        EpochNode n; n.epoch_id = e;
        for (uint32_t t = 0; t < 12; ++t) {
            Txn tx; tx.client_id = t % 3; tx.txn_id = e * 1000 + t;
            int nq = 1 + static_cast<int>(rng() % 3);
            for (int i = 0; i < nq; ++i) {
                Query q; q.received = true; q.last_one = (i == nq - 1);
                int o = static_cast<int>(rng() % 10);
                if (o < 2) { q.op = QueryOp::INSERT; q.obj_key = next++; keys.push_back(q.obj_key); }
                else { q.obj_key = keys[rng() % keys.size()]; q.op = o < 6 ? QueryOp::READ : QueryOp::UPDATE; }
                if (q.op != QueryOp::READ) q.val = "v" + std::to_string(q.obj_key) + "@" + std::to_string(e) + "." + std::to_string(t);
                tx.queries.push_back(q);
            }
            n.txns.push_back(tx);
        }
        auto out = qp.runEpoch(n);
        evictions += out.evicted;
        for (auto& kv : out.pre_epoch_values) {
            ++checked;
            CHECK(ref.count(kv.first) && ref[kv.first] == kv.second, "epoch " << e << ": wrong value for key " << kv.first);
        }
        std::unordered_map<uint32_t, std::string> fv;
        for (auto& t : out.dedup.oram_ops.txns) for (auto& q : t.queries)
            if (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE) fv[q.obj_key] = q.val;
        for (auto& kv : out.dedup.final_state) {
            if (kv.second == QueryProxy::ObjFinalState::TERMINAL_DELETE || kv.second == QueryProxy::ObjFinalState::ABSENT) ref.erase(kv.first);
            else if (fv.count(kv.first)) ref[kv.first] = fv[kv.first];
        }
    }
    // ---- Two-layer cost report -------------------------------------------
    // DeFlex level: SP operations by purpose (each = 2 RingORAM accesses).
    // ORAM level  : slot I/O per RingORAM access, measured on the connector.
    {
        const auto& c = qp.costStats();
        uint64_t rd = 0, wr = 0, rtt = 0;
        for (auto& sh : shards) { rd += sh.second.conn->slot_reads; wr += sh.second.conn->slot_writes; rtt += sh.second.conn->read_round_trips; }
        const double E = double(c.epochs);
        const uint64_t useful = c.slots_workload_real + c.slots_insert;            // one real op each
        const uint64_t access_ops = 2 * (c.slots_workload_real + c.slots_insert + c.slots_workload_dummy
                                         + c.slots_sweep_record + c.slots_sweep_padding);
        CHECK(c.sp_ops == access_ops + c.evict_writes_real + c.evict_writes_dummy, "sp_ops accounting");
        const double oram_acc = 2.0 * double(c.sp_ops);
        std::cout << "  cost per epoch (DeFlex level, SP ops; each op = 2 RingORAM accesses):\n"
                  << "    workload real access : " << 2 * c.slots_workload_real / E << "  (1 real + 1 sibling cover per slot)\n"
                  << "    insert               : " << 2 * c.slots_insert / E << "\n"
                  << "    dummy workload slot  : " << 2 * c.slots_workload_dummy / E << "\n"
                  << "    sweep (record / pad) : " << 2 * c.slots_sweep_record / E << " / " << 2 * c.slots_sweep_padding / E << "\n"
                  << "    eviction (real / pad): " << c.evict_writes_real / E << " / " << c.evict_writes_dummy / E << "\n"
                  << "    total SP ops         : " << c.sp_ops / E << "  (useful client ops " << useful / E
                  << " -> amplification " << double(c.sp_ops) / std::max<uint64_t>(1, useful) << "x)\n"
                  << "    QP->SP bytes resolve/access/evict: " << c.resolve_bytes / E << " / " << c.access_bytes / E
                  << " / " << c.evict_bytes / E << "\n"
                  << "  ORAM level: " << rd / oram_acc << " slot reads + " << wr / oram_acc << " slot writes + "
                  << rtt / oram_acc << " read round trips per RingORAM access\n";
    }
    // Final sweep: every live key exactly once, with the oracle value.
    uint64_t found_stash = 0, found_shard = 0;
    for (auto& kv : ref) {
        int where = 0; std::string val;
        auto st = qp.stash().find(kv.first);
        if (st != qp.stash().end()) { ++where; val = st->second.val; ++found_stash; }
        for (auto& s : shards)
            if (s.second.oram->pos_map_contains(kv.first)) {
                ++where; ++found_shard;
                val = ServerProxy::unframeStored(s.second.oram->get(kv.first));
            }
        CHECK(where == 1, "key " << kv.first << " stored " << where << " times");
        CHECK(val == kv.second, "key " << kv.first << " final value differs");
    }
    std::cout << "RingORAM integration: 150 epochs, " << shards.size() << " shards, " << evictions
              << " evictions, " << checked << " returned values checked, live keys " << ref.size()
              << " (" << found_shard << " on shards, " << found_stash << " in QP stash)\n";
    std::cout << (failures ? "FAILURES: " : "ALL INTEGRATION CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
