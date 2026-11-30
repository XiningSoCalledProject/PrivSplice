// Simulation test for the DeFlex proxies (no network: server proxies are
// called directly).  Checks correctness against the dedup oracle and the
// structural properties the proof relies on.
#include "Query_Proxy.h"
#include "Server_Proxy.h"
#include "RingORAM.h"

#include <algorithm>
#include <cassert>
#include <iostream>
#include <map>
#include <memory>

struct Shard { std::unique_ptr<RingORAM> oram; std::unique_ptr<ServerProxy> sp; };
static bool g_allow_delete = false;
using MergedPR = QueryProxy::MergedProbeResult;

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

struct World {
    DeFlexParams P;
    QueryProxy qp;
    std::map<uint32_t, Shard> shards;
    std::map<uint32_t, std::string> ref;       // oracle: live key -> value
    uint32_t next_key = 1;
    std::mt19937_64 wrng;
    uint64_t merges = 0, activations = 0, evictions = 0, slots = 0, aborted_evictions = 0;

    void addShard(uint32_t id) {
        Shard s;
        s.oram.reset(new RingORAM());
        s.sp.reset(new ServerProxy(id, 0, s.oram.get(), true, P.shard_capacity + 1)  /* C_physical = C_usable + 1 */);
        s.sp->setFixedValueBytes(P.record_bytes);
        shards[id] = std::move(s);
    }

    MergedPR probe(const std::vector<ObjectProbe>& probes);
};

MergedPR World::probe(const std::vector<ObjectProbe>& probes) {
    std::vector<std::pair<ProbeReplyHeader, std::vector<ObjectProbe>>> replies;
    for (auto& kv : shards) {
        std::vector<ObjectProbe> pr = probes;
        kv.second.sp->fillProbesFromPosMap(pr);
        ProbeReplyHeader h; h.server_id = kv.first; h.capacity = kv.second.sp->remainingCapacity();
        replies.push_back({h, pr});
    }
    MergedPR m = QueryProxy::mergeProbeReplies(probes, replies);
    qp.noteShardRemaining(m);
    return m;
}

static std::unordered_map<uint32_t, std::vector<WireResult>>
execute(World& w, const std::vector<ShardBatch>& batches) {
    std::unordered_map<uint32_t, std::vector<WireResult>> res;
    for (const auto& b : batches) {
        std::vector<WireOp> ops;
        for (const auto& q : b.queries) {
            WireOp o; o.op = static_cast<uint8_t>(q.op); o.is_dummy = q.is_dummy;
            o.key = q.obj_key; o.tag = q.tag; o.val = q.val;
            ops.push_back(o);
        }
        // round-trip through the sealed, fixed-slot wire format
        ChannelKey key{}; key[0] = 7;
        std::string sealed = encryptBuffer(serializeBatch(ops, w.P.record_bytes), key, ProxyOp::BATCH_EXEC);
        ops = deserializeBatch(decryptBuffer(sealed, key, ProxyOp::BATCH_EXEC), w.P.record_bytes);
        RingORAM& o = *w.shards.at(b.shard_id).oram;
        uint64_t before = o.accesses;
        size_t log0 = o.oplog.size();
        auto r = w.shards.at(b.shard_id).sp->executeBatch(1, ops);
        w.shards.at(b.shard_id).sp->commitEpoch(1);
        uint64_t used = o.accesses - before;
        CHECK(used == 2 * ops.size(), "every op must cost exactly two ORAM accesses");
        for (size_t i = log0; i + 1 < o.oplog.size(); i += 2)
            CHECK(o.oplog[i].first == OpType::READ && o.oplog[i + 1].first != OpType::READ,
                  "every op must be (READ, write-type)");
        res[b.shard_id] = deserializeBatchReply(serializeBatchReply(r, w.P.record_bytes), w.P.record_bytes);
    }
    return res;
}

static EpochNode makeEpoch(World& w, uint64_t epoch, uint32_t ntx) {
    std::vector<uint32_t> live;
    for (auto& kv : w.ref) live.push_back(kv.first);
    std::uniform_int_distribution<int> opd(0, 9);
    for (uint32_t t = 0; t < ntx; ++t) {
        Txn tx; tx.client_id = t % 3; tx.txn_id = static_cast<uint32_t>(epoch * 1000 + t);
        int nq = 1 + static_cast<int>(w.wrng() % 3);
        bool incomplete = (w.wrng() % 15 == 0);          // tail never arrives
        for (int i = 0; i < nq; ++i) {
            Query q; q.received = true; q.last_one = (i == nq - 1) && !incomplete;
            int o = opd(w.wrng);
            if (o < 2 || live.empty()) { q.op = QueryOp::INSERT; q.obj_key = w.next_key++; }
            else {
                q.obj_key = (o == 9) ? (900000 + static_cast<uint32_t>(w.wrng() % 50))  // absent key
                                     : live[w.wrng() % live.size()];
                q.op = (o < 6) ? QueryOp::READ : (o < 8 ? QueryOp::UPDATE : QueryOp::DELETE);
            }
            if (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE)
                q.val = "v" + std::to_string(q.obj_key) + "@" + std::to_string(epoch) + "." + std::to_string(t);
            tx.queries.push_back(q);
        }
        w.qp.submitTxn(tx);
    }
    w.qp.sealEpoch();
    EpochNode node; w.qp.popEpoch(node);
    return node;
}

static void checkStore(World& w) {
    // every live key exists exactly once (shard or QP stash) with the oracle value
    std::map<uint32_t, int> count;
    std::map<uint32_t, std::string> val;
    for (auto& kv : w.shards)
        for (auto& r : kv.second.oram->m) { if (r.first == kReservedDummyKey) continue; count[r.first]++; val[r.first] = ServerProxy::unframeStored(r.second); }
    for (auto& kv : w.qp.stash()) { count[kv.first]++; val[kv.first] = kv.second.val; }
    for (auto& kv : w.ref) {
        CHECK(count[kv.first] == 1, "live key " << kv.first << " stored " << count[kv.first] << " times");
        CHECK(val[kv.first] == kv.second, "key " << kv.first << " has wrong value");
    }
    for (auto& kv : count)
        CHECK(w.ref.count(kv.first), "deleted/absent key " << kv.first << " still stored");
}

struct EpochStats { std::unordered_map<uint32_t, uint64_t> slots; std::map<uint32_t, size_t> evict_sizes; };

static void setup(World& w) {
    w.P.eps_root = 1.0;
    w.P.shard_capacity = 200;
    w.P.alpha_load = 0.4;
    w.P.sweep_per_epoch = 60;
    w.P.evict_every = 5;
    w.P.eta = 0.5;
    w.P.kappa = 1;
    w.P.resolve_list_len = 400;
    w.P.q_max = 40;
    w.P.record_bytes = 64;
    w.P.allow_delete = g_allow_delete;
    w.wrng.seed(12345);
    w.qp.configure(w.P, 777);
    w.qp.setIooProvisioner([&w](uint32_t a, uint32_t b) { w.addShard(a); w.addShard(b); ++w.activations; });

    // 4 initial shards = one 4-shard VRO; preload 100 records uniformly in it
    std::vector<uint32_t> init = {1, 2, 3, 4};
    for (uint32_t s : init) w.addShard(s);
    w.qp.bootstrapShards(init);
    std::vector<std::pair<uint32_t, uint32_t>> preload;
    for (uint32_t k = 0; k < 100; ++k) {
        uint32_t key = w.next_key++;
        uint32_t s = init[w.wrng() % init.size()];
        w.shards[s].oram->access(key, OpType::INSERT, ServerProxy::frameStored("init" + std::to_string(key)));
        w.ref[key] = "init" + std::to_string(key);
        preload.push_back({key, s});
    }
    auto tags = w.qp.assignBootstrapTags(preload);
    for (auto& kv : tags) CHECK(w.shards[kv.first].sp->assignTags(kv.second) == kv.second.size(), "tag assign");
}

static EpochStats stepEpoch(World& w, uint64_t e, EpochNode node) {
    EpochStats st;
    {
        auto sweep = w.qp.nextSweepItems();
        auto probes = w.qp.buildResolveList(node, sweep);
        CHECK(probes.size() == w.P.resolve_list_len, "Resolve list length must be L_q");
        auto merged = w.probe(probes);
        auto dedup = w.qp.dedupVersionChains(node, w.qp.initialExists(node, merged));
        w.qp.markValidation(node, dedup);
        for (auto& t : node.txns) {
            bool has_del = false;
            for (auto& q : t.queries) has_del |= (q.op == QueryOp::DELETE);
            if (has_del && !w.P.allow_delete)
                CHECK(w.qp.statusOf(t.client_id, t.txn_id) == TxnStatus::ABORTED, "DELETE txn must be rejected");
        }
        auto plan = w.qp.planEpoch(node, merged, dedup, sweep);
        w.slots += plan.num_access_slots;
        st.slots = plan.slots_per_vro;

        // structural: ops come in sibling pairs, one per half of the same VRO
        CHECK(plan.ops.size() == 2 * plan.num_access_slots, "two contacts per slot");
        for (size_t i = 0; i + 1 < plan.ops.size(); i += 2) {
            uint32_t a = plan.ops[i].first, b = plan.ops[i + 1].first;
            uint32_t va = w.qp.vros().vroIdOfShard(a), vb = w.qp.vros().vroIdOfShard(b);
            CHECK(va == vb, "pair spans two VROs");
            const Vro& V = w.qp.vros().vro(va);
            auto half = [&](uint32_t s) {
                return (std::find(V.shards.begin(), V.shards.end(), s) - V.shards.begin()) < V.half();
            };
            CHECK(half(a) != half(b), "pair not in opposite halves");
        }
        uint64_t expect_slots = sweep.size();
        for (auto& t : node.txns) for (auto& q : t.queries) if (q.received) ++expect_slots;
        CHECK(plan.num_access_slots == expect_slots, "one slot per query and per sweep item");

        auto pre_ref = w.ref;
        auto results = execute(w, w.qp.buildAccessBatches(plan));
        auto pre = w.qp.applyEpochResults(plan, dedup, results);
        for (auto& kv : pre)
            CHECK(pre_ref.count(kv.first) && pre_ref[kv.first] == kv.second, "pre-epoch value of " << kv.first);

        // oracle update from the (unchanged) dedup semantics
        std::unordered_map<uint32_t, std::string> fv;
        for (auto& t : dedup.oram_ops.txns) for (auto& q : t.queries)
            if (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE) fv[q.obj_key] = q.val;
        for (auto& kv : dedup.final_state) {
            if (kv.second == QueryProxy::ObjFinalState::TERMINAL_DELETE ||
                kv.second == QueryProxy::ObjFinalState::ABSENT) w.ref.erase(kv.first);
            else if (fv.count(kv.first)) w.ref[kv.first] = fv[kv.first];
        }

        if (w.qp.evictionPending()) {
            std::map<uint32_t, uint32_t> expectB;
            for (uint32_t vid : w.qp.vros().aliveIds()) expectB[vid] = w.qp.vros().evictionSlotsPerShard(vid);
            if (w.evictions % 7 == 3) {                    // inject a failed eviction
                auto failed = w.qp.planEviction();
                (void)failed;                               // "network error": nothing executed
                w.qp.abortEviction();
                checkStore(w);                              // nothing lost
                ++w.aborted_evictions;
            }
            auto ev = w.qp.planEviction();
            for (auto& b : ev) {
                st.evict_sizes[b.shard_id] = b.queries.size();
                uint32_t vid = w.qp.vros().vroIdOfShard(b.shard_id);
                CHECK(b.queries.size() == expectB[vid], "eviction size != B_t(V)");
            }
            size_t covered = 0;
            for (uint32_t vid : w.qp.vros().aliveIds()) covered += w.qp.vros().vro(vid).shards.size();
            CHECK(ev.size() == covered, "every shard of every VRO gets an eviction batch");
            execute(w, ev);
            w.qp.commitEviction();
            auto formed = w.qp.finishEviction();
            w.merges += formed.size();
            ++w.evictions;
        }
        checkStore(w);

        w.qp.ensureProvisioned();
        CHECK(!w.qp.planIooForNextEpoch().create_new_ioo, "headroom >= q_max after provisioning");
    }
    (void)e;
    return st;
}

static void cryptoTests() {
    ChannelKey k{}; for (size_t i = 0; i < k.size(); ++i) k[i] = static_cast<uint8_t>(i);
    std::string m = "hello deflex";
    std::string c1 = encryptBuffer(m, k, ProxyOp::BATCH_EXEC), c2 = encryptBuffer(m, k, ProxyOp::BATCH_EXEC);
    CHECK(c1 != c2, "fresh nonce per message");
    CHECK(decryptBuffer(c1, k, ProxyOp::BATCH_EXEC) == m, "AES-GCM roundtrip");
    bool rejected = false;
    std::string t = c1; t[t.size() / 2] ^= 1;
    try { decryptBuffer(t, k, ProxyOp::BATCH_EXEC); } catch (...) { rejected = true; }
    CHECK(rejected, "tampered ciphertext rejected");
    rejected = false;
    try { decryptBuffer(c1, k, ProxyOp::BATCH_REPLY); } catch (...) { rejected = true; }
    CHECK(rejected, "opcode bound as AAD");
    // batch length depends only on the op count
    std::vector<WireOp> a(3), b(3);
    a[0].op = 4; a[0].key = 9; a[0].tag = 99; a[0].val = "abc";
    b[0].op = 5; b[0].is_dummy = true; b[1].val = std::string(64, 'x');
    CHECK(serializeBatch(a, 64).size() == serializeBatch(b, 64).size(), "fixed-size batch encoding");
    CHECK(encryptBuffer(serializeBatch(a, 64), k, ProxyOp::BATCH_EXEC).size() ==
          encryptBuffer(serializeBatch(b, 64), k, ProxyOp::BATCH_EXEC).size(), "fixed-size sealed batch");
    std::vector<WireResult> ra(2), rb(2); ra[0].val = "value"; ra[0].tag = 5;
    CHECK(serializeBatchReply(ra, 64).size() == serializeBatchReply(rb, 64).size(), "fixed-size reply");
    std::cout << "crypto/wire tests done\n";
}

static void runSim(bool allow_delete) {
    g_allow_delete = allow_delete;
    World w;
    setup(w);
    for (uint64_t e = 0; e < 400; ++e) stepEpoch(w, e, makeEpoch(w, e, 12));
    std::cout << (allow_delete ? "[experimental DELETE] " : "[strict, no DELETE] ")
              << "epochs=400 slots=" << w.slots << " evictions=" << w.evictions
              << " (injected failures " << w.aborted_evictions << ") merges=" << w.merges
              << " ioo_activations=" << w.activations << " live_keys=" << w.ref.size()
              << " stash=" << w.qp.stash().size() << "\n";
}

int main() {
    cryptoTests();
    runSim(true);
    runSim(false);
    World w;
    g_allow_delete = false;
    setup(w);
    for (uint64_t e = 0; e < 400; ++e) stepEpoch(w, e, makeEpoch(w, e, 12));

    // Adjacency: two identical systems; in the last epoch one reads x, the
    // other reads y (same VRO, both on shards).  Public counts must match.
    {
        World a, b;
        setup(a); setup(b);
        for (uint64_t e = 0; e < 52; ++e) { stepEpoch(a, e, makeEpoch(a, e, 12)); stepEpoch(b, e, makeEpoch(b, e, 12)); }
        uint32_t x = 0, y = 0;
        std::map<uint32_t, uint32_t> where;
        for (auto& s : a.shards) for (auto& r : s.second.oram->m) if (r.first != kReservedDummyKey) where[r.first] = s.first;
        for (auto& p : where) {
            for (auto& q : where) {
                if (p.first == q.first) continue;
                if (a.qp.vros().vroIdOfShard(p.second) == a.qp.vros().vroIdOfShard(q.second)) { x = p.first; y = q.first; break; }
            }
            if (x) break;
        }
        CHECK(x != 0, "two keys in one VRO");
        uint64_t e = 52;
        for (; e < 55; ++e) {   // run up to an eviction epoch, last one differs
            bool last = (e == 54);
            auto mk = [&](World& w, uint32_t key) {
                Txn t; t.client_id = 1; t.txn_id = static_cast<uint32_t>(e * 1000);
                Query q; q.received = true; q.last_one = true; q.op = QueryOp::READ;
                q.obj_key = last ? key : x; t.queries.push_back(q);
                w.qp.submitTxn(t); w.qp.sealEpoch(); EpochNode n; w.qp.popEpoch(n); return n;
            };
            EpochStats sa = stepEpoch(a, e, mk(a, x));
            EpochStats sb = stepEpoch(b, e, mk(b, y));
            CHECK(sa.slots == sb.slots, "slots per VRO differ between adjacent workloads");
            CHECK(sa.evict_sizes == sb.evict_sizes, "eviction sizes differ between adjacent workloads");
            if (last) std::cout << "adjacency x=" << x << " y=" << y << ": slots/VRO and eviction sizes "
                                << ((sa.slots == sb.slots && sa.evict_sizes == sb.evict_sizes) ? "identical" : "DIFFER")
                                << " (eviction batches: " << sa.evict_sizes.size() << ")\n";
        }
    }

    std::cout << "final VROs (strict run):\n";
    for (uint32_t vid : w.qp.vros().aliveIds()) {
        const Vro& v = w.qp.vros().vro(vid);
        std::cout << "  VRO " << vid << " level " << v.level << " shards " << v.shards.size()
                  << " N_V " << v.lineage << " cap " << w.qp.vros().loadCap(v)
                  << " sweep " << (v.sweep_done ? "done" : "running") << "\n";
    }
    std::cout << (failures ? "FAILURES: " : "ALL CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
