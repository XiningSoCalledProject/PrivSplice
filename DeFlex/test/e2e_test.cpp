// End-to-end tests through QueryProxy::runEpoch / recover with an in-process
// transport (sealed messages go through ServerProxy::handleSealed).
//
//  1. SP undo-before-mutate: fail the storage at EVERY access of a batch,
//     roll back, check the shard equals its pre-batch state; rollback twice
//     (idempotent).
//  2. Capacity: C_usable = C_physical - 1 on the SP; a mismatch with the QP's
//     shard_capacity is detected; the reserved key is rejected.
//  3. Normal run: 300 epochs, oracle consistency, uniform (READ, W) pattern,
//     constant Resolve size, txn states (COMMITTED only after the checkpoint).
//  4. Failure + recovery: inject a transport failure at many points (before
//     and after delivery), recover, and check (a) the store equals the oracle,
//     (b) the replayed epoch's observable trace equals the failure-free run's.
//  5. Query-proxy crash: throw away the QP object, build a new one, recover().
//  6. Observable-trace adjacency: read x vs read y in one VRO -> identical
//     (shard, opcode, sealed length) sequences.
#include "Query_Proxy.h"
#include "Server_Proxy.h"
#include "RingORAM.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <unistd.h>
#include <deque>
#include <iostream>
#include <map>
#include <memory>
#include <set>
#include <tuple>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

static ChannelKey testKey() { ChannelKey k{}; for (size_t i = 0; i < k.size(); ++i) k[i] = static_cast<uint8_t>(3 * i + 1); return k; }

// Checkpoint files go to $DEFLEX_TEST_DIR if set, else a fresh mkdtemp()
// directory under $TMPDIR (default /tmp); removed at exit.
static std::string g_test_dir;
static std::string testDir() {
    if (!g_test_dir.empty()) return g_test_dir;
    if (const char* d = std::getenv("DEFLEX_TEST_DIR")) { g_test_dir = d; return g_test_dir; }
    const char* t = std::getenv("TMPDIR");
    std::string tmpl = std::string(t && *t ? t : "/tmp") + "/deflex_e2e_XXXXXX";
    std::vector<char> buf(tmpl.begin(), tmpl.end()); buf.push_back('\0');
    if (!mkdtemp(buf.data())) throw std::runtime_error("mkdtemp failed for " + tmpl);
    g_test_dir = buf.data();
    std::atexit([] { std::string cmd = "rm -rf '" + g_test_dir + "'"; if (!std::getenv("DEFLEX_TEST_DIR")) { int rc = std::system(cmd.c_str()); (void)rc; } });
    return g_test_dir;
}

struct Shard { std::unique_ptr<RingORAM> oram; std::unique_ptr<ServerProxy> sp; };

// One observable message: (round, shard, opcode, sealed length).
using Obs = std::tuple<uint32_t, uint32_t, int, size_t>;

class InProcTransport : public ShardTransport {
public:
    std::map<uint32_t, Shard>* shard_map = nullptr;
    // failure injection: the fail_at-th send fails; drop_reply=true means the
    // SP DID execute the message but its reply is lost.
    uint64_t sends = 0, fail_at = 0;
    bool drop_reply = false;
    std::vector<Obs> trace;
    uint32_t round = 0;
    bool last_was_recv = true;

    void send(uint32_t shard, ProxyOp op, const std::string& sealed) override {
        ++sends;
        if (last_was_recv) { ++round; last_was_recv = false; }
        trace.emplace_back(round, shard, static_cast<int>(op), sealed.size());
        auto it = shard_map->find(shard);
        if (it == shard_map->end()) throw std::runtime_error("no such shard");
        if (fail_at && sends == fail_at && !drop_reply) { reset(); throw std::runtime_error("injected: send lost"); }
        auto reply = it->second.sp->handleSealed(op, sealed);
        if (fail_at && sends == fail_at) { reset(); throw std::runtime_error("injected: reply lost"); }
        pending[shard].push_back(reply);
    }
    ProxyOp recv(uint32_t shard, std::string& sealed) override {
        last_was_recv = true;
        auto& q = pending[shard];
        if (q.empty()) throw std::runtime_error("recv: connection reset");
        sealed = q.front().second;
        ProxyOp op = q.front().first;
        q.pop_front();
        return op;
    }
    std::vector<uint32_t> shards_list() const { std::vector<uint32_t> o; for (auto& kv : *shard_map) o.push_back(kv.first); return o; }
    std::vector<uint32_t> shards() const override { return shards_list(); }
    void reset() { pending.clear(); }
private:
    std::map<uint32_t, std::deque<std::pair<ProxyOp, std::string>>> pending;
};

struct World {
    DeFlexParams P;
    std::unique_ptr<QueryProxy> qp;
    std::map<uint32_t, Shard> shards;
    InProcTransport tr;
    std::map<uint32_t, std::string> ref;
    uint32_t next_key = 1;
    std::mt19937_64 wrng;
    std::string ckpt;
    uint64_t seed = 777;

    void addShard(uint32_t id) {
        if (shards.count(id)) return;                    // provisioner must be idempotent
        Shard s;
        s.oram.reset(new RingORAM());
        s.sp.reset(new ServerProxy(id, 0, s.oram.get(), true, P.shard_capacity + 1));
        s.sp->setChannelKey(testKey());
        s.sp->setFixedValueBytes(P.record_bytes);
        shards[id] = std::move(s);
    }
    void makeQp() {
        qp.reset(new QueryProxy());
        qp->configure(P, seed);
        qp->setChannelKey(testKey());
        qp->setTransport(&tr);
        qp->setCheckpointPath(ckpt);
        qp->setIooProvisioner([this](uint32_t a, uint32_t b) { addShard(a); addShard(b); });
    }
};

static void setup(World& w, const std::string& name) {
    w.P.eps_root = 1.0; w.P.shard_capacity = 200; w.P.alpha_load = 0.4;
    w.P.sweep_per_epoch = 60; w.P.evict_every = 5; w.P.eta = 0.5; w.P.kappa = 1;
    w.P.resolve_list_len = 400; w.P.q_max = 40; w.P.record_bytes = 64;
    w.ckpt = testDir() + "/ckpt_" + name;
    std::remove(w.ckpt.c_str());
    std::remove((w.ckpt + ".intent").c_str());
    w.wrng.seed(12345);
    w.tr.shard_map = &w.shards;
    w.makeQp();
    std::vector<uint32_t> init = {1, 2, 3, 4};
    for (uint32_t s : init) w.addShard(s);
    w.qp->bootstrapShards(init);
    std::vector<uint32_t> keys;
    for (int i = 0; i < 100; ++i) keys.push_back(w.next_key++);
    auto layout = w.qp->planInitialLayout(keys);
    std::vector<std::pair<uint32_t, uint32_t>> ks;
    for (auto& p : layout) {
        w.shards[p.shard].oram->access(p.key, OpType::INSERT, ServerProxy::frameStored("init" + std::to_string(p.key)));
        w.ref[p.key] = "init" + std::to_string(p.key);
        ks.push_back({p.key, p.shard});
    }
    CHECK(QueryProxy::uniformLooking(w.qp->vros(), ks), "planned layout should look uniform");
    w.qp->installInitialLayout(layout);
    w.qp->finishBootstrap();
}

static EpochNode makeEpoch(World& w, uint64_t e, uint32_t ntx) {
    std::vector<uint32_t> live;
    for (auto& kv : w.ref) live.push_back(kv.first);
    EpochNode node; node.epoch_id = e;
    for (uint32_t t = 0; t < ntx; ++t) {
        Txn tx; tx.client_id = t % 3; tx.txn_id = static_cast<uint32_t>(e * 1000 + t);
        int nq = 1 + static_cast<int>(w.wrng() % 3);
        bool incomplete = (w.wrng() % 15 == 0);
        for (int i = 0; i < nq; ++i) {
            Query q; q.received = true; q.last_one = (i == nq - 1) && !incomplete;
            int o = static_cast<int>(w.wrng() % 10);
            if (o < 2 || live.empty()) { q.op = QueryOp::INSERT; q.obj_key = w.next_key++; }
            else {
                q.obj_key = (o == 9) ? (900000 + static_cast<uint32_t>(w.wrng() % 50)) : live[w.wrng() % live.size()];
                q.op = (o < 6) ? QueryOp::READ : QueryOp::UPDATE;
            }
            if (q.op != QueryOp::READ) q.val = "v" + std::to_string(q.obj_key) + "@" + std::to_string(e) + "." + std::to_string(t);
            tx.queries.push_back(q);
        }
        node.txns.push_back(tx);
    }
    return node;
}

static void applyOracle(World& w, const QueryProxy::DedupResult& d) {
    std::unordered_map<uint32_t, std::string> fv;
    for (auto& t : d.oram_ops.txns) for (auto& q : t.queries)
        if (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE) fv[q.obj_key] = q.val;
    for (auto& kv : d.final_state) {
        if (kv.second == QueryProxy::ObjFinalState::TERMINAL_DELETE || kv.second == QueryProxy::ObjFinalState::ABSENT) w.ref.erase(kv.first);
        else if (fv.count(kv.first)) w.ref[kv.first] = fv[kv.first];
    }
}

static bool storeMatches(World& w, const char* where) {
    std::map<uint32_t, int> cnt; std::map<uint32_t, std::string> val;
    for (auto& kv : w.shards) for (auto& r : kv.second.oram->m) {
        if (r.first == kReservedDummyKey) continue;
        cnt[r.first]++; val[r.first] = ServerProxy::unframeStored(r.second);
    }
    for (auto& kv : w.qp->stash()) { cnt[kv.first]++; val[kv.first] = kv.second.val; }
    bool ok = true;
    for (auto& kv : w.ref) if (cnt[kv.first] != 1 || val[kv.first] != kv.second) ok = false;
    for (auto& kv : cnt) if (!w.ref.count(kv.first)) ok = false;
    CHECK(ok, "store != oracle " << where);
    return ok;
}

static void checkPattern(World& w, std::map<uint32_t, size_t>& pos) {
    for (auto& kv : w.shards) {
        auto& log = kv.second.oram->oplog;
        size_t i = pos.count(kv.first) ? pos[kv.first] : 1;     // skip the dummy-block INSERT
        for (; i + 1 < log.size(); i += 2)
            CHECK(log[i].first == OpType::READ && log[i + 1].first != OpType::READ,
                  "shard " << kv.first << ": op is not (READ, write-type)");
        pos[kv.first] = i;
    }
}

// ---------------------------------------------------------------------------
static void spUndoTests() {
    const uint32_t C = 6;
    // Build a reference shard state, then fail at every access of a batch.
    for (uint64_t fail = 1;; ++fail) {
        RingORAM o;
        ServerProxy sp(9, 0, &o, true, C + 1);
        sp.setChannelKey(testKey());
        sp.setFixedValueBytes(16);
        o.access(1, OpType::INSERT, ServerProxy::frameStored("a")); o.access(2, OpType::INSERT, ServerProxy::frameStored("b"));
        sp.assignTags({{1, 11}, {2, 22}});
        auto before = o.m;
        std::vector<WireOp> ops(5);
        ops[0].op = 4; ops[0].key = 1;                                 // EXTRACT 1
        ops[1].op = 5; ops[1].key = 3; ops[1].val = "c"; ops[1].tag = 33;  // WRITE new
        ops[2].op = 5; ops[2].key = 2; ops[2].val = "B"; ops[2].tag = 22;  // WRITE existing
        ops[3].op = 5; ops[3].is_dummy = true;
        ops[4].op = 4; ops[4].key = 2;                                 // EXTRACT 2
        o.fail_at = o.accesses + fail;
        bool threw = false;
        try { sp.executeBatch(7, ops); } catch (...) { threw = true; }
        o.fail_at = 0;
        sp.rollbackTo(6);
        bool same = (o.m == before);
        CHECK(same, "rollback after failure at access " << fail << " did not restore the shard");
        sp.rollbackTo(6);
        CHECK(o.m == before, "second rollback not idempotent");
        std::vector<ObjectProbe> pr(2); pr[0].kind = ProbeKind::TAG; pr[0].tag = 11; pr[1].kind = ProbeKind::TAG; pr[1].tag = 33;
        sp.fillProbesFromPosMap(pr);
        CHECK(pr[0].found && pr[0].key == 1 && !pr[1].found, "tag index not restored (fail at " << fail << ")");
        if (!threw) break;                 // the whole batch ran: every failure point covered
    }
    // Capacity: C_usable = C_physical - 1; the reserved key is not a user key.
    {
        RingORAM o;
        ServerProxy sp(9, 0, &o, true, C + 1);
        sp.setChannelKey(testKey()); sp.setFixedValueBytes(16);
        CHECK(sp.usableCapacity() == C && sp.remainingCapacity() == C, "C_usable = C_physical - 1");
        std::vector<WireOp> w(C + 1);
        for (uint32_t i = 0; i <= C; ++i) { w[i].op = 5; w[i].key = 100 + i; w[i].val = "x"; }
        bool cap = false;
        try { sp.executeBatch(1, w); } catch (...) { cap = true; }
        CHECK(cap && sp.remainingCapacity() == 0, "C_usable+1-th record must hit E_cap");
        sp.rollbackTo(0);
        CHECK(sp.remainingCapacity() == C, "rollback frees the slots");
        std::vector<WireOp> r(1); r[0].op = 5; r[0].key = kReservedDummyKey;
        bool rej = false;
        try { sp.executeBatch(2, r); } catch (...) { rej = true; }
        CHECK(rej, "real op on the reserved key must be rejected");
    }
    std::cout << "SP undo-before-mutate / idempotent rollback / C_usable: done\n";
}

// ---------------------------------------------------------------------------
struct EpochTrace { std::vector<Obs> obs; };

static std::vector<Obs> stripRounds(const std::vector<Obs>& v) {
    std::vector<Obs> o;
    for (auto& x : v) if (std::get<2>(x) != static_cast<int>(ProxyOp::EPOCH_COMMIT) &&
                          std::get<2>(x) != static_cast<int>(ProxyOp::ROLLBACK))
        o.emplace_back(0, std::get<1>(x), std::get<2>(x), std::get<3>(x));
    return o;
}

static std::vector<Obs> runOne(World& w, const EpochNode& node, QueryProxy::EpochOutcome* out = nullptr) {
    size_t t0 = w.tr.trace.size();
    auto o = w.qp->runEpoch(node);
    applyOracle(w, o.dedup);
    CHECK(o.durable, "epoch must be durable");
    for (auto& t : node.txns) {
        TxnStatus st = w.qp->statusOf(t.client_id, t.txn_id);
        CHECK(st == TxnStatus::COMMITTED || st == TxnStatus::ABORTED, "final txn state");
    }
    if (out) *out = o;
    return stripRounds(std::vector<Obs>(w.tr.trace.begin() + static_cast<long>(t0), w.tr.trace.end()));
}

static void normalRun() {
    World w; setup(w, "normal");
    {   // (M7) bootstrap tag installation: every shard, one message, same length
        std::map<uint32_t, int> per; std::set<size_t> lens;
        for (auto& o : w.tr.trace)
            if (std::get<2>(o) == static_cast<int>(ProxyOp::TAG_ASSIGN)) { per[std::get<1>(o)]++; lens.insert(std::get<3>(o)); }
        CHECK(per.size() == w.shards.size() && lens.size() == 1, "TAG_ASSIGN must reach every shard with one fixed length");
        for (auto& kv : per) CHECK(kv.second == 1, "one TAG_ASSIGN per shard");
    }
    std::map<uint32_t, size_t> pos;
    for (auto& kv : w.shards) pos[kv.first] = kv.second.oram->oplog.size();   // after the test's own preload
    size_t probe_len = 0;
    uint64_t evictions = 0;
    for (uint64_t e = 1; e <= 300; ++e) {
        size_t t0 = w.tr.trace.size();
        QueryProxy::EpochOutcome o;
        runOne(w, makeEpoch(w, e, 12), &o);
        evictions += o.evicted;
        for (size_t i = t0; i < w.tr.trace.size(); ++i)
            if (std::get<2>(w.tr.trace[i]) == static_cast<int>(ProxyOp::PROBE_POSMAP)) {
                if (!probe_len) probe_len = std::get<3>(w.tr.trace[i]);
                CHECK(std::get<3>(w.tr.trace[i]) == probe_len, "Resolve message size must be constant");
            }
        storeMatches(w, "normal run");
        checkPattern(w, pos);
    }
    size_t undo = 0;
    for (auto& kv : w.shards) undo += kv.second.sp->pendingUndoEpochs();
    CHECK(undo == 0, "EPOCH_COMMIT should have discarded all undo logs");
    std::cout << "normal run: 300 epochs, " << evictions << " evictions, " << w.shards.size()
              << " shards, live keys " << w.ref.size() << ": done\n";
}

// Failure at many send positions inside one epoch; compare with a clean twin.
static void failureRecovery(uint64_t fe, uint64_t step) {
    uint64_t trials = 0, recovered = 0;
    for (int drop = 0; drop < 2; ++drop) {
        for (uint64_t fail_pos = 1; fail_pos < 200; fail_pos += step) {
            World a, b;
            setup(a, "fa"); setup(b, "fb");
            // identical warm-up; epoch 10 is an eviction epoch (evict_every = 5)
            for (uint64_t e = 1; e < fe; ++e) { runOne(a, makeEpoch(a, e, 12)); runOne(b, makeEpoch(b, e, 12)); }
            EpochNode na = makeEpoch(a, fe, 12), nb = makeEpoch(b, fe, 12);
            auto clean = runOne(b, nb);
            a.tr.fail_at = a.tr.sends + fail_pos;
            a.tr.drop_reply = (drop == 1);
            size_t t0 = a.tr.trace.size();
            bool failed = false;
            try { auto o = a.qp->runEpoch(na); applyOracle(a, o.dedup); } catch (...) { failed = true; }
            a.tr.fail_at = 0;
            if (!failed) continue;                       // fail_pos beyond this epoch's messages
            ++trials;
            CHECK(a.qp->recoveryRequired(), "failure must set recovery_required");
            bool refused = false;
            try { a.qp->runEpoch(na); } catch (...) { refused = true; }
            CHECK(refused, "QP must stop serving until recovered");
            for (auto& t : na.txns)
                CHECK(a.qp->statusOf(t.client_id, t.txn_id) != TxnStatus::COMMITTED, "no COMMITTED before durability");
            size_t t1 = a.tr.trace.size();
            QueryProxy::EpochOutcome rep;
            bool replayed = a.qp->recover(&rep);
            CHECK(replayed, "intent must be replayed");
            applyOracle(a, rep.dedup);
            // trace of the replay (after the ROLLBACK broadcast) == clean run
            std::vector<Obs> after = stripRounds(std::vector<Obs>(a.tr.trace.begin() + static_cast<long>(t1), a.tr.trace.end()));
            CHECK(after == clean, "replayed epoch trace differs from the failure-free trace (fail_pos " << fail_pos << ")");
            // the failed prefix is a prefix of the clean trace (failure leaks only its position)
            std::vector<Obs> prefix = stripRounds(std::vector<Obs>(a.tr.trace.begin() + static_cast<long>(t0), a.tr.trace.begin() + static_cast<long>(t1)));
            bool is_prefix = prefix.size() <= clean.size() && std::equal(prefix.begin(), prefix.end(), clean.begin());
            CHECK(is_prefix, "failed attempt trace must be a prefix of the clean trace");
            if (storeMatches(a, "after recovery") && after == clean) ++recovered;
            CHECK(a.ref == b.ref, "recovered oracle differs from clean oracle");
            for (auto& t : na.txns) {
                TxnStatus st = a.qp->statusOf(t.client_id, t.txn_id);
                CHECK(st == TxnStatus::COMMITTED || st == TxnStatus::ABORTED, "replayed txn final state");
            }
            // keep going after recovery
            for (uint64_t e = fe + 1; e < fe + 4; ++e) { runOne(a, makeEpoch(a, e, 12)); runOne(b, makeEpoch(b, e, 12)); }
            storeMatches(a, "post-recovery epochs");
        }
    }
    std::cout << "failure injection in eviction epoch " << fe << ": " << trials << " failures (send lost / reply lost), "
              << recovered << " recovered with replay trace == clean trace\n";
}

static void qpCrash() {
    World a, b; setup(a, "ca"); setup(b, "cb");
    for (uint64_t e = 1; e < 7; ++e) { runOne(a, makeEpoch(a, e, 12)); runOne(b, makeEpoch(b, e, 12)); }
    EpochNode na = makeEpoch(a, 7, 12), nb = makeEpoch(b, 7, 12);
    auto clean = runOne(b, nb);
    a.tr.fail_at = a.tr.sends + a.shards.size() + 2; a.tr.drop_reply = true;   // inside the access round
    bool failed = false;
    try { a.qp->runEpoch(na); } catch (...) { failed = true; }
    CHECK(failed, "crash test: injection must hit this epoch");
    a.tr.fail_at = 0;
    a.makeQp();                                          // QP process "crashes": all memory lost
    size_t t1 = a.tr.trace.size();
    QueryProxy::EpochOutcome rep;
    bool replayed = a.qp->recover(&rep);
    applyOracle(a, rep.dedup);
    CHECK(replayed, "fresh QP must find and replay the intent");
    CHECK(stripRounds(std::vector<Obs>(a.tr.trace.begin() + static_cast<long>(t1), a.tr.trace.end())) == clean,
          "replay after QP crash: trace differs");
    storeMatches(a, "after QP crash");
    for (uint64_t e = 8; e < 20; ++e) { runOne(a, makeEpoch(a, e, 12)); runOne(b, makeEpoch(b, e, 12)); }
    CHECK(a.ref == b.ref, "post-crash histories diverge");
    storeMatches(a, "after QP crash + 12 epochs");
    std::cout << "query-proxy crash + recover: done\n";
}

static void adjacency() {
    World a, b; setup(a, "ja"); setup(b, "jb");
    for (uint64_t e = 1; e < 9; ++e) { runOne(a, makeEpoch(a, e, 12)); runOne(b, makeEpoch(b, e, 12)); }
    std::map<uint32_t, uint32_t> where;
    for (auto& s : a.shards) for (auto& r : s.second.oram->m) if (r.first != kReservedDummyKey) where[r.first] = s.first;
    uint32_t x = 0, y = 0;
    for (auto& p : where) {
        for (auto& q : where)
            if (p.first != q.first && a.qp->vros().vroIdOfShard(p.second) == a.qp->vros().vroIdOfShard(q.second)) { x = p.first; y = q.first; break; }
        if (x) break;
    }
    auto mk = [&](uint32_t k) { EpochNode n; Txn t; t.client_id = 1; t.txn_id = 9; Query q; q.received = true; q.last_one = true; q.op = QueryOp::READ; q.obj_key = k; t.queries.push_back(q); n.txns.push_back(t); return n; };
    auto ta = runOne(a, mk(x));
    auto tb = runOne(b, mk(y));                           // epoch 9; epoch 10 evicts
    auto ta2 = runOne(a, mk(x));
    auto tb2 = runOne(b, mk(x));
    // Per-shard multisets differ by design (privacy is distributional, not
    // pointwise); what must match is the message-length structure per round.
    auto shape = [](const std::vector<Obs>& v) { std::map<int, std::vector<size_t>> m; for (auto& o : v) m[std::get<2>(o)].push_back(std::get<3>(o)); for (auto& kv : m) std::sort(kv.second.begin(), kv.second.end()); return m; };
    CHECK(shape(ta) == shape(tb), "adjacent epochs: message-length multiset differs");
    CHECK(shape(ta2) == shape(tb2), "eviction epoch after adjacent epochs: message-length multiset differs");
    std::cout << "adjacency (read " << x << " vs " << y << "): per-opcode message-length multisets "
              << ((shape(ta) == shape(tb) && shape(ta2) == shape(tb2)) ? "identical" : "DIFFER") << "\n";
}

int main() {
    spUndoTests();
    normalRun();
    failureRecovery(10, 1);     // 4 shards: every message position
    failureRecovery(60, 3);     // more shards, after merges
    qpCrash();
    adjacency();
    std::cout << (failures ? "FAILURES: " : "ALL E2E CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
