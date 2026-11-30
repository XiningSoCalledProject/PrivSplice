// ring_core_test.cpp - RingCore / BatchRingORAM against a reference map
// (10/25/26).  Random batches of READ / WRITE / EXTRACT / DUMMY with repeated
// keys inside a batch, flushes at random batch boundaries, full content
// checks with peek(), tiny (Z=4,S=6,A=3: reshuffles and evictions all the
// time) and Obladi-sized (Z=100,S=196,A=168) parameters.
#include "BatchRingORAM.h"
#include "RingCore.h"

#include <cstdio>
#include <iostream>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <chrono>
#include "../../include/DxThreadPool.h"
#include "RingRemoteTcp.h"
#include <cstdlib>
#include <memory>

// RING_TEST_STORAGE=host:port (obladi_storage_server): every RingCore of the
// test keeps its slots on that server (the multi-machine Obladi path).
static std::string g_storage;
static std::vector<std::unique_ptr<dxnet::RingRemoteTcp>> g_remotes;
static RingCore::Config& remote(RingCore::Config& c) {
    if (g_storage.empty()) return c;
    const size_t p = g_storage.rfind(':');
    g_remotes.emplace_back(new dxnet::RingRemoteTcp(g_storage.substr(0, p), std::atoi(g_storage.c_str() + p + 1)));
    c.remote = g_remotes.back().get();
    return c;
}

static int g_pass = 0, g_fail = 0;
static void check(bool ok, const std::string& what) {
    (ok ? g_pass : g_fail)++;
    std::cout << (ok ? "  PASS  " : "  FAIL  ") << what << "\n";
}

static void runCore(uint32_t Z, uint32_t S, uint32_t A, uint64_t cap, uint32_t keys, int batches, int bsize, uint64_t seed) {
    std::cout << "[core] Z=" << Z << " S=" << S << " A=" << A << " capacity=" << cap << " seed=" << seed << "\n";
    RingCore::Config c; c.Z = Z; c.S = S; c.A = A; c.capacity = cap; c.value_bytes = 48; c.seed = seed;
    RingCore rc(remote(c));
    std::mt19937_64 rng(seed);
    std::map<uint32_t, std::string> ref;
    std::vector<std::pair<uint32_t, std::string>> init;
    for (uint32_t k = 1; k <= keys / 2; ++k) { init.push_back({k * 7 + 3, "v0_" + std::to_string(k)}); ref[k * 7 + 3] = init.back().second; }
    rc.bulkLoad(init);
    uint64_t bad = 0, checked = 0;
    for (int b = 0; b < batches; ++b) {
        std::vector<RingCore::Req> rq(static_cast<size_t>(bsize));
        for (auto& r : rq) {
            const int t = int(rng() % 10);
            r.key = uint32_t(rng() % keys) * 7 + 3;
            if (t < 4) r.op = RingCore::Op::READ;
            else if (t < 7) { r.op = RingCore::Op::WRITE; r.val = "b" + std::to_string(b) + "_" + std::to_string(rng() % 100000); }
            else if (t < 8) r.op = RingCore::Op::EXTRACT;
            else r.op = RingCore::Op::DUMMY;
            if (r.op == RingCore::Op::WRITE && !ref.count(r.key) && ref.size() >= cap) r.op = RingCore::Op::READ;
        }
        const auto rs = rc.access(rq);
        for (size_t i = 0; i < rq.size(); ++i) {           // sequential semantics
            const auto& r = rq[i];
            if (r.op == RingCore::Op::DUMMY) continue;
            auto it = ref.find(r.key);
            const bool found = it != ref.end();
            ++checked;
            if (rs[i].found != found || (found && rs[i].val != it->second)) ++bad;
            if (r.op == RingCore::Op::WRITE) ref[r.key] = r.val;
            if (r.op == RingCore::Op::EXTRACT && found) ref.erase(it);
        }
        if (rng() % 3 == 0) rc.flush();
        if (b % 50 == 49 || b == batches - 1) {
            uint64_t mism = 0;
            for (uint32_t k = 0; k < keys; ++k) {
                const uint32_t key = k * 7 + 3;
                std::string v;
                const bool has = rc.peek(key, v);
                auto it = ref.find(key);
                if (has != (it != ref.end()) || (has && v != it->second)) ++mism;
            }
            bad += mism;
        }
    }
    rc.flush();
    for (const auto& [k, v] : ref) { std::string x; if (!rc.peek(k, x) || x != v) ++bad; }
    const auto& ct = rc.counters();
    check(bad == 0, "every result and every row == reference (" + std::to_string(checked) + " results)");
    check(rc.size() == ref.size(), "size " + std::to_string(rc.size()) + " == reference " + std::to_string(ref.size()));
    check(rc.pendingBuckets() == 0, "nothing left buffered after flush");
    check(ct.evictions > 0 && ct.reshuffles > 0, "evictions " + std::to_string(ct.evictions) + ", early reshuffles " + std::to_string(ct.reshuffles));
    check(ct.slot_writes == ct.encrypts && ct.slot_writes % (Z + S) == 0, "every written slot encrypted once; whole buckets written");
    std::cout << "        accesses " << ct.accesses << ", flushes " << ct.flushes << ", slot reads " << ct.slot_reads
              << " (+" << ct.local_slot_reads << " local), slot writes " << ct.slot_writes << ", peak stash " << ct.peak_stash << "\n";
}

// Buffering must not change results: the same random batches with a flush
// after every batch vs one flush every 5 batches give identical results.
static void flushInvariance() {
    std::cout << "[flush] results independent of the flush schedule\n";
    for (int mode = 0; mode < 1; ++mode) {
        RingCore::Config c; c.Z = 4; c.S = 6; c.A = 3; c.capacity = 600; c.value_bytes = 32; c.seed = 5;
        RingCore::Config ca = c, cb = c;
        RingCore a(remote(ca)), b(remote(cb));
        std::vector<std::pair<uint32_t, std::string>> init;
        for (uint32_t k = 1; k <= 300; ++k) init.push_back({k, "x" + std::to_string(k)});
        a.bulkLoad(init); b.bulkLoad(init);
        std::mt19937_64 rng(77);
        uint64_t diff = 0;
        for (int t = 0; t < 300; ++t) {
            std::vector<RingCore::Req> rq(20);
            for (auto& r : rq) {
                r.key = 1 + uint32_t(rng() % 400);
                const int x = int(rng() % 3);
                r.op = x == 0 ? RingCore::Op::READ : x == 1 ? RingCore::Op::WRITE : RingCore::Op::EXTRACT;
                r.val = "w" + std::to_string(t);
            }
            const auto ra = a.access(rq), rb = b.access(rq);
            for (size_t i = 0; i < rq.size(); ++i) diff += (ra[i].found != rb[i].found || ra[i].val != rb[i].val);
            a.flush();
            if (t % 5 == 4) b.flush();
        }
        check(diff == 0, "flush every batch == flush every 5 batches (6000 results)");
        check(b.counters().slot_writes < a.counters().slot_writes,
              "buffering writes fewer slots (" + std::to_string(b.counters().slot_writes) + " < " + std::to_string(a.counters().slot_writes) + ")");
    }
}

// Asynchronous write-back: the encryption of a job runs on another thread,
// deliberately delayed, while the foreground keeps accessing (reads of the
// job's buckets are served from the job).  Results == reference.
static void asyncFlush(uint64_t seed, uint32_t Z, uint32_t S, uint32_t A) {
    std::cout << "[async] write-back encrypted concurrently with accesses, Z=" << Z << " seed=" << seed << "\n";
    RingCore::Config c; c.Z = Z; c.S = S; c.A = A; c.capacity = 3000; c.value_bytes = 40; c.seed = seed;
    RingCore rc(remote(c));
    std::map<uint32_t, std::string> ref;
    std::vector<std::pair<uint32_t, std::string>> init;
    for (uint32_t k = 1; k <= 1500; ++k) { init.push_back({k, "i" + std::to_string(k)}); ref[k] = init.back().second; }
    rc.bulkLoad(init);
    std::mt19937_64 rng(seed);
    uint64_t bad = 0, checked = 0, jobs = 0;
    std::vector<std::thread> th;
    for (int b = 0; b < 300; ++b) {
        std::vector<RingCore::Req> rq(40);
        for (auto& r : rq) {
            r.key = 1 + uint32_t(rng() % 2500);
            const int t = int(rng() % 10);
            r.op = t < 4 ? RingCore::Op::READ : t < 8 ? RingCore::Op::WRITE : t < 9 ? RingCore::Op::EXTRACT : RingCore::Op::DUMMY;
            r.val = "a" + std::to_string(b) + "_" + std::to_string(rng() % 1000);
        }
        const auto rs = rc.access(rq);
        for (size_t i = 0; i < rq.size(); ++i) {
            const auto& r = rq[i];
            if (r.op == RingCore::Op::DUMMY) continue;
            auto it = ref.find(r.key);
            const bool found = it != ref.end();
            ++checked;
            if (rs[i].found != found || (found && rs[i].val != it->second)) ++bad;
            if (r.op == RingCore::Op::WRITE) ref[r.key] = r.val;
            if (r.op == RingCore::Op::EXTRACT && found) ref.erase(it);
        }
        if (b % 4 == 3) {
            if (auto j = rc.beginFlush()) {
                ++jobs;
                const int delay = int(rng() % 3);
                th.emplace_back([&rc, j, delay] {
                    std::this_thread::sleep_for(std::chrono::milliseconds(delay));
                    rc.encryptJob(*j, DxThreadPool::background());
                });
            }
        }
        if (b % 60 == 59) {
            for (const auto& [k, v] : ref) { std::string x; if (!rc.peek(k, x) || x != v) ++bad; }
        }
    }
    rc.waitFlush();
    for (auto& t : th) t.join();
    rc.flush();
    for (const auto& [k, v] : ref) { std::string x; if (!rc.peek(k, x) || x != v) ++bad; }
    check(bad == 0, "every result and row == reference with " + std::to_string(jobs) + " background write-backs (" + std::to_string(checked) + " results)");
    check(rc.pendingBuckets() == 0, "nothing left buffered");
}

static void shardInterface() {
    std::cout << "[shard] BatchRingORAM through the ShardORAM interface\n";
    RingCore::Config c; c.Z = 4; c.S = 6; c.A = 3; c.capacity = 200; c.value_bytes = 40; c.seed = 9;
    BatchRingORAM o(c);
    o.bulkLoad({{1, "a"}, {2, "b"}, {3, "c"}});
    ShardORAM& s = o;
    auto r = s.execute({{ShardORAM::Kind::EXTRACT, 2, ""}, {ShardORAM::Kind::UPDATE, 1, "A"}, {ShardORAM::Kind::INSERT, 9, "nine"},
                        {ShardORAM::Kind::DUMMY, 0, ""}});
    check(r[0].found && r[0].val == "b", "EXTRACT returns the removed value");
    check(r[1].found && r[1].val == "a", "UPDATE returns the old value");
    check(!r[2].found, "INSERT of a new key");
    std::string v;
    check(!s.contains(2) && s.contains(9) && s.size() == 3, "contents after the batch");
    s.flushEpoch();
    check(s.peek(1, v) && v == "A" && s.peek(9, v) && v == "nine" && !s.peek(2, v), "values after flush");
    check(s.stats().write_round_trips == 1 || s.stats().slot_writes == 0, "one write round per flush");
}

int main() {
    if (const char* e = std::getenv("RING_TEST_STORAGE"); e && *e) { g_storage = e; std::cout << "slots on remote storage " << g_storage << "\n"; }
    runCore(4, 6, 3, 400, 400, 400, 24, 1);
    runCore(4, 6, 3, 2000, 1500, 300, 64, 2);
    runCore(100, 196, 168, 20000, 12000, 120, 512, 3);
    flushInvariance();
    asyncFlush(11, 4, 6, 3);
    asyncFlush(12, 100, 196, 168);
    shardInterface();
    std::cout << "\n" << g_pass << " passed, " << g_fail << " failed\n";
    return g_fail == 0 ? 0 : 1;
}
