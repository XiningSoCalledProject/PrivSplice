// path_oram_test.cpp - BatchPathORAM unit tests.
//   1. random batches (1..64 ops, repeated keys inside a batch) vs. a map oracle
//   2. prepare/abort leaves the ORAM unchanged
//   3. bulk load (M7): the upload size does not depend on the record count
//   4. stash: peak stash at full load stays small (reported, bounded check)
//   5. I/O accounting: one read + one write round trip per batch, and the
//      bucket count of a batch equals the size of the union of its paths
//   6. treetop caching (k = 1, 4, L): oracle, abort, bulk load, storage sees
//      only levels >= k, and storage slot I/O shrinks by the cached levels
#include "BatchPathORAM.h"

#include <cstdio>
#include <iostream>
#include <map>
#include <random>
#include <set>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; if (failures < 20) std::cerr << "FAIL: " << msg << "\n"; } } while (0)

int main() {
    using K = BatchPathORAM::Kind;
    std::mt19937_64 rng(12345);
    // ---- 1. oracle ------------------------------------------------------
    {
        const uint32_t N = 500;
        BatchPathORAM o(N, 4, 40);
        std::map<uint32_t, std::string> ref;
        uint64_t checked = 0;
        for (int batch = 0; batch < 3000; ++batch) {
            const int k = 1 + static_cast<int>(rng() % 64);
            std::vector<BatchPathORAM::Op> ops(k);
            std::map<uint32_t, std::string> sim = ref;          // sequential semantics inside the batch
            std::vector<BatchPathORAM::Result> expect(k);
            for (int i = 0; i < k; ++i) {
                auto& op = ops[i];
                const int t = static_cast<int>(rng() % 10);
                op.key = 1 + static_cast<uint32_t>(rng() % 700);
                if (t < 3) op.kind = K::EXTRACT;
                else if (t < 6) op.kind = K::INSERT;
                else if (t < 8) op.kind = K::UPDATE;
                else op.kind = K::DUMMY;
                if ((op.kind == K::INSERT || op.kind == K::UPDATE) && !sim.count(op.key) && sim.size() >= N) op.kind = K::DUMMY;
                if (op.kind == K::INSERT || op.kind == K::UPDATE) op.val = "v" + std::to_string(batch) + "." + std::to_string(i);
                auto it = sim.find(op.key);
                if (op.kind == K::EXTRACT) {
                    if (it != sim.end()) { expect[i].found = true; expect[i].val = it->second; sim.erase(it); }
                } else if (op.kind == K::INSERT || op.kind == K::UPDATE) {
                    if (it != sim.end()) { expect[i].found = true; expect[i].val = it->second; }
                    sim[op.key] = op.val;
                }
            }
            auto res = o.execute(ops);
            for (int i = 0; i < k; ++i) {
                if (ops[i].kind == K::DUMMY) continue;
                ++checked;
                CHECK(res[i].found == expect[i].found && res[i].val == expect[i].val,
                      "batch " << batch << " op " << i << " key " << ops[i].key);
            }
            ref.swap(sim);
        }
        for (auto& kv : ref) { std::string v; CHECK(o.peek(kv.first, v) && v == kv.second, "final key " << kv.first); }
        CHECK(o.size() == ref.size(), "size " << o.size() << " vs " << ref.size());
        std::printf("oracle: %llu results checked over 3000 batches, %zu live keys, peak stash %llu\n",
                    (unsigned long long)checked, ref.size(), (unsigned long long)o.stats().peak_stash);
    }
    // ---- 2. prepare / abort ----------------------------------------------
    {
        BatchPathORAM o(64, 4, 16);
        o.execute({{K::INSERT, 7, "seven"}});
        auto r = o.prepare({{K::EXTRACT, 7, ""}, {K::INSERT, 8, "eight"}});
        CHECK(r[0].found && r[0].val == "seven", "prepare result");
        o.abort();
        std::string v;
        CHECK(o.peek(7, v) && v == "seven" && !o.contains(8), "abort must leave the ORAM unchanged");
        CHECK(o.stats().write_round_trips == 1, "aborted batch must not write");
    }
    // ---- 3. bulk load size (M7) --------------------------------------------
    {
        BatchPathORAM a(400, 4, 32), b(400, 4, 32);
        std::vector<std::pair<uint32_t, std::string>> recs;
        for (uint32_t i = 1; i <= 300; ++i) recs.push_back({i, "r" + std::to_string(i)});
        a.bulkLoad({});
        b.bulkLoad(recs);
        CHECK(a.stats().init_slot_writes == b.stats().init_slot_writes, "(M7) bulk upload size depends on the record count");
        std::string v;
        CHECK(b.peek(123, v) && v == "r123", "bulk-loaded record");
        std::printf("bulk load: %llu slots written for 0 and for 300 records\n", (unsigned long long)a.stats().init_slot_writes);
    }
    // ---- 4. stash at full load ---------------------------------------------
    {
        const uint32_t N = 1024;
        BatchPathORAM o(N, 4, 16);
        std::vector<std::pair<uint32_t, std::string>> recs;
        for (uint32_t i = 1; i <= N; ++i) recs.push_back({i, "x"});
        o.bulkLoad(recs);
        o.resetStats();
        uint64_t peak = 0;
        for (int batch = 0; batch < 4000; ++batch) {
            std::vector<BatchPathORAM::Op> ops;
            const int k = 1 + static_cast<int>(rng() % 32);
            std::set<uint32_t> used;
            for (int i = 0; i < k; ++i) {
                uint32_t key = 1 + static_cast<uint32_t>(rng() % N);
                if (!used.insert(key).second) { ops.push_back({K::DUMMY, 0, ""}); continue; }
                ops.push_back({K::UPDATE, key, "y"});
            }
            o.execute(ops);
            peak = std::max<uint64_t>(peak, o.stashSize());
        }
        std::printf("stash at 100%% load (N=%u, Z=4, %u leaves): peak %llu blocks over 4000 batches\n",
                    N, o.leaves(), (unsigned long long)peak);
        CHECK(peak < 64, "peak stash " << peak);
    }
    // ---- 5. I/O accounting -------------------------------------------------
    {
        BatchPathORAM o(256, 4, 16);
        std::vector<uint32_t> last;
        o.trace_hook = [&](const std::vector<uint32_t>& ids) { last = ids; };
        for (int t = 0; t < 200; ++t) {
            const auto before = o.stats();
            const int k = 1 + static_cast<int>(rng() % 40);
            std::vector<BatchPathORAM::Op> ops(k);       // all DUMMY
            o.execute(ops);
            const auto& s = o.stats();
            CHECK(s.read_round_trips - before.read_round_trips == 1 && s.write_round_trips - before.write_round_trips == 1,
                  "one read and one write round trip per batch");
            CHECK(s.bucket_reads - before.bucket_reads == last.size() && s.bucket_writes - before.bucket_writes == last.size(),
                  "bucket I/O equals the union size");
            // the read set is closed towards the root (a union of root-to-leaf paths)
            std::set<uint32_t> S(last.begin(), last.end());
            for (uint32_t b : last) if (b) CHECK(S.count((b - 1) / 2), "union not closed under parent");
            CHECK(S.size() <= static_cast<size_t>(k) * (o.height() + 1), "union larger than k paths");
        }
    }
    // ---- 6. treetop caching -----------------------------------------------
    for (uint32_t k : {1u, 4u, 9u}) {
        const uint32_t N = 500;                                  // L = 9
        BatchPathORAM o(N, 4, 40, 0, 0, 1, nullptr, k), plain(N, 4, 40);
        std::vector<std::pair<uint32_t, std::string>> recs;
        for (uint32_t i = 1; i <= 200; ++i) recs.push_back({i, "b" + std::to_string(i)});
        o.bulkLoad(recs); plain.bulkLoad(recs);
        CHECK(o.stats().init_slot_writes == plain.stats().init_slot_writes, "(M7) treetop upload size");
        const uint32_t top = (1u << k) - 1;
        bool only_low = true;
        o.trace_hook = [&](const std::vector<uint32_t>& ids) { for (uint32_t b : ids) if (b < top) only_low = false; };
        std::map<uint32_t, std::string> ref(recs.begin(), recs.end());
        uint64_t checked = 0;
        for (int batch = 0; batch < 1500; ++batch) {
            const int kk = 1 + static_cast<int>(rng() % 48);
            std::vector<BatchPathORAM::Op> ops(kk);
            std::map<uint32_t, std::string> sim = ref;
            std::vector<BatchPathORAM::Result> expect(kk);
            for (int i = 0; i < kk; ++i) {
                auto& op = ops[i];
                const int t = static_cast<int>(rng() % 10);
                op.key = 1 + static_cast<uint32_t>(rng() % 700);
                op.kind = t < 3 ? K::EXTRACT : t < 6 ? K::INSERT : t < 8 ? K::UPDATE : K::DUMMY;
                if ((op.kind == K::INSERT || op.kind == K::UPDATE) && !sim.count(op.key) && sim.size() >= N) op.kind = K::DUMMY;
                if (op.kind == K::INSERT || op.kind == K::UPDATE) op.val = "t" + std::to_string(batch) + "." + std::to_string(i);
                auto it = sim.find(op.key);
                if (op.kind == K::EXTRACT) { if (it != sim.end()) { expect[i].found = true; expect[i].val = it->second; sim.erase(it); } }
                else if (op.kind != K::DUMMY) { if (it != sim.end()) { expect[i].found = true; expect[i].val = it->second; } sim[op.key] = op.val; }
            }
            if (batch % 7 == 3) {                                // staged then aborted: nothing changes
                o.prepare(ops); o.abort();
                for (auto& kv : ref) { std::string v; if (!(o.peek(kv.first, v) && v == kv.second)) { CHECK(false, "abort k=" << k); break; } }
            }
            auto res = o.execute(ops);
            for (int i = 0; i < kk; ++i) {
                if (ops[i].kind == K::DUMMY) continue;
                ++checked;
                CHECK(res[i].found == expect[i].found && res[i].val == expect[i].val, "treetop k=" << k << " batch " << batch << " op " << i);
            }
            ref.swap(sim);
        }
        for (auto& kv : ref) { std::string v; CHECK(o.peek(kv.first, v) && v == kv.second, "treetop final key " << kv.first); }
        CHECK(only_low, "storage saw a cached bucket (k=" << k << ")");
        // same batch shape on both: storage slots per path = Z*(L+1-k) vs Z*(L+1)
        BatchPathORAM a(N, 4, 16, 0, 0, 1, nullptr, k), b(N, 4, 16);
        std::vector<BatchPathORAM::Op> one(1);                   // one DUMMY = one path
        for (int t = 0; t < 50; ++t) { a.execute(one); b.execute(one); }
        CHECK(a.stats().slot_reads * (b.height() + 1) == b.stats().slot_reads * (b.height() + 1 - k),
              "storage slots per path with k=" << k);
        std::printf("treetop k=%u: %llu results checked (aborts interleaved), storage slots/path %llu vs %llu, peak stash %llu\n",
                    k, (unsigned long long)checked, (unsigned long long)(a.stats().slot_reads / 50),
                    (unsigned long long)(b.stats().slot_reads / 50), (unsigned long long)o.stats().peak_stash);
    }
    std::cout << (failures ? "FAILURES: " : "ALL PATH ORAM TESTS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
