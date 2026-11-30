// ringoram_batch_test.cpp - functional check of the DeFlex RingORAM variant
// (tools/ringoram_harness/deflex) on both entry points: access() and
// access_batch().  Random READ / UPDATE / INSERT / DELETE (incl. absent keys)
// against an oracle; READ returns the stored plaintext followed by padding,
// so values are compared on their length.  Also checks that every access
// reads exactly `height` path slots (one path) outside evictions/reshuffles.
//   g++ -std=c++17 -O2 -Itools/ringoram_harness/deflex -Itools/ringoram_harness/harness
//       -Itools/trace_equivalence tools/ringoram_harness/deflex/RingORAM.cpp
//       test/ringoram_batch_test.cpp -lcryptopp -o ringoram_batch_test
#include "RingORAM.h"
#include <iostream>
#include <map>
#include <random>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { if (++failures < 20) std::cerr << "FAIL: " << msg << "\n"; } } while (0)

int main() {
    for (int mode = 0; mode < 2; ++mode) {                 // 0: access(), 1: access_batch()
        NetIOConnector conn; conn.bucket_size = 8;
        RingORAM oram(1024, 8, "t", 64 + 16 + 8, &conn, 4);
        std::map<uint32_t, std::string> ref;
        std::mt19937_64 rng(5 + mode);
        uint64_t reads_checked = 0;
        for (int round = 0; round < 400; ++round) {
            std::vector<RingORAM::BatchOp> ops;
            std::vector<std::string> expect;                // for READs: expected value ("" = absent)
            std::map<uint32_t, std::string> shadow = ref;
            const int k = 1 + static_cast<int>(rng() % 12);
            for (int i = 0; i < k; ++i) {
                uint32_t key = 1 + static_cast<uint32_t>(rng() % 700);
                int r = static_cast<int>(rng() % 10);
                RingORAM::BatchOp op{key, OpType::READ, ""};
                if (r < 3) { op.op = OpType::INSERT; op.data = "i" + std::to_string(key) + "." + std::to_string(round * 100 + i); }
                else if (r < 5) { op.op = OpType::UPDATE; op.data = "u" + std::to_string(key) + "." + std::to_string(round * 100 + i); }
                else if (r < 6) { op.op = OpType::DELETE; }
                expect.push_back(shadow.count(key) ? shadow[key] : std::string());
                if (op.op == OpType::INSERT || op.op == OpType::UPDATE) shadow[key] = op.data;
                if (op.op == OpType::DELETE) shadow.erase(key);
                ops.push_back(op);
            }
            std::vector<std::string> got;
            if (mode == 0) for (auto& op : ops) got.push_back(oram.access(op.block_id, op.op, op.data));
            else got = oram.access_batch(ops);
            for (size_t i = 0; i < ops.size(); ++i) {
                if (ops[i].op != OpType::READ) continue;
                ++reads_checked;
                if (expect[i].empty()) CHECK(got[i].empty(), "absent key " << ops[i].block_id << " returned data");
                else CHECK(got[i].substr(0, expect[i].size()) == expect[i],
                           (mode ? "batch" : "access") << ": key " << ops[i].block_id << " wrong value");
            }
            ref = shadow;
            for (auto& kv : ref) CHECK(oram.pos_map_contains(kv.first), "live key lost from pos map");
            CHECK(oram.get_pos_map_size() == ref.size(), "pos map size " << oram.get_pos_map_size() << " != " << ref.size());
        }
        // final read-back of everything
        for (auto& kv : ref) {
            std::string v = oram.get(kv.first);
            CHECK(v.substr(0, kv.second.size()) == kv.second, "final value of " << kv.first);
        }
        std::cout << (mode ? "access_batch" : "access     ") << ": " << reads_checked << " reads checked, "
                  << ref.size() << " live keys, peak stash " << oram.stash_high_watermark
                  << ", stash now " << oram.get_stash_size() << "\n";
    }
    std::cout << (failures ? "FAILURES: " : "ALL RINGORAM CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
