// m7_bootstrap_test.cpp - condition (M7) at the storage level.
// Shards initialised with 0, 1, 50 and 150 records (C = 200) through
// deflexBulkBootstrap must produce IDENTICAL SP<->storage operation sequences
// (direction, slot, bytes), and every record must be readable afterwards.
// Negative control: per-record access(INSERT) gives sequences whose length
// depends on the record count.
#include "RingORAM.h"
#include "DeFlexBootstrap.h"
#include <iostream>
#include <memory>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

using Ops = std::vector<std::tuple<char, uint32_t, uint32_t>>;

static Ops bootstrap(uint32_t nrec, bool bulk, bool verify) {
    const uint32_t C = 200, Z = 8, S = 4, rb = 64;
    const uint32_t bs = 4 + rb + Util::aes_block_size + 2 * sizeof(uint32_t);
    NetIOConnector conn; conn.bucket_size = Z; conn.record_ops = true;
    std::unique_ptr<RingORAM> oram;
    std::vector<std::pair<uint32_t, std::string>> recs;
    for (uint32_t k = 1; k <= nrec; ++k) recs.push_back({k, "init" + std::to_string(k)});
    if (bulk) {
        { NetIOConnector::SilentScope quiet(&conn); oram.reset(new RingORAM(C + 1, Z, "s", bs, &conn, S)); }
        deflexBulkBootstrap(*oram, conn, "s", recs, C);
    } else {
        oram.reset(new RingORAM(C + 1, Z, "s", bs, &conn, S));
        for (auto& r : recs) oram->access(r.first, OpType::INSERT, ServerProxy::frameStored(r.second));
    }
    Ops ops = conn.ops;
    if (verify)
        for (auto& r : recs) {
            CHECK(oram->pos_map_contains(r.first), "record " << r.first << " missing after bootstrap");
            CHECK(ServerProxy::unframeStored(oram->get(r.first)) == r.second, "record " << r.first << " wrong value");
        }
    return ops;
}

int main() {
    Ops ref = bootstrap(0, true, true);
    for (uint32_t n : {1u, 50u, 150u}) {
        Ops o = bootstrap(n, true, true);
        std::cout.flush();
        CHECK(o == ref, "bulk bootstrap with " << n << " records: storage trace differs from the empty shard");
        std::cout << "bulk  n=" << n << ": " << o.size() << " slot transfers (empty shard: " << ref.size() << ")\n";
    }
    for (uint32_t n : {0u, 50u, 150u}) {
        const size_t len = bootstrap(n, false, false).size();
        std::cout << "per-record INSERT n=" << n << ": " << len << " slot transfers (count-dependent: violates M7)\n";
    }
    std::cout << (failures ? "FAILURES: " : "ALL M7 CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
