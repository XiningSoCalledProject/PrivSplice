// oram_unit_cost.cpp - ORAM-level unit cost per operation type, for ONE
// RingORAM implementation (compile once per implementation):
//   DePart : -Itools/ringoram_harness/depart_orig -DNO_DELETE
//   DeFlex : -Itools/ringoram_harness/deflex
// plus -Itools/ringoram_harness/harness -Itools/trace_equivalence -lcryptopp.
// Prints slot reads / writes / read round trips per access(), averaged over
// many calls at steady state (evictions and reshuffles amortised in).
#include "RingORAM.h"
#include <cstdio>
#include <random>
#include <vector>

int main() {
    const uint32_t n = 16384, rb = 64;   // capacity well above the inserts below
    NetIOConnector conn; conn.bucket_size = 8;
    RingORAM oram(n, 8, "u", rb + 16 + 8, &conn, 4);
    std::vector<uint32_t> live;
    for (uint32_t k = 1; k <= 1000; ++k) { oram.access(k, OpType::INSERT, std::string(rb, 'x')); live.push_back(k); }
    std::mt19937_64 rng(3);
    uint32_t next = 100000;
    struct Op { const char* name; int kind; };
    const Op ops[] = {{"READ", 0}, {"UPDATE", 1}, {"INSERT (new)", 2},
#ifndef NO_DELETE
                      {"DELETE", 3},
#endif
                      {"READ absent", 4}};
    std::printf("%-14s %10s %10s %10s\n", "op", "reads/op", "writes/op", "RTT/op");
    for (const auto& op : ops) {
        const int T = 4000;
        const uint64_t r0 = conn.slot_reads, w0 = conn.slot_writes, t0 = conn.read_round_trips;
        for (int t = 0; t < T; ++t) {
            switch (op.kind) {
            case 0: oram.access(live[rng() % live.size()], OpType::READ, ""); break;
            case 1: oram.access(live[rng() % live.size()], OpType::UPDATE, std::string(rb, 'u')); break;
            case 2: oram.access(next, OpType::INSERT, std::string(rb, 'i')); live.push_back(next++); break;
#ifndef NO_DELETE
            case 3: { size_t i = rng() % live.size(); oram.access(live[i], OpType::DELETE, ""); live[i] = live.back(); live.pop_back(); break; }
#endif
            case 4: oram.access(5000000 + static_cast<uint32_t>(rng() % 1000), OpType::READ, ""); break;
            }
        }
        std::printf("%-14s %10.2f %10.2f %10.2f\n", op.name, double(conn.slot_reads - r0) / T,
                    double(conn.slot_writes - w0) / T, double(conn.read_round_trips - t0) / T);
    }
    return 0;
}
