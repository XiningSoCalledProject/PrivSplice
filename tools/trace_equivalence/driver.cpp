// driver.cpp - runs the exact op pairs the DeFlex server proxy issues and
// writes one window per op (ops.csv) while the adapter records bucket I/O.
//
//   pattern       accesses                     emitted by
//   DUMMY         READ(d),  UPDATE(d, 0^n)     every dummy op (access + eviction)
//   EXTRACT       READ(k),  DELETE(k)          real access slot
//   WRITE_NEW     READ(d),  INSERT(k, v)       real eviction write
//   WRITE_REDEL   READ(k),  UPDATE(k, v)       re-delivered write (failure model)
//   FILL          READ(d),  INSERT(k, v)       load-keeping insert after EXTRACT;
//                                              logged but not compared
// build: g++ -O2 -std=c++17 -I<adapter dir> -I. driver.cpp [ringoram objs] -o driver
// run:   ./driver ops.csv storage.csv [trials=20000] [record_bytes=64] [preload=1000]
#include "oram_adapter.h"
#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <vector>

static const uint32_t kDummy = 0xFFFFFFFFu;

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s ops.csv storage.csv [trials] [record_bytes] [preload]\n", argv[0]); return 2; }
    const int trials = argc > 3 ? std::atoi(argv[3]) : 20000;
    const uint32_t nbytes = argc > 4 ? std::atoi(argv[4]) : 64;
    const uint32_t preload = argc > 5 ? std::atoi(argv[5]) : 1000;
    auto oram = makeOram(nbytes);
    std::mt19937_64 rng(1);
    const std::string zero(nbytes, '\0');
    oram->access(kDummy, OpType::INSERT, zero);
    std::vector<uint32_t> live;
    for (uint32_t k = 1; k <= preload; ++k) { oram->access(k, OpType::INSERT, std::string(nbytes, 'x')); live.push_back(k); }
    uint32_t next = 1000000;
    openStorageTrace(argv[2]);                        // trace starts after warm-up

    std::FILE* f = std::fopen(argv[1], "w");
    std::fprintf(f, "start_ns,end_ns,pattern,key\n");
    auto window = [&](const char* pat, long long key, auto&& body) {
        int64_t s = TraceLog::now();
        body();
        int64_t e = TraceLog::now();
        std::fprintf(f, "%lld,%lld,%s,%lld\n", (long long)s, (long long)e, pat, key);
    };
    for (int t = 0; t < trials; ++t) {
#ifdef DRIVER_NO_DELETE
        // ORAM without DELETE (e.g. DePart's RingORAM): no EXTRACT pattern,
        // and WRITE_NEW does not remove a record afterwards (load grows).
        int pick = static_cast<int>(rng() % 3); if (pick == 1) pick = 2; else if (pick == 2) pick = 3;
#else
        int pick = static_cast<int>(rng() % 4);
#endif
        switch (pick) {
        case 0: window("DUMMY", (long long)kDummy, [&] { oram->access(kDummy, OpType::READ, ""); oram->access(kDummy, OpType::UPDATE, zero); }); break;
#ifndef DRIVER_NO_DELETE
        case 1: {
            size_t i = rng() % live.size(); uint32_t k = live[i];
            window("EXTRACT", k, [&] { oram->access(k, OpType::READ, ""); oram->access(k, OpType::DELETE, ""); });
            live[i] = live.back(); live.pop_back();
            uint32_t n = next++;
            window("FILL", n, [&] { oram->access(kDummy, OpType::READ, ""); oram->access(n, OpType::INSERT, std::string(nbytes, 'x')); });
            live.push_back(n);
            break;
        }
#endif
        case 2: {   // keep the load constant: insert one, remove one afterwards (outside any window)
            uint32_t n = next++;
            window("WRITE_NEW", n, [&] { oram->access(kDummy, OpType::READ, ""); oram->access(n, OpType::INSERT, std::string(nbytes, 'y')); });
            live.push_back(n);
#ifndef DRIVER_NO_DELETE
            size_t i = rng() % live.size(); uint32_t k = live[i];
            window("FILL", k, [&] { oram->access(k, OpType::READ, ""); oram->access(k, OpType::DELETE, ""); });
            live[i] = live.back(); live.pop_back();
#endif
            break;
        }
        default: {
            uint32_t k = live[rng() % live.size()];
            window("WRITE_REDEL", k, [&] { oram->access(k, OpType::READ, ""); oram->access(k, OpType::UPDATE, std::string(nbytes, 'z')); });
        }
        }
    }
    std::fclose(f);
    return 0;
}
