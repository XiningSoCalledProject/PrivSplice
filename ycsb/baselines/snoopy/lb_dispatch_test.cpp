// lb_dispatch_test.cpp - every distinct request key must reach its subORAM (upstream drops the first
// request of every subORAM but the first, i.e. S-1 requests per epoch).
// Build inside /snoopy after applying snoopy_ycsb.patch (no USE_AVX2 needed):
//   g++ -std=c++14 -Iinclude -Icommon -Icommon/log -I. <this file> load_balancer/enc/balancer.cpp \
//       common/block.cpp common/crypto.cpp common/par_obl_primitives.cpp common/bucket_sort.cpp -lcrypto -pthread
// native test: does LoadBalancer::create_outgoing_batch send every real request key to its subORAM?
#include <map>
#include <set>
#include <vector>
#include <mutex>
#include <condition_variable>
#define private public
#include "load_balancer/enc/balancer.h"
#undef private
#include <cstdio>
#include <random>
int run(int S, int n, int R, bool dups, int seed) {
    LoadBalancer lb(S, 1 << 16, 1);
    Batch b(R);
    std::mt19937 rng(seed);
    std::set<uint32_t> want;
    uint8_t blk[BLOCK_LEN] = {0};
    for (int i = 0; i < n; ++i) {
        uint32_t k = 1 + rng() % (dups ? n / 4 : (1 << 16) - 2);
        b.add_incoming_request(KeyBlockPairBucketItem(i, k, blk, uint32_t(i % 7)));
        want.insert(k);
    }
    lb.create_outgoing_batch(b);
    std::set<uint32_t> sent;
    for (auto& o : b.outgoing_reqs) sent.insert(o.item.req.key);
    int missing = 0;
    for (uint32_t k : want) if (!sent.count(k)) ++missing;
    printf("S=%d n=%d R=%d dups=%d: %d of %zu distinct request keys never sent to a subORAM\n", S, n, R, dups, missing, want.size());
    return missing;
}
int main() {
    int m = 0;
    for (int S : {4, 16}) for (bool d : {false, true}) m += run(S, 1400, 1400 / S * 2 + 20, d, 3 + S);
    return m ? 1 : 0;
}
