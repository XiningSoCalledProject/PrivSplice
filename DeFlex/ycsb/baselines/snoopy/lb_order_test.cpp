// lb_order_test.cpp - native test of the load-balancer response-order fix in snoopy_ycsb.patch.
// Upstream Snoopy (da4c98e) returns client responses in KEY order while the host routes
// response i to the client of request i, so almost every client receives responses to other
// clients' keys.  Build inside /snoopy after applying the patch:
//   g++ -std=c++14 -Iinclude -Icommon -Icommon/log -I. lb_order_test.cpp load_balancer/enc/balancer.cpp \
//       common/block.cpp common/crypto.cpp common/par_obl_primitives.cpp common/bucket_sort.cpp -lcrypto -pthread
// Expected: "0 of n responses not for request i" for every line (upstream: almost all n).
// native test of Snoopy's LoadBalancer::match_responses_to_clients (response order)
#include <map>
#include <set>
#include <vector>
#include <mutex>
#include <condition_variable>
#define private public   // test only: set state.curr_batch
#include "load_balancer/enc/balancer.h"
#undef private
#include <cstdio>
#include <random>
#include <thread>
int run(int T, int n, int seed) {
    LoadBalancer lb(1, 1 << 20, T);
    std::vector<std::thread> w;
    for (int t = 1; t < T; ++t) w.emplace_back([&lb, t] { lb.worker_loop(t); });
    Batch b(n);
    std::mt19937 rng(seed);
    std::vector<uint32_t> keys(n); std::set<uint32_t> distinct;
    uint8_t blk[BLOCK_LEN];
    for (int i = 0; i < n; ++i) {
        keys[i] = 1 + rng() % (n / 2);                      // with duplicates
        memset(blk, 0, BLOCK_LEN);
        b.add_incoming_request(KeyBlockPairBucketItem(i, keys[i], blk, uint32_t(i % 7)));
        distinct.insert(keys[i]);
    }
    int idx = n;
    for (uint32_t k : distinct) {                           // one subORAM response per key: value = key
        memset(blk, 0, BLOCK_LEN); memcpy(blk, &k, 4);
        b.add_suboram_response(KeyBlockPairBucketItem(idx++, k, blk));
    }
    lb.state.curr_batch = &b;            // as create_outgoing_batch() does in the real flow
    lb.match_responses_to_clients(b);
    lb.stop_workers(); for (auto& t : w) t.join();
    int bad = 0;
    for (int i = 0; i < n; ++i) {
        uint32_t v; memcpy(&v, b.client_responses[i].item.block, 4);
        if (b.client_responses[i].item.key != keys[i] || v != keys[i]) ++bad;
    }
    printf("T=%d n=%d: %d of %d responses not for request i\n", T, n, bad, n);
    return bad;
}
int main() { int bad = 0; for (int T : {1, 4}) for (int n : {64, 1000, 4096}) bad += run(T, n, 7 + n); return bad ? 1 : 0; }
