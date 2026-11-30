// lb_e2e_test.cpp - load-balancer path end to end (create_outgoing_batch -> simulated subORAMs ->
// match_responses_to_clients).  Upstream da4c98e: ~1% wrong responses and shifted subORAM slices;
// with snoopy_ycsb.patch: 0 / 0.
// Build inside /snoopy after applying snoopy_ycsb.patch (no USE_AVX2 needed):
//   g++ -std=c++14 -Iinclude -Icommon -Icommon/log -I. <this file> load_balancer/enc/balancer.cpp \
//       common/block.cpp common/crypto.cpp common/par_obl_primitives.cpp common/bucket_sort.cpp -lcrypto -pthread
// native end-to-end test of the load-balancer path (create_outgoing_batch -> simulated subORAMs ->
// match_responses_to_clients): every client request must get a response for its own key carrying
// that key's value; every subORAM must get exactly reqs_per_suboram requests in its slice.
#include <map>
#include <set>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <thread>
#define private public
#include "load_balancer/enc/balancer.h"
#undef private
#include <cstdio>
#include <random>
static void val(uint8_t* b, uint32_t k, uint32_t ver) { memset(b, 0, BLOCK_LEN); memcpy(b, &k, 4); memcpy(b + 4, &ver, 4); b[8] = 1; }
int run(int S, int T, int n, bool zipfish, int epochs, int seed) {
    LoadBalancer lb(S, 1 << 16, T);
    std::vector<std::thread> w;
    for (int t = 1; t < T; ++t) w.emplace_back([&lb, t] { lb.worker_loop(t); });
    std::map<uint32_t, std::vector<uint8_t>> store;          // the subORAMs' contents
    std::mt19937 rng(seed);
    int bad = 0, total = 0, layout_bad = 0;
    for (int e = 0; e < epochs; ++e) {
        int R = n / S * 2 + 20;
        Batch b(R);
        std::vector<uint32_t> keys(n);
        uint8_t blk[BLOCK_LEN];
        for (int i = 0; i < n; ++i) {
            keys[i] = 1 + (zipfish ? (rng() % 50 == 0 ? rng() % 40000 : rng() % 64) : rng() % 65000);
            if (rng() % 2) val(blk, keys[i], e * 100000 + i); else memset(blk, 0, BLOCK_LEN);   // write / read
            b.add_incoming_request(KeyBlockPairBucketItem(i, keys[i], blk, uint32_t(i % 32)));
        }
        lb.create_outgoing_batch(b);
        if ((int)b.outgoing_reqs.size() != R * S) ++layout_bad;
        for (int s = 0; s < S; ++s) for (int j = 0; j < R; ++j) if ((int)b.outgoing_reqs[s * R + j].item.SID != s) ++layout_bad;
        int idx = 0;
        for (auto& o : b.outgoing_reqs) {                     // subORAM: apply writes, answer with the key's value
            uint32_t k = o.item.req.key;
            bool isWrite = false; for (int j = 0; j < BLOCK_LEN; ++j) isWrite |= o.item.req.block[j] != 0;
            auto& v = store[k];
            if (v.empty()) { v.resize(BLOCK_LEN); val(v.data(), k, 0); }
            if (isWrite) memcpy(v.data(), o.item.req.block, BLOCK_LEN);
            b.add_suboram_response(KeyBlockPairBucketItem(idx++, k, v.data()));
        }
        lb.match_responses_to_clients(b);
        for (int i = 0; i < n; ++i, ++total) {
            uint32_t vk; memcpy(&vk, b.client_responses[i].item.block, 4);
            if (b.client_responses[i].item.key != keys[i] || vk != keys[i]) ++bad;
        }
    }
    lb.stop_workers(); for (auto& t : w) t.join();
    printf("S=%2d T=%d n=%d %s: %d of %d responses wrong, %d layout errors\n", S, T, n, zipfish ? "skewed " : "uniform", bad, total, layout_bad);
    return bad + layout_bad;
}
int main() { int x = 0; for (int S : {4, 16}) for (int T : {1, 4}) for (bool z : {false, true}) x += run(S, T, 1400, z, 20, S * 10 + T + z); return x ? 1 : 0; }
