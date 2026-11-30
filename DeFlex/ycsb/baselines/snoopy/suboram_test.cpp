// suboram_test.cpp - native test of Snoopy's subORAM batch path (SuboramDispatcher::process_requests_parallel)
// with a host pump identical to SuboramHost::fill_block_ct.  Checks: every read returns the latest value written.
// Upstream da4c98e: ~12-30% of reads wrong (missing keys, other keys' values, lost writes); with snoopy_ycsb.patch: 0.
// Build inside /snoopy (after applying snoopy_ycsb.patch), -O0 (the host/enclave ring buffer is not volatile):
//   g++ -std=c++14 -O0 -Iinclude -Icommon -Icommon/log -I. <this file> suboram/enc/suboram.cpp \
//       common/block.cpp common/crypto.cpp common/par_obl_primitives.cpp common/bucket_sort.cpp -lcrypto -pthread
#include <map>
#include <set>
#include <vector>
#include <thread>
#include <random>
#include <cstdio>
#define private public
#include "suboram/enc/suboram.h"
#undef private
static void val(uint8_t* b, uint32_t k, uint32_t ver) { memset(b, 0, BLOCK_LEN); memcpy(b, &k, 4); memcpy(b + 4, &ver, 4); b[8] = 1; }
int main(int argc, char** argv) {
    int nblocks = argc > 1 ? atoi(argv[1]) : BLOCK_MULTIPLE * 4;
    int T = argc > 2 ? atoi(argv[2]) : 4;
    int batch = argc > 3 ? atoi(argv[3]) : 1024;
    int epochs = argc > 4 ? atoi(argv[4]) : 30;
    SuboramDispatcher d;
    shared_sort_state<block> s;
    s.host_q.resize(BLOCK_BUF_BUCKETS * 8);
    s.sgx_q.resize(BLOCK_BUF_BUCKETS * 8);
    d.set_params(nblocks, BLOCKS_PER_BUCKET, 1, 1, 0, T);
    int nb = d.num_local_blocks / BLOCKS_PER_BUCKET;
    std::vector<BucketCT<block>> block_ct(nb);
    for (auto& b : block_ct) b.init(BLOCKS_PER_BUCKET);
    BucketCT<block> hbuf[BLOCK_BUF_BUCKETS];
    auto pump = [&] {
        for (int i = 0; i < (int)block_ct.size(); i += BLOCK_BUF_BUCKETS) {
            s.host_q.write(&block_ct[i], BLOCK_BUF_BUCKETS);
            while (s.sgx_q.read_full(hbuf, BLOCK_BUF_BUCKETS) <= 0) {}
            memcpy(&block_ct[i], hbuf, BLOCK_BUF_BUCKETS * sizeof(BucketCT<block>));   // same shallow copy as the host
        }
    };
    { std::thread h(pump); d.init(&s); h.join(); }
    printf("local blocks %d, buckets %d\n", d.num_local_blocks, nb);
    std::map<uint32_t, uint32_t> latest;   // key -> version (0 = never written)
    std::mt19937 rng(7);
    long bad = 0, reads = 0, bad_zero = 0;
    for (int e = 0; e < epochs; ++e) {
        std::set<uint32_t> used;
        std::vector<uint32_t> keys;
        while ((int)keys.size() < batch) { uint32_t k = rng() % nblocks; if (used.insert(k).second) keys.push_back(k); }
        std::vector<uint8_t*> in(batch), out(batch);
        std::vector<bool> isw(batch);
        for (int i = 0; i < batch; ++i) {
            in[i] = (uint8_t*)calloc(1, BLOCK_LEN); out[i] = (uint8_t*)calloc(1, BLOCK_LEN);
            isw[i] = rng() % 2;
            if (isw[i]) val(in[i], keys[i], e * 100000 + i + 1);
        }
        std::vector<uint32_t> karr = keys;
        std::vector<std::thread> w;
        for (int t = 1; t < T; ++t) w.emplace_back([&d, t] { d.process_requests_thread(t); });
        std::thread h(pump);
        d.process_requests_parallel(batch, batch, karr.data(), in.data(), out.data());
        h.join(); for (auto& x : w) x.join();
        // outputs come back compacted; map by returned key
        std::map<uint32_t, uint8_t*> got;
        for (int i = 0; i < batch; ++i) got[karr[i]] = out[i];
        if (e < 3) { int inreq = 0; for (auto& kv : got) inreq += used.count(kv.first); printf("epoch %d: returned %zu distinct keys, %d of them requested\n", e, got.size(), inreq);
            if (e == 0) { printf("  bins %d B %d nested_start %d\n", d.num_bins, d.main_bin_size, d.nested_table_start); } }
        for (int i = 0; i < batch; ++i) {
            uint32_t k = keys[i];
            if (!isw[i]) {
                ++reads;
                uint32_t exp = latest.count(k) ? latest[k] : 0;
                auto it = got.find(k);
                uint32_t gk = 0, gv = 0; uint8_t flag = 0;
                if (it != got.end()) { memcpy(&gk, it->second, 4); memcpy(&gv, it->second + 4, 4); flag = it->second[8]; }
                bool ok = (it != got.end()) && (exp == 0 ? flag == 0 : (flag == 1 && gk == k && gv == exp));
                if (!ok) { ++bad; if (flag == 0 && exp) ++bad_zero;
                    if (bad <= 5) printf("  epoch %d key %u expected v%u got key %u v%u flag %d%s\n", e, k, exp, gk, gv, flag, it == got.end() ? " (missing)" : ""); }
            }
        }
        for (int i = 0; i < batch; ++i) if (isw[i]) latest[keys[i]] = e * 100000 + i + 1;
        for (int i = 0; i < batch; ++i) { free(in[i]); free(out[i]); }
    }
    printf("reads %ld  wrong %ld (%.3f%%)  of which empty-but-written %ld\n", reads, bad, 100.0 * bad / reads, bad_zero);
    return bad ? 1 : 0;
}
