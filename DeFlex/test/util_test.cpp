// util_test.cpp - checks for the fixed Util (include/Util.h, src/Util.cpp):
//   * ciphertext format unchanged: |cipher| = 16 + |plain|, round trip exact,
//     fresh IV per call;
//   * thread safety: 8 threads encrypt/decrypt concurrently (run under
//     -fsanitize=thread to check for races);
//   * rand_int: in range, unbiased (chi-square over 37 buckets), n = 1 and a
//     64-bit n;
//   * psuedo_random_permute: all 24 permutations of 4 items equally likely.
#include "Util.h"
#include <atomic>
#include <cmath>
#include <iostream>
#include <map>
#include <thread>
#include <vector>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

static double chi2Sf(double x, double df) {
    double z = (std::cbrt(x / df) - (1 - 2 / (9 * df))) / std::sqrt(2 / (9 * df));
    return 0.5 * std::erfc(z / std::sqrt(2.0));
}

int main() {
    byte key[16];
    Util::prng.GenerateBlock(key, sizeof key);
    for (size_t len : {0u, 1u, 15u, 16u, 64u, 1000u, 100000u}) {
        std::string p = Util::generate_random_block(len), c1, c2, d;
        Util::aes_encrypt(p, key, c1);
        Util::aes_encrypt(p, key, c2);
        CHECK(c1.size() == 16 + len, "cipher length for " << len);
        CHECK(c1.substr(0, 16) != c2.substr(0, 16), "IV must differ between calls");
        Util::aes_decrypt(c1, key, d);
        CHECK(d == p, "round trip for " << len);
    }
    // padded ciphertext (RingORAM pads chunks to block_size): prefix decrypts correctly
    {
        std::string p = "hello deflex", c, d;
        Util::aes_encrypt(p, key, c);
        c.resize(c.size() + 20, '\0');
        Util::aes_decrypt(c, key, d);
        CHECK(d.substr(0, p.size()) == p, "padded ciphertext prefix");
    }
    // threads
    std::atomic<int> bad{0};
    std::vector<std::thread> th;
    for (int t = 0; t < 8; ++t)
        th.emplace_back([&, t] {
            byte k[16]; Util::prng.GenerateBlock(k, sizeof k);
            for (int i = 0; i < 20000; ++i) {
                std::string p = std::to_string(t) + ":" + std::to_string(i) + Util::generate_random_block(i % 50), c, d;
                Util::aes_encrypt(p, k, c);
                Util::aes_decrypt(c, k, d);
                if (d != p) ++bad;
                (void)Util::rand_int(1000);
            }
        });
    for (auto& x : th) x.join();
    CHECK(bad == 0, bad << " concurrent round trips failed");
    // rand_int
    const size_t K = 37, N = 370000;
    std::vector<size_t> cnt(K, 0);
    for (size_t i = 0; i < N; ++i) { size_t v = Util::rand_int(K); CHECK(v < K, "rand_int out of range"); cnt[v < K ? v : 0]++; }
    double chi = 0; for (size_t c : cnt) chi += (c - 10000.0) * (c - 10000.0) / 10000.0;
    CHECK(chi2Sf(chi, K - 1) > 1e-4, "rand_int not uniform (chi2=" << chi << ")");
    CHECK(Util::rand_int(1) == 0, "rand_int(1)");
    const size_t big = (size_t(1) << 40) + 7;
    for (int i = 0; i < 1000; ++i) CHECK(Util::rand_int(big) < big, "rand_int(2^40+7) out of range");
    // permutation
    std::map<std::string, size_t> perms;
    for (int i = 0; i < 240000; ++i) {
        char a[4] = {'a', 'b', 'c', 'd'};
        Util::psuedo_random_permute(a, 4);
        perms[std::string(a, 4)]++;
    }
    CHECK(perms.size() == 24, "not all permutations reached");
    double chp = 0; for (auto& kv : perms) chp += (kv.second - 10000.0) * (kv.second - 10000.0) / 10000.0;
    CHECK(chi2Sf(chp, 23) > 1e-4, "permutation not uniform (chi2=" << chp << ")");
    std::cout << "Util: cipher format, round trips, 8-thread run, rand_int uniformity (chi2=" << chi
              << "), permutation uniformity (chi2=" << chp << ")\n";
    std::cout << (failures ? "FAILURES: " : "ALL UTIL CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
