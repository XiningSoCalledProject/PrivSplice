// path_trace_test.cpp - condition (M5) for BatchPathORAM: the physical storage
// trace of a batch must depend only on its size k, not on the op types.
//
// The storage server sees, per batch, the set of buckets read (= the set
// written).  For k in {1, 8, 32} we run batches of five op mixes
//     DUMMY, EXTRACT, INSERT, UPDATE, MIXED
// on a loaded shard and compare, between every mix and the all-DUMMY mix:
//   * the distribution of the union size (two-sample KS test);
//   * the leaf-level bucket hits (chi-square against uniform, per mix).
// With batches of independent uniform leaves both statistics must be
// indistinguishable; a type-dependent path choice (e.g. INSERT writing to a
// fixed path, EXTRACT reading twice) would fail.
#include "BatchPathORAM.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <iostream>
#include <map>
#include <random>
#include <set>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

static double ksP(std::vector<double> a, std::vector<double> b, double* D) {
    std::sort(a.begin(), a.end()); std::sort(b.begin(), b.end());
    size_t i = 0, j = 0; double d = 0;
    while (i < a.size() && j < b.size()) {
        double x = std::min(a[i], b[j]);
        while (i < a.size() && a[i] <= x) ++i;
        while (j < b.size() && b[j] <= x) ++j;
        d = std::max(d, std::fabs(double(i) / a.size() - double(j) / b.size()));
    }
    *D = d;
    if (d == 0) return 1.0;                       // identical samples (e.g. k = 1: always L+1 buckets)
    double en = std::sqrt(double(a.size()) * b.size() / (a.size() + b.size())), lam = (en + 0.12 + 0.11 / en) * d, p = 0;
    for (int k = 1; k <= 100; ++k) p += 2 * ((k % 2) ? 1 : -1) * std::exp(-2.0 * k * k * lam * lam);
    return std::min(1.0, std::max(0.0, p));
}

// Wilson-Hilferty approximation of the chi-square upper tail.
static double chi2P(double x, double df) {
    const double z = (std::cbrt(x / df) - (1 - 2 / (9 * df))) / std::sqrt(2 / (9 * df));
    return 0.5 * std::erfc(z / std::sqrt(2.0));
}

int main(int argc, char** argv) {
    using K = BatchPathORAM::Kind;
    const int batches = argc > 1 ? std::atoi(argv[1]) : 3000;
    const uint32_t cached = argc > 2 ? uint32_t(std::atoi(argv[2])) : 0;   // treetop levels
    const char* names[] = {"DUMMY", "EXTRACT", "INSERT", "UPDATE", "MIXED"};
    std::mt19937_64 rng(777);
    for (int k : {1, 8, 32}) {
        const uint32_t N = 365;
        BatchPathORAM o(N, 4, 68, 0, 0, 1, nullptr, cached);
        std::vector<std::pair<uint32_t, std::string>> recs;
        std::vector<uint32_t> present, absent;
        for (uint32_t i = 1; i <= N / 2; ++i) { recs.push_back({i, "r"}); present.push_back(i); }
        for (uint32_t i = N / 2 + 1; i <= N; ++i) absent.push_back(i);
        o.bulkLoad(recs);
        std::vector<uint32_t> cur;
        o.trace_hook = [&](const std::vector<uint32_t>& ids) { cur = ids; };
        const uint32_t leaf0 = (1u << o.height()) - 1;
        std::map<int, std::vector<double>> usize;
        std::map<int, std::vector<double>> leafhits;
        for (int m = 0; m < 5; ++m) leafhits[m].assign(o.leaves(), 0);
        for (int t = 0; t < batches * 5; ++t) {
            const int m = t % 5;
            std::vector<BatchPathORAM::Op> ops(k);
            std::shuffle(present.begin(), present.end(), rng);
            std::shuffle(absent.begin(), absent.end(), rng);
            std::vector<uint32_t> took, added;
            for (int i = 0; i < k; ++i) {
                int kind = m == 4 ? static_cast<int>(rng() % 4) : m;
                if (kind == 1 && took.size() < present.size()) { ops[i] = {K::EXTRACT, present[took.size()], ""}; took.push_back(present[took.size()]); }
                else if (kind == 2 && added.size() < absent.size()) { ops[i] = {K::INSERT, absent[added.size()], "n"}; added.push_back(absent[added.size()]); }
                else if (kind == 3) ops[i] = {K::UPDATE, present[present.size() - 1 - (i % present.size())], "u"};
                else ops[i] = {K::DUMMY, 0, ""};
            }
            o.execute(ops);
            // keep the load constant: undo EXTRACT / INSERT in an unmeasured batch
            std::vector<BatchPathORAM::Op> fix;
            for (uint32_t x : took) fix.push_back({K::INSERT, x, "r"});
            for (uint32_t x : added) fix.push_back({K::EXTRACT, x, ""});
            if (!fix.empty()) { auto keep = cur; o.execute(fix); cur = keep; }
            usize[m].push_back(double(cur.size()));
            for (uint32_t b : cur) if (b >= leaf0) leafhits[m][b - leaf0] += 1;
        }
        std::printf("k = %2d (%d batches per mix)\n", k, batches);
        for (int m = 0; m < 5; ++m) {
            double D = 0, p = m ? ksP(usize[0], usize[m], &D) : 1.0;
            double tot = 0; for (double h : leafhits[m]) tot += h;
            const double ex = tot / leafhits[m].size();
            double x2 = 0; for (double h : leafhits[m]) x2 += (h - ex) * (h - ex) / ex;
            const double pc = chi2P(x2, double(leafhits[m].size() - 1));
            double mean = 0; for (double v : usize[m]) mean += v; mean /= usize[m].size();
            std::printf("   %-8s mean union %6.1f buckets   KS vs DUMMY D=%.3f p=%.3f   leaf chi2 p=%.3f\n",
                        names[m], mean, D, p, pc);
            if (m) CHECK(p > 1e-3, "k=" << k << " " << names[m] << ": union size distribution differs from DUMMY (p=" << p << ")");
            CHECK(pc > 1e-3, "k=" << k << " " << names[m] << ": leaf hits not uniform (p=" << pc << ")");
        }
    }
    std::cout << (failures ? "FAILURES: " : "M5 (BatchPathORAM): PHYSICAL TRACE INDEPENDENT OF OP TYPES ") << failures << "\n";
    return failures ? 1 : 0;
}
