#pragma once
// ============================================================================
// YcsbGen.h — the YCSB request stream shared by DeFlex, Snoopy and OasisDB.
//
// One generator, one seed, one stream: ycsb_deflex draws from it directly and
// ycsb_trace writes the SAME stream to a file that the baseline clients replay
// (Snoopy's client.cpp, OasisDB's benchmark), so every system sees identical
// requests in identical order.
//
//   keys      0 .. records-1
//   ops       READ with probability read_prop, else UPDATE (no inserts here)
//   dist      uniform, or zipfian(theta) over popularity ranks 0..records-1
//             (YCSB's ZipfianGenerator, Gray et al. SIGMOD'94), rank r -> key
//             perm[r] with perm a seeded random permutation (like YCSB's
//             "scrambled" zipfian: hot keys are spread over the key space, so
//             hash partitioning does not put them next to each other; unlike
//             YCSB's FNV scrambling it is a bijection, so theta is exact).
//   values    valueFor(key, version): fixed length, deterministic, never '\0'.
//             version 0 = the loaded value; an UPDATE issued as request #seq
//             writes version seq+1.  Lets every system check what it read.
//
// Trace file (little endian), written by ycsb_trace, read by TraceReader:
//   "YCSBTRC1" | u64 records | u64 ops | u32 value_bytes | u32 dist (0 uniform, 1 zipfian)
//   | f64 theta | f64 read_prop | u64 seed | ops x { u8 type (0 READ, 1 UPDATE), u32 key }
// ============================================================================
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

namespace ycsb {

enum class Op : uint8_t { READ = 0, UPDATE = 1, INSERT = 2 };   // INSERT: trace format YCSBTRC2 (11/05/26)
enum class Dist : uint32_t { UNIFORM = 0, ZIPFIAN = 1 };

struct Request {
    Op       op = Op::READ;
    uint32_t key = 0;
};

struct Spec {
    uint64_t records = 1000000;
    uint32_t value_bytes = 160;     // Snoopy's BLOCK_LEN
    Dist     dist = Dist::ZIPFIAN;
    double   theta = 0.99;          // YCSB default zipfian constant
    double   read_prop = 0.5;       // YCSB-A
    double   insert_prop = 0.0;     // YCSBTRC2 only: growing database
    uint64_t seed = 42;
};

inline std::string valueFor(uint32_t key, uint64_t version, uint32_t bytes) {
    std::string v = "k" + std::to_string(key) + "v" + std::to_string(version) + "|";
    if (v.size() > bytes) throw std::runtime_error("valueFor: value_bytes too small for the header");
    v.reserve(bytes);
    uint64_t x = (uint64_t(key) << 32) ^ version ^ 0x9E3779B97F4A7C15ull;
    while (v.size() < bytes) { x = x * 6364136223846793005ull + 1442695040888963407ull; v.push_back(char('a' + (x >> 59) % 26)); }
    return v;
}

// YCSB ZipfianGenerator (Gray et al.), items 0..n-1, theta in [0,1).
class Zipfian {
public:
    Zipfian(uint64_t n, double theta) : n_(n), theta_(theta) {
        if (n == 0) throw std::runtime_error("Zipfian: n = 0");
        if (!(theta >= 0.0 && theta < 1.0)) throw std::runtime_error("Zipfian: theta must be in [0,1)");
        zetan_ = 0;
        for (uint64_t i = 1; i <= n; ++i) zetan_ += 1.0 / std::pow(double(i), theta);
        const double zeta2 = 1.0 + 1.0 / std::pow(2.0, theta);
        alpha_ = 1.0 / (1.0 - theta);
        eta_ = (1.0 - std::pow(2.0 / double(n), 1.0 - theta)) / (1.0 - zeta2 / zetan_);
        half_pow_ = 1.0 + std::pow(0.5, theta);
    }
    template <class R> uint64_t next(R& rng) {
        const double u = std::uniform_real_distribution<double>(0.0, 1.0)(rng);
        const double uz = u * zetan_;
        if (uz < 1.0) return 0;
        if (uz < half_pow_) return std::min<uint64_t>(1, n_ - 1);
        const uint64_t r = uint64_t(double(n_) * std::pow(eta_ * u - eta_ + 1.0, alpha_));
        return std::min<uint64_t>(r, n_ - 1);
    }
    double zetan() const { return zetan_; }
    // exact probability of rank r (for reporting the skew)
    double prob(uint64_t r) const { return 1.0 / std::pow(double(r + 1), theta_) / zetan_; }
private:
    uint64_t n_; double theta_, zetan_ = 0, alpha_ = 0, eta_ = 0, half_pow_ = 0;
};

class Generator {
public:
    explicit Generator(const Spec& s) : s_(s), rng_(s.seed), op_rng_(s.seed * 0x9E3779B97F4A7C15ull + 7) {
        if (s.records == 0 || s.records > 0xEFFFFFFFull) throw std::runtime_error("Generator: records out of range");
        if (s.dist == Dist::ZIPFIAN && s.theta > 0.0) {
            zipf_.reset(new Zipfian(s.records, s.theta));
            perm_.resize(s.records);
            for (uint64_t i = 0; i < s.records; ++i) perm_[i] = uint32_t(i);
            std::mt19937_64 prng(s.seed ^ 0xD1B54A32D192ED03ull);
            std::shuffle(perm_.begin(), perm_.end(), prng);
        }
    }
    Request next() {
        Request r;
        r.op = std::uniform_real_distribution<double>(0.0, 1.0)(op_rng_) < s_.read_prop ? Op::READ : Op::UPDATE;
        if (zipf_) r.key = perm_[zipf_->next(rng_)];
        else r.key = uint32_t(std::uniform_int_distribution<uint64_t>(0, s_.records - 1)(rng_));
        return r;
    }
    const Spec& spec() const { return s_; }
    const Zipfian* zipf() const { return zipf_.get(); }
private:
    Spec s_;
    std::mt19937_64 rng_, op_rng_;
    std::unique_ptr<Zipfian> zipf_;
    std::vector<uint32_t> perm_;
};

// ── trace file ─────────────────────────────────────────────────────────────
inline void writeTraceHeader(std::ofstream& f, const Spec& s, uint64_t ops) {
    f.write("YCSBTRC1", 8);
    auto u64 = [&](uint64_t x) { f.write(reinterpret_cast<const char*>(&x), 8); };
    auto u32 = [&](uint32_t x) { f.write(reinterpret_cast<const char*>(&x), 4); };
    auto f64 = [&](double x) { f.write(reinterpret_cast<const char*>(&x), 8); };
    u64(s.records); u64(ops); u32(s.value_bytes); u32(uint32_t(s.dist)); f64(s.theta); f64(s.read_prop); u64(s.seed);
}

class TraceReader {
public:
    explicit TraceReader(const std::string& path) : f_(path, std::ios::binary) {
        if (!f_) throw std::runtime_error("cannot open trace " + path);
        char m[8];
        f_.read(m, 8);
        const bool v2 = std::memcmp(m, "YCSBTRC2", 8) == 0;
        if (!v2 && std::memcmp(m, "YCSBTRC1", 8) != 0) throw std::runtime_error(path + ": not a YCSB trace");
        uint32_t d = 0;
        rd(s_.records); rd(ops_); rd(s_.value_bytes); rd(d); rd(s_.theta); rd(s_.read_prop);
        if (v2) rd(s_.insert_prop);
        rd(s_.seed);
        s_.dist = Dist(d);
    }
    bool next(Request& r) {
        if (done_ >= ops_) return false;
        uint8_t t; uint32_t k;
        f_.read(reinterpret_cast<char*>(&t), 1);
        f_.read(reinterpret_cast<char*>(&k), 4);
        if (!f_) return false;
        if (t > 2) throw std::runtime_error("trace: bad op type");
        r.op = Op(t); r.key = k; ++done_;
        return true;
    }
    const Spec& spec() const { return s_; }
    uint64_t ops() const { return ops_; }
private:
    template <class T> void rd(T& x) { f_.read(reinterpret_cast<char*>(&x), sizeof(T)); }
    std::ifstream f_;
    Spec s_;
    uint64_t ops_ = 0, done_ = 0;
};

}  // namespace ycsb
