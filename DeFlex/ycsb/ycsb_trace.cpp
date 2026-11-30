// ycsb_trace — write the YCSB request stream (YcsbGen.h) to a file, so the
// Snoopy and OasisDB clients replay exactly the stream ycsb_deflex runs.
//
//   ycsb_trace --records 10000000 --ops 20000000 --dist zipfian --theta 0.99
//              --read-prop 0.5 --value-bytes 160 --seed 42 --out a_z099.trc [--stats 1]
//
//   ycsb_trace --in official.trc --stats 1     (skew of an existing trace, e.g. official YCSB)
//
// --stats 1 also prints the skew the stream has: share of the hottest key,
// distinct keys per batch, and for E = 8..64 hash partitions the load of the
// hottest partition relative to the mean (OasisDB's batcher bottleneck).
#include "YcsbGen.h"

#include <iostream>
#include <map>
#include <unordered_map>
#include <unordered_set>

int main(int argc, char** argv) {
    ycsb::Spec s;
    uint64_t ops = 1000000;
    std::string out, in;
    bool stats = false;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto val = [&]() -> std::string { if (i + 1 >= argc) throw std::runtime_error("missing value for " + a); return argv[++i]; };
        if (a == "--records") s.records = std::stoull(val());
        else if (a == "--ops") ops = std::stoull(val());
        else if (a == "--dist") { std::string d = val(); s.dist = d == "uniform" ? ycsb::Dist::UNIFORM : ycsb::Dist::ZIPFIAN; }
        else if (a == "--theta") s.theta = std::stod(val());
        else if (a == "--read-prop") s.read_prop = std::stod(val());
        else if (a == "--value-bytes") s.value_bytes = uint32_t(std::stoul(val()));
        else if (a == "--seed") s.seed = std::stoull(val());
        else if (a == "--out") out = val();
        else if (a == "--in") in = val();
        else if (a == "--stats") stats = std::stoi(val()) != 0;
        else { std::cerr << "unknown flag " << a << "\n"; return 2; }
    }
    if (out.empty() && !stats) { std::cerr << "need --out <file> (or --stats 1)\n"; return 2; }
    std::unique_ptr<ycsb::Generator> gp;
    std::unique_ptr<ycsb::TraceReader> tr;
    if (!in.empty()) { tr.reset(new ycsb::TraceReader(in)); s = tr->spec(); ops = tr->ops(); out.clear(); }
    else gp.reset(new ycsb::Generator(s));
    std::ofstream f;
    if (!out.empty()) { f.open(out, std::ios::binary); if (!f) { std::cerr << "cannot write " << out << "\n"; return 1; } ycsb::writeTraceHeader(f, s, ops); }

    std::map<uint32_t, uint64_t> cnt_part[4];
    const uint32_t E[4] = {8, 16, 32, 64};
    std::unordered_map<uint32_t, uint64_t> freq;
    uint64_t reads = 0, batch_distinct = 0, batches = 0;
    std::unordered_set<uint32_t> cur;
    const uint64_t B = 2048;
    for (uint64_t i = 0; i < ops; ++i) {
        ycsb::Request r;
        if (tr) { if (!tr->next(r)) break; } else r = gp->next();
        if (f.is_open()) { const uint8_t t = uint8_t(r.op); f.write(reinterpret_cast<const char*>(&t), 1); f.write(reinterpret_cast<const char*>(&r.key), 4); }
        if (!stats) continue;
        reads += r.op == ycsb::Op::READ;
        ++freq[r.key];
        const uint64_t h = (uint64_t(r.key) * 0x9E3779B97F4A7C15ull) >> 32;   // a hash partitioner
        for (int e = 0; e < 4; ++e) ++cnt_part[e][uint32_t(h % E[e])];
        cur.insert(r.key);
        if ((i + 1) % B == 0) { batch_distinct += cur.size(); ++batches; cur.clear(); }
    }
    if (stats) {
        uint64_t top = 0;
        for (auto& kv : freq) top = std::max(top, kv.second);
        std::cout << "ops=" << ops << " reads=" << double(reads) / double(ops) << " distinct_keys=" << freq.size()
                  << " hottest_key_share=" << double(top) / double(ops)
                  << " distinct_per_" << B << "_batch=" << (batches ? double(batch_distinct) / double(batches * B) : 0) << "\n";
        for (int e = 0; e < 4; ++e) {
            uint64_t mx = 0;
            for (auto& kv : cnt_part[e]) mx = std::max(mx, kv.second);
            std::cout << "  E=" << E[e] << " hottest partition load / mean = " << double(mx) * E[e] / double(ops) << "\n";
        }
    }
    if (f.is_open()) std::cout << "wrote " << ops << " requests to " << out << "\n";
    return 0;
}
