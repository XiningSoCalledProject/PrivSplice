// ref/RingORAM.h - small REFERENCE tree ORAM (Path-ORAM style: read path,
// remap, write path) with the same interface as the DeFlex RingORAM and
// bucket-level TraceLog instrumentation.  It exists only to validate the
// measurement pipeline (driver -> trace_log -> analyze.py) end to end on a
// real tree layout; it is NOT the production RingORAM.
//
// Leak switches (for the analyzer self-test):
//   REF_LEAK=naive_insert : INSERT puts the block in the stash without
//                            touching any path (a common naive implementation)
//   REF_LEAK=no_remap     : a block keeps its leaf after an access
//   REF_LEAK=rare_extra   : 10% of INSERTs read one extra bucket (subtle leak)
#pragma once
#include "trace_log.h"
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

enum class OpType : uint8_t { READ = 0, UPDATE = 1, INSERT = 2, DELETE = 3 };

class RingORAM {
public:
    RingORAM(int height, int Z, uint32_t block_bytes, uint64_t seed = 1)
        : L_(height), Z_(Z), bb_(block_bytes), rng_(seed), tree_((size_t(2) << height)) {
        const char* l = std::getenv("REF_LEAK");
        naive_insert_ = l && !std::strcmp(l, "naive_insert");
        no_remap_     = l && !std::strcmp(l, "no_remap");
        rare_extra_   = l && !std::strcmp(l, "rare_extra");
    }
    std::string access(uint32_t k, OpType op, const std::string& v) {
        if (op == OpType::INSERT && naive_insert_) { stash_[k] = v; pos_[k] = leaf(); return ""; }
        auto it = pos_.find(k);
        uint32_t lf = (it == pos_.end()) ? leaf() : it->second;
        readPath(lf);
        if (op == OpType::INSERT && rare_extra_ && rng_() % 10 == 0)
            TraceLog::get().rec('R', uint64_t(Z_) * bb_, 1);
        std::string out;
        auto s = stash_.find(k);
        switch (op) {
        case OpType::READ:   if (s != stash_.end()) out = s->second; break;
        case OpType::UPDATE:
        case OpType::INSERT: stash_[k] = v; break;
        case OpType::DELETE: stash_.erase(k); pos_.erase(k); break;
        }
        if (stash_.count(k)) pos_[k] = no_remap_ ? lf : leaf();
        writePath(lf);
        return out;
    }
    bool pos_map_contains(uint32_t k) const { return pos_.count(k) != 0; }
    uint32_t get_pos_map_size() const { return static_cast<uint32_t>(pos_.size()); }

private:
    uint32_t leaf() { return static_cast<uint32_t>(rng_() % (1u << L_)); }
    size_t node(uint32_t lf, int depth) const { return ((size_t(1) << L_) + lf) >> (L_ - depth); }  // heap index
    void readPath(uint32_t lf) {
        for (int d = 0; d <= L_; ++d) {
            size_t b = node(lf, d);
            TraceLog::get().rec('R', uint64_t(Z_) * bb_, static_cast<int64_t>(b));
            for (auto& kv : tree_[b]) stash_[kv.first] = kv.second;
            tree_[b].clear();
        }
    }
    void writePath(uint32_t lf) {
        for (int d = L_; d >= 0; --d) {
            size_t b = node(lf, d);
            for (auto it = stash_.begin(); it != stash_.end() && int(tree_[b].size()) < Z_;) {
                auto p = pos_.find(it->first);
                if (p != pos_.end() && node(p->second, d) == b) { tree_[b].push_back(*it); it = stash_.erase(it); }
                else ++it;
            }
            TraceLog::get().rec('W', uint64_t(Z_) * bb_, static_cast<int64_t>(b));
        }
    }
    int L_, Z_;
    uint32_t bb_;
    std::mt19937_64 rng_;
    std::vector<std::vector<std::pair<uint32_t, std::string>>> tree_;
    std::unordered_map<uint32_t, std::string> stash_;
    std::unordered_map<uint32_t, uint32_t> pos_;
    bool naive_insert_ = false, no_remap_ = false, rare_extra_ = false;
};
