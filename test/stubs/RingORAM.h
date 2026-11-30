// Test stub: in-memory stand-in for RingORAM (same calls as the real one).
#pragma once
#include <cstdint>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
enum class OpType : uint8_t { READ = 0, UPDATE = 1, INSERT = 2, DELETE = 3 };
class RingORAM {
public:
    std::unordered_map<uint32_t, std::string> m;
    uint64_t accesses = 0;
    uint64_t fail_at = 0;   // test-only: throw when the fail_at-th access starts (0 = never)
    std::vector<std::pair<OpType, uint32_t>> oplog;   // test-only: every access in order
    std::string access(uint32_t k, OpType op, const std::string& v) {
        if (fail_at && accesses + 1 == fail_at) throw std::runtime_error("injected storage failure");
        ++accesses;
        oplog.push_back({op, k});
        switch (op) {
        case OpType::READ:   { auto it = m.find(k); return it == m.end() ? std::string() : it->second; }
        case OpType::UPDATE: m[k] = v; return "";
        case OpType::INSERT: m[k] = v; return "";
        case OpType::DELETE: m.erase(k); return "";
        }
        return "";
    }
    std::string get(uint32_t k) { return access(k, OpType::READ, ""); }
    bool pos_map_contains(uint32_t k) const { return m.count(k) != 0; }
    uint32_t get_pos_map_size() const { return static_cast<uint32_t>(m.size()); }
};
