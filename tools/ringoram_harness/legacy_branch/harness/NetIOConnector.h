// NetIOConnector.h - TEST HARNESS stand-in for seal-oram-netio's connector.
// Keeps the slots in memory and records every slot transfer with
// TraceLog::rec(dir, bytes, bucket): this IS the SP <-> storage traffic,
// since RingORAM reaches storage only through find_slot / insert_slot.
// For the production build, add the same two TraceLog::rec lines to the
// real NetIOConnector::find_slot / insert_slot.
#pragma once
#include "trace_log.h"
#include <cstdint>
#include <string>
#include <unordered_map>

class NetIOConnector {
public:
    uint32_t bucket_size = 0;            // set by the harness (slots per bucket)
    uint64_t reads = 0, writes = 0;
    void setTupleLength(const std::string&, uint32_t len) { block_size_ = len; }
    void insert_slot(uint32_t global_slot_id, const std::string& cipher, const std::string&, uint32_t bs) {
        ++writes;
        slots_[global_slot_id] = cipher;
        TraceLog::get().rec('W', bs, bucketOf(global_slot_id, bs));
    }
    std::string find_slot(uint32_t bucket_id, uint32_t global_slot_id, const std::string&, uint32_t bs) {
        ++reads;
        TraceLog::get().rec('R', bs, bucket_id);
        auto it = slots_.find(global_slot_id);
        return it == slots_.end() ? std::string() : it->second;
    }
private:
    int64_t bucketOf(uint32_t g, uint32_t bs) const { return bucket_size ? static_cast<int64_t>(g / (uint64_t(bucket_size) * bs)) : -1; }
    uint32_t block_size_ = 0;
    std::unordered_map<uint32_t, std::string> slots_;
};
