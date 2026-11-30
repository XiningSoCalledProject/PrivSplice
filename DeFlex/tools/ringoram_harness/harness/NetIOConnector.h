// NetIOConnector.h - TEST HARNESS stand-in (used together with the REAL
// include/Util.h + src/Util.cpp) for seal-oram-netio's connector
// (10/8/26 interface: find_slot(s), insert_slot, deferred batch mode).
// Slots live in memory.  Every slot transfer that would cross the network is
// logged with TraceLog::rec(dir, bytes, bucket): that IS the SP <-> storage
// traffic.  In deferred mode reads are logged when end_deferred() fetches
// them and writes when they are streamed, i.e. "all reads, then all writes",
// as the real connector sends them.  For the production build add the same
// TraceLog::rec calls where the real connector sends FIND_SLOTS / INSERT.
#pragma once
#include "trace_log.h"
#include <cstdint>
#include <cstring>
#include <functional>
#include <string>
#include <unordered_map>
#include <tuple>
#include <utility>
#include <vector>

// The production ServerConnector.h brings std::string into scope; RingORAM.h
// relies on it (insert(string, ...)).
using std::string;

struct SlotPayload { uint32_t global_slot_id = 0; std::string cipher; };

class NetIOConnector {
public:
    uint32_t bucket_size = 0;            // slots per bucket (harness: for the trace's bucket id)
    // ORAM-level cost counters (slots moved over the network, round trips)
    uint64_t slot_reads = 0, slot_writes = 0, read_round_trips = 0;
    void setTupleLength(const std::string&, uint32_t len) { block_size_ = len; }

    // test-only: every slot transfer in order, as (dir 'R'/'W', slot, bytes)
    bool record_ops = false;
    std::vector<std::tuple<char, uint32_t, uint32_t>> ops;

    // Bulk-init support with the production signatures (4/18/26 interface).
    void set_silent(bool s) { silent_ = s; }
    bool is_silent() const { return silent_; }
    class SilentScope {
        NetIOConnector* c_; bool prev_;
    public:
        explicit SilentScope(NetIOConnector* c) : c_(c), prev_(c ? c->is_silent() : false) { if (c_) c_->set_silent(true); }
        ~SilentScope() { if (c_) c_->set_silent(prev_); }
        SilentScope(const SilentScope&) = delete;
        SilentScope& operator=(const SilentScope&) = delete;
    };
    void bulk_init_tree_stream(const std::string&, uint32_t bs, uint32_t total_slots,
                               const std::function<SlotPayload(uint32_t)>& gen) {
        for (uint32_t i = 0; i < total_slots; ++i) {
            SlotPayload sp = gen(i);
            sp.cipher.resize(bs, '\0');
            slots_[sp.global_slot_id] = sp.cipher;
            ++slot_writes;
            if (record_ops) ops.emplace_back('W', sp.global_slot_id, bs);
            TraceLog::get().rec('W', bs, bucketOf(sp.global_slot_id));
        }
    }

    void insert_slot(uint32_t slot, const std::string& cipher, const std::string&, uint32_t bs) {
        if (silent_) return;
        if (record_ops) ops.emplace_back('W', slot, bs);
        if (deferred_) { pending_writes_.push_back({slot, cipher}); written_[slot] = cipher; return; }
        ++slot_writes;
        slots_[slot] = cipher;
        TraceLog::get().rec('W', bs, bucketOf(slot));
    }
    std::string find_slot(uint32_t bucket_id, uint32_t slot, const std::string& name, uint32_t bs) {
        return find_slots({{bucket_id, slot}}, name, bs)[0];
    }
    std::vector<std::string> find_slots(const std::vector<std::pair<uint32_t, uint32_t>>& reqs,
                                        const std::string&, uint32_t bs) {
        std::vector<std::string> out;
        out.reserve(reqs.size());
        if (!deferred_ && !reqs.empty()) ++read_round_trips;
        for (const auto& r : reqs) {
            if (deferred_) {
                auto w = written_.find(r.second);           // rewritten earlier in this batch
                if (w != written_.end()) { out.push_back(w->second); continue; }
                const uint64_t id = next_ph_++;
                pending_reads_.push_back({id, r.second});
                out.push_back(placeholder(id, bs));
                continue;
            }
            TraceLog::get().rec('R', bs, r.first);
            ++slot_reads;
            if (record_ops) ops.emplace_back('R', r.second, bs);
            auto it = slots_.find(r.second);
            out.push_back(it == slots_.end() ? std::string() : it->second);
        }
        return out;
    }
    void begin_deferred(const std::string&, uint32_t bs) {
        deferred_ = true; bs_ = bs; pending_reads_.clear(); pending_writes_.clear(); written_.clear();
    }
    std::unordered_map<uint64_t, std::string> end_deferred() {
        std::unordered_map<uint64_t, std::string> resolved;
        if (!pending_reads_.empty()) ++read_round_trips;
        slot_reads += pending_reads_.size();
        slot_writes += pending_writes_.size();
        for (const auto& pr : pending_reads_) {                          // one FIND_SLOTS round trip
            TraceLog::get().rec('R', bs_, bucketOf(pr.second));
            auto it = slots_.find(pr.second);
            resolved[pr.first] = it == slots_.end() ? std::string() : it->second;
        }
        for (auto& w : pending_writes_) {                                // patch + stream writes
            uint64_t id;
            if (is_placeholder(w.second, &id)) w.second = resolved.at(id);
            slots_[w.first] = w.second;
            TraceLog::get().rec('W', bs_, bucketOf(w.first));
        }
        deferred_ = false; pending_reads_.clear(); pending_writes_.clear(); written_.clear();
        return resolved;
    }
    static bool is_placeholder(const std::string& c, uint64_t* id) {
        if (c.size() < 16 || std::memcmp(c.data(), kMagic, 8) != 0) return false;
        std::memcpy(id, c.data() + 8, 8);
        return true;
    }
private:
    static constexpr char kMagic[8] = {'\x7f', 'D', 'P', 'H', 'O', 'L', 'D', '\x01'};
    static std::string placeholder(uint64_t id, uint32_t bs) {
        std::string s(bs, '\0');
        std::memcpy(&s[0], kMagic, 8);
        std::memcpy(&s[8], &id, 8);
        return s;
    }
    int64_t bucketOf(uint32_t slot) const { return bucket_size ? static_cast<int64_t>(slot / bucket_size) : -1; }
    uint32_t block_size_ = 0, bs_ = 0;
    bool deferred_ = false;
    bool silent_ = false;
    uint64_t next_ph_ = 1;
    std::unordered_map<uint32_t, std::string> slots_;
    std::vector<std::pair<uint64_t, uint32_t>> pending_reads_;
    std::vector<std::pair<uint32_t, std::string>> pending_writes_;
    std::unordered_map<uint32_t, std::string> written_;
};
