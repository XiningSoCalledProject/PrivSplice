//
// Server_Proxy.h
//
// One server proxy per shard (RingORAM shard or IOO shard).  It owns the
// shard's RingORAM (position map + stash) and is in the TRUSTED domain
// (proof assumption A8 R4); the adversary observes only the query-proxy <->
// server-proxy traffic and the server-proxy <-> storage traffic.
//
// Responsibilities:
//   * Resolve: answer a fixed-length probe list (KEY / TAG / DUMMY probes)
//     from its position map and its handle-tag index.
//   * Execute batches with a UNIFORM pattern: every op is one READ access
//     followed by one write-type access (see Server_Proxy.cpp):
//       dummy            : READ(dummy block) , UPDATE(dummy block)
//       EXTRACT          : READ(key)         , DELETE(key)
//       WRITE (absent)   : READ(dummy block) , INSERT(key)
//       WRITE (present)  : READ(key)         , UPDATE(key)   [re-delivery only]
//     The dummy block is a really stored record (kReservedDummyKey), so dummy
//     ops run the normal RingORAM code paths.  That DELETE / INSERT / UPDATE
//     produce identical PHYSICAL storage traces is proof assumption (M5); it
//     is measured, not proved, by tools/trace_equivalence.
//   * Capacity: the constructor's real_capacity is C_physical.  One slot is
//     the dummy block, so C_usable = C_physical - 1, and C_usable must equal
//     the query proxy's DeFlexParams::shard_capacity (the proof's C).  User
//     records may not use kReservedDummyKey.
//
// FAILURE-RECOVERY PROTOTYPE (not durable distributed transactions):
//   every mutation of epoch e is preceded by an undo record for e (undo
//   before mutate); rollback is idempotent.  EPOCH_COMMIT(e) drops logs <= e;
//   ROLLBACK(c) undoes every mutation of epochs > c.  The logs are in memory,
//   so this recovers from query-proxy and network failures while the SP stays
//   up; surviving an SP crash needs the log written ahead on durable storage
//   together with a durable RingORAM (not implemented).  Rollback traffic
//   depends on private state and is OUTSIDE the privacy theorem, which covers
//   failure-free execution only.
//
// RingORAM interface used: access(key, OpType, val), get(key) (READ access +
// decryption, returns the stored plaintext possibly followed by padding),
// pos_map_contains(key), get_pos_map_size().  Values are stored length-framed
// so the padding is harmless.  seal-oram-netio's RingORAM must use the
// UNIFORM access path (tools/ringoram_harness/uniform/RingORAM.cpp) for (M5).
//
// Channel: every payload is AES-256-GCM sealed (setChannelKey) and every
// value travels in a fixed-size slot (setFixedValueBytes, == the query proxy's
// DeFlexParams::record_bytes).
//

#ifndef SERVER_PROXY_H
#define SERVER_PROXY_H

#include <cstdint>
#include <map>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include "Proxy_Protocol.h"

namespace emp { class NetIO; }
class RingORAM;

class ServerProxy {
public:
    ServerProxy(uint32_t server_id, int listen_port, RingORAM* oram,
                bool is_ringoram, uint32_t real_capacity);
    ~ServerProxy();

    // Fixed value-slot size; also installs the reserved dummy block (it takes
    // one physical slot: C_usable = C_physical - 1) if it is not stored yet.
    void setFixedValueBytes(uint32_t n);
    void setChannelKey(const ChannelKey& k) { key_ = k; has_key_ = true; }

    // Network loop: one query-proxy connection; every message goes through
    // handleSealed().
    void serveOneConnection();

    // One sealed request -> one sealed reply (transport-independent; used by
    // serveOneConnection and by in-process tests).
    std::pair<ProxyOp, std::string> handleSealed(ProxyOp op, const std::string& sealed);

    // ---- building blocks (public for unit tests) ----
    void fillProbesFromPosMap(std::vector<ObjectProbe>& probes) const;
    std::vector<WireResult> executeBatch(uint64_t epoch, const std::vector<WireOp>& ops);
    uint32_t assignTags(const std::vector<std::pair<uint32_t, uint64_t>>& key_tags);
    void     commitEpoch(uint64_t epoch);
    void     rollbackTo(uint64_t epoch);
    uint32_t remainingCapacity() const;          // C_usable - real records
    uint32_t usableCapacity() const { return physical_capacity_ - 1; }

    // Stored-value framing ([len:4][bytes]); the RingORAM needs
    // block_size >= record_bytes + 4 + its encryption overhead.
    static std::string frameStored(const std::string& v);
    static std::string unframeStored(const std::string& raw);
    size_t   pendingUndoEpochs() const { return undo_.size(); }

private:
    struct UndoRec {
        enum Kind : uint8_t { EXTRACTED, WRITTEN } kind;
        uint32_t    key = 0;
        bool        prev_existed = false;   // WRITTEN: key existed before the write
        std::string prev_val;               // EXTRACTED: removed value / WRITTEN: old value
        uint64_t    prev_tag = 0;
    };

    bool posMapContains(uint32_t key) const;
    void readDummy() const;
    void writeDummy() const;
    uint32_t realRecords() const;
    void indexTag(uint32_t key, uint64_t tag);
    uint64_t unindexKey(uint32_t key);
    uint64_t tagOf(uint32_t key) const;

    uint32_t    server_id_;
    bool        is_ringoram_;
    uint32_t    physical_capacity_;     // C_physical (includes the dummy block)
    std::string dummy_val_;
    uint32_t    fixed_value_bytes_ = 0;
    ChannelKey  key_{};
    bool        has_key_ = false;
    int         listen_port_;
    RingORAM*   oram_;                 // borrowed
    emp::NetIO* netio_ = nullptr;

    std::unordered_map<uint64_t, uint32_t> tag_to_key_;
    std::unordered_map<uint32_t, uint64_t> key_to_tag_;
    std::map<uint64_t, std::vector<UndoRec>> undo_;   // epoch -> mutations in order
};

#endif // SERVER_PROXY_H
