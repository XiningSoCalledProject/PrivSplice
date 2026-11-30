//
// PathServerProxy.h - DeFlex server proxy on a BatchPathORAM shard.
//
// Same wire protocol, sealing, Resolve, tag index, commit and rollback
// semantics as ServerProxy (include/Server_Proxy.h), so the unchanged
// QueryProxy drives it.  Differences:
//
//   * A BATCH_EXEC message is executed as ONE BatchPathORAM batch:
//       dummy op            -> DUMMY   (one fresh uniform path)
//       EXTRACT, present    -> EXTRACT (the key's path; block removed)
//       EXTRACT, absent     -> DUMMY   (logged, as in ServerProxy)
//       WRITE, absent       -> INSERT  (fresh uniform path)
//       WRITE, present      -> UPDATE  (re-delivery in the failure model)
//     Every op is one path; the storage server sees the union of k uniform
//     paths per batch, read in one round trip and written in one (M5).
//   * No reserved dummy block: dummy ops are native, so C_usable = capacity
//     (the QueryProxy's DeFlexParams::shard_capacity).
//   * Undo-before-mutate via the two-phase batch: prepare() computes every
//     result on a staged copy, the undo records are appended, then commit()
//     makes the batch visible.  An exception before commit leaves the shard
//     unchanged.  (In-memory log, failure-recovery prototype as before.)
//
#ifndef DEFLEX_PATH_SERVER_PROXY_H
#define DEFLEX_PATH_SERVER_PROXY_H

#include <cstdint>
#include <map>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include "Proxy_Protocol.h"

class ShardORAM;   // BatchPathORAM (Path ORAM) or BatchRingORAM (Ring ORAM)

class PathServerProxy {
public:
    PathServerProxy(uint32_t server_id, ShardORAM* oram);

    void setFixedValueBytes(uint32_t n) { fixed_value_bytes_ = n; }
    void setChannelKey(const ChannelKey& k) { key_ = k; has_key_ = true; }

    std::pair<ProxyOp, std::string> handleSealed(ProxyOp op, const std::string& sealed);

    void fillProbesFromPosMap(std::vector<ObjectProbe>& probes) const;
    std::vector<WireResult> executeBatch(uint64_t epoch, const std::vector<WireOp>& ops);
    uint32_t assignTags(const std::vector<std::pair<uint32_t, uint64_t>>& key_tags);
    void     commitEpoch(uint64_t epoch);
    void     rollbackTo(uint64_t epoch);
    uint32_t remainingCapacity() const;
    uint32_t usableCapacity() const;

    // Size-oblivious initial load (M7): frames the values and writes the
    // whole tree once.
    static void bulkBootstrap(ShardORAM& oram, const std::vector<std::pair<uint32_t, std::string>>& records);

    // TEST ONLY: current value of a key on this shard.
    bool peekValue(uint32_t key, std::string& val) const;
    bool contains(uint32_t key) const;

private:
    struct UndoRec {
        enum Kind : uint8_t { EXTRACTED, WRITTEN } kind;
        uint32_t    key = 0;
        bool        prev_existed = false;
        std::string prev_val;
        uint64_t    prev_tag = 0;
    };
    void indexTag(uint32_t key, uint64_t tag);
    uint64_t unindexKey(uint32_t key);
    uint64_t tagOf(uint32_t key) const;

    uint32_t       server_id_;
    ShardORAM*     oram_;
    uint32_t       fixed_value_bytes_ = 0;
    ChannelKey     key_{};
    bool           has_key_ = false;
    std::unordered_map<uint64_t, uint32_t> tag_to_key_;
    std::unordered_map<uint32_t, uint64_t> key_to_tag_;
    std::map<uint64_t, std::vector<UndoRec>> undo_;
};

#endif // DEFLEX_PATH_SERVER_PROXY_H
