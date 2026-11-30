//
// ShardORAM.h - the ORAM interface a DeFlex server proxy (PathServerProxy)
// drives (10/25/26).  Implemented by BatchPathORAM (Path ORAM, Z=4) and
// BatchRingORAM (Ring ORAM with Obladi's batching, RingCore).
//
// One BATCH_EXEC = one batch: prepare(ops) returns every result (old values),
// commit() makes it visible; abort() drops a prepared batch.  flushEpoch()
// = end of an engine epoch: implementations that buffer physical writes for
// the epoch (Ring ORAM, as in Obladi) write them back here; others no-op.
//
#ifndef DEFLEX_SHARD_ORAM_H
#define DEFLEX_SHARD_ORAM_H

#include <cstdint>
#include <string>
#include <utility>
#include <stdexcept>
#include <vector>

class ShardORAM {
public:
    enum class Kind : uint8_t { EXTRACT, INSERT, UPDATE, DUMMY, READ };   // READ: v8.9 RETAIN_READ
    struct Op {
        Kind        kind = Kind::DUMMY;
        uint32_t    key  = 0;
        std::string val;               // INSERT / UPDATE (<= value_bytes)
    };
    struct Result {
        bool        found = false;     // EXTRACT / UPDATE / READ: key was present
        std::string val;               // EXTRACT: removed value; UPDATE: old value
    };
    struct Stats {
        uint64_t batches = 0, ops = 0;
        uint64_t bucket_reads = 0, bucket_writes = 0;
        uint64_t slot_reads = 0, slot_writes = 0;
        uint64_t read_round_trips = 0, write_round_trips = 0;
        uint64_t peak_stash = 0;       // blocks outside the tree after a batch
        uint64_t init_slot_writes = 0; // bulk load (not in slot_writes)
        uint64_t cached_bucket_reads = 0, cached_bucket_writes = 0;   // trusted-memory hits, no storage I/O
    };
    virtual ~ShardORAM() = default;

    virtual std::vector<Result> prepare(const std::vector<Op>& ops) = 0;
    virtual void commit() = 0;
    virtual void abort() = 0;
    std::vector<Result> execute(const std::vector<Op>& ops) { auto r = prepare(ops); commit(); return r; }
    virtual void flushEpoch() {}
    // (11/05/26) two-phase growth (proof Def. 8.x, growth step): grow() appends one leaf level
    // (drain write-back, extend every leaf label by one fresh uniform bit, write the new level
    // once with dummies; capacity doubles physically).  settle(n): n extra evictions along the
    // next n leaves of the public settling order rev_D(0), rev_D(1), ... (reset by grow()).
    virtual void grow() { throw std::logic_error("ShardORAM: grow() not supported by this backend"); }
    // (11/05/26) stop-the-world repartitioning (baselines): read EVERY slot of the shard
    // (counted as storage reads), decrypt, and return all records (key, stored value).
    virtual std::vector<std::pair<uint32_t, std::string>> exportAll() { throw std::logic_error("ShardORAM: exportAll() not supported"); }
    virtual void settle(uint32_t n) { (void)n; throw std::logic_error("ShardORAM: settle() not supported by this backend"); }

    virtual void bulkLoad(const std::vector<std::pair<uint32_t, std::string>>& records) = 0;
    virtual bool     contains(uint32_t key) const = 0;
    virtual uint32_t size() const = 0;
    virtual uint32_t capacity() const = 0;
    virtual size_t   stashSize() const = 0;
    virtual const Stats& stats() const = 0;
    virtual bool peek(uint32_t key, std::string& val) const = 0;   // TEST ONLY
};

#endif // DEFLEX_SHARD_ORAM_H
