//
// BatchRingORAM.h - a DeFlex shard on Ring ORAM (10/25/26): the ShardORAM
// interface over RingCore, i.e. exactly the batched Ring ORAM of the Obladi
// baseline (same Z/S/A, same eviction / early reshuffle, same buffered
// write-back flushed once per engine epoch, same crypto).
//
//   EXTRACT -> RingCore EXTRACT (block read and removed)
//   INSERT / UPDATE -> RingCore WRITE (path read first, as Obladi)
//   DUMMY -> one access of a uniform leaf
// prepare() applies the batch (the server proxy checks capacity before, so
// nothing fails half-way); commit() is a no-op; flushEpoch() writes back the
// epoch's modified buckets.  abort() after prepare() is not supported (never
// used by PathServerProxy).
//
#ifndef DEFLEX_BATCH_RING_ORAM_H
#define DEFLEX_BATCH_RING_ORAM_H

#include "RingCore.h"
#include "ShardORAM.h"

class BatchRingORAM : public ShardORAM {
public:
    explicit BatchRingORAM(const RingCore::Config& c) : core_(c) {}

    std::vector<Result> prepare(const std::vector<Op>& ops) override {
        std::vector<RingCore::Req> rq(ops.size());
        for (size_t i = 0; i < ops.size(); ++i) {
            rq[i].key = ops[i].key;
            switch (ops[i].kind) {
            case Kind::EXTRACT: rq[i].op = RingCore::Op::EXTRACT; break;
            case Kind::READ:    rq[i].op = RingCore::Op::READ; break;
            case Kind::INSERT:
            case Kind::UPDATE:  rq[i].op = RingCore::Op::WRITE; rq[i].val = ops[i].val; break;
            default:            rq[i].op = RingCore::Op::DUMMY; break;
            }
        }
        const auto rs = core_.access(rq);
        std::vector<Result> out(ops.size());
        for (size_t i = 0; i < ops.size(); ++i) { out[i].found = rs[i].found; out[i].val = rs[i].val; }
        ++st_.batches; st_.ops += ops.size();
        sync();
        return out;
    }
    void commit() override {}
    void abort() override { throw std::logic_error("BatchRingORAM: abort after prepare is not supported"); }
    void flushEpoch() override { core_.flush(); sync(); }
    void grow() override { core_.grow(); sync(); }
    void settle(uint32_t n) override { core_.settle(n); sync(); }
    std::vector<std::pair<uint32_t, std::string>> exportAll() override { auto r = core_.exportAll(); sync(); return r; }
    // asynchronous write-back (see RingCore::beginFlush)
    std::shared_ptr<RingCore::FlushJob> beginFlushAsync() { auto j = core_.beginFlush(); sync(); return j; }
    void encryptJob(RingCore::FlushJob& j, DxThreadPool& pool) const { core_.encryptJob(j, pool); }
    void waitFlush() { core_.waitFlush(); sync(); }

    void bulkLoad(const std::vector<std::pair<uint32_t, std::string>>& r) override { core_.bulkLoad(r); sync(); }
    bool     contains(uint32_t key) const override { return core_.contains(key); }
    uint32_t size() const override { return uint32_t(core_.size()); }
    uint32_t capacity() const override { return uint32_t(core_.config().capacity); }
    size_t   stashSize() const override { return core_.stashSize(); }
    const Stats& stats() const override { return st_; }
    bool peek(uint32_t key, std::string& val) const override { return core_.peek(key, val); }
    const RingCore& core() const { return core_; }

private:
    RingCore core_;
    Stats st_;
    void sync() {
        const auto& c = core_.counters();
        st_.slot_reads = c.slot_reads; st_.slot_writes = c.slot_writes;
        st_.read_round_trips = c.read_rounds; st_.write_round_trips = c.write_rounds;
        st_.cached_bucket_reads = c.local_slot_reads; st_.peak_stash = c.peak_stash;
        st_.init_slot_writes = c.init_slot_writes;   // (11/08/26)
    }
};

#endif // DEFLEX_BATCH_RING_ORAM_H
