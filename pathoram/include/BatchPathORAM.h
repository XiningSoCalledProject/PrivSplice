//
// BatchPathORAM.h - Path ORAM (Stefanov et al.) with batched execution, for
// DeFlex server proxies (see PathServerProxy.h).
//
// One batch of k operations is executed as
//   1. leaves   : every op gets a leaf BEFORE any I/O - the key's current leaf
//                 for EXTRACT / UPDATE, a fresh uniform leaf for INSERT and
//                 DUMMY (and for a repeated key inside the batch);
//   2. READ     : ONE round trip fetching the UNION of the k paths
//                 (buckets shared near the root are fetched once);
//   3. replay   : the k accesses are executed IN MEMORY, in order, exactly as
//                 k sequential Path ORAM accesses would be (read path i from
//                 the cached buckets into the stash, apply op i, remap, evict
//                 greedily along path i into the cached buckets);
//   4. WRITE    : ONE round trip writing every bucket of the union back,
//                 freshly re-encrypted (unchanged buckets too).
// Step 3 reproduces sequential Path ORAM state bit for bit, so the standard
// stash bound for Z = 4 applies unchanged.  The storage server sees, per
// batch, only the union of k independent uniform paths - a function of k and
// fresh randomness, whatever the op types (condition M5).
//
// Every op is ONE path access (EXTRACT = read + remove, INSERT = put into the
// stash + evict along a fresh path), unlike the (READ, W) pair of RingORAM.
//
// Two-phase interface (undo-before-mutate for the server proxy):
//   prepare(ops) -> results, nothing visible changed yet (staged copy);
//   commit()     -> installs the staged state and performs the WRITE round;
//   abort()      -> drops the staged state.
// execute(ops) = prepare + commit.
//
// Storage is an in-memory bucket array of AES-encrypted slots that counts
// every slot read / write and every round trip (the test "storage server").
//
// Treetop caching (cached_levels = k > 0): the buckets of levels 0..k-1 are
// kept in the server proxy's (trusted) memory, in plaintext, and never sent
// to storage.  The logical tree, the leaves and the eviction are unchanged, so
// the stash bound is unchanged; storage sees, per batch, the union of the
// path SUFFIXES (levels >= k) of k independent uniform leaves - still a
// function of the batch size and fresh randomness only (M5).  Memory:
// (2^k - 1) * Z plaintext blocks.  Slot ids stay global; the cached slots are
// uploaded once as encrypted empties (constant, content independent: M7).
//
// The staged state of a batch is an undo log on the live position map and
// stash (abort() restores), not a copy of them.
//
#ifndef DEFLEX_BATCH_PATH_ORAM_H
#define DEFLEX_BATCH_PATH_ORAM_H

#include <cstdint>
#include <stdexcept>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "ShardORAM.h"

// Where the encrypted slots live.  Global slot id = bucket * Z + s.
//   readSlots : ONE request for all listed slots (one round trip)
//   writeSlots: stream of writes (no reply needed)
//   upload    : the whole tree, size independent of the content (M7)
class PathStorage {
public:
    virtual ~PathStorage() = default;
    virtual void readSlots(const std::vector<std::pair<uint32_t, uint32_t>>& bucket_slot,
                           std::vector<std::string>& out) = 0;
    virtual void writeSlots(const std::vector<std::pair<uint32_t, std::string>>& slot_cipher) = 0;
    virtual void upload(uint32_t total_slots, const std::function<std::string(uint32_t)>& gen) = 0;
    // (11/05/26) growth: make room for slots [old total, new_total) (contents written by the caller)
    virtual void extend(uint64_t new_total) { (void)new_total; throw std::logic_error("PathStorage: extend() not supported"); }
};

// Adapter for seal-oram-netio's NetIOConnector (the 10/8/26 interface:
// find_slots = listener opcode 11, insert_slot = opcode 1, bulk_init_tree_stream
// = opcode 1 + chunk barriers).  No new server opcode is needed.  Works with
// the real connector and with tools/ringoram_harness/harness/NetIOConnector.h.
template <class Conn, class Payload>
class ConnectorPathStorage : public PathStorage {
public:
    ConnectorPathStorage(Conn* c, std::string oram_name, uint32_t slot_bytes)
        : c_(c), name_(std::move(oram_name)), bs_(slot_bytes) {}
    void readSlots(const std::vector<std::pair<uint32_t, uint32_t>>& req, std::vector<std::string>& out) override {
        out = c_->find_slots(req, name_, bs_);
    }
    void writeSlots(const std::vector<std::pair<uint32_t, std::string>>& w) override {
        for (const auto& x : w) c_->insert_slot(x.first, x.second, name_, bs_);
    }
    void upload(uint32_t total, const std::function<std::string(uint32_t)>& gen) override {
        c_->bulk_init_tree_stream(name_, bs_, total, [&](uint32_t i) { Payload p; p.global_slot_id = i; p.cipher = gen(i); return p; });
    }
private:
    Conn* c_;
    std::string name_;
    uint32_t bs_;
};

class BatchPathORAM : public ShardORAM {
public:
    // Kind, Op, Result, Stats: see ShardORAM.h
    // capacity: max real blocks; Z: slots per bucket; value_bytes: fixed
    // plaintext value size (values are zero-padded); leaves: 0 = next power of
    // two >= capacity.  stash_limit: 0 = unbounded, else exceeding it throws
    // (event E_stash).  threads: >1 decrypts / encrypts buckets in parallel.
    // storage: nullptr = built-in in-memory store (ready to use); otherwise
    // the caller's storage, and bulkLoad() must run once before any batch
    // (it uploads the whole tree).
    // cached_levels: treetop levels kept in proxy memory (0 = none; at most L,
    // so the leaf level always lives in storage).
    BatchPathORAM(uint32_t capacity, uint32_t Z, uint32_t value_bytes,
                  uint32_t leaves = 0, uint32_t stash_limit = 0, unsigned threads = 1,
                  PathStorage* storage = nullptr, uint32_t cached_levels = 0);
    // Ciphertext size of one slot (the connector's block_size).
    static uint32_t slotBytes(uint32_t value_bytes);
    ~BatchPathORAM();

    std::vector<Result> prepare(const std::vector<Op>& ops) override;
    void commit() override;
    void abort() override;

    // Size-oblivious initial load (condition M7): places the records in the
    // stash / tree and writes EVERY bucket once (count independent of
    // records.size()).  Only before the first batch.
    void bulkLoad(const std::vector<std::pair<uint32_t, std::string>>& records) override;

    bool     contains(uint32_t key) const override { return pos_.count(key) != 0; }
    uint32_t size() const override { return static_cast<uint32_t>(pos_.size()); }
    uint32_t capacity() const override { return capacity_; }
    uint32_t height() const { return L_; }
    uint32_t cachedLevels() const { return cached_levels_; }
    uint32_t leaves() const { return n_leaves_; }
    uint64_t bucketCount() const { return n_buckets_; }
    size_t   stashSize() const override { return stash_.size(); }
    const Stats& stats() const override { return stats_; }
    void     resetStats() { auto p = stats_.peak_stash; stats_ = Stats(); stats_.peak_stash = p; }

    // TEST ONLY (not oblivious): current value of a key (stash or tree).
    bool peek(uint32_t key, std::string& val) const override;

    // (11/05/26) two-phase growth (proof Def. 8.4, BPO grow): one more leaf level; every
    // leaf label gets a fresh uniform low bit; the new level is written once (dummies);
    // capacity doubles.  settle(n): n DUMMY path accesses on the settling order rev_L(g).
    void grow() override;
    void settle(uint32_t n) override;
    std::vector<std::pair<uint32_t, std::string>> exportAll() override;

    // Optional physical-trace hook: called once per batch with the sorted
    // bucket ids of the READ round that go to STORAGE (the WRITE round
    // touches the same set; treetop buckets are not included).
    std::function<void(const std::vector<uint32_t>&)> trace_hook;

private:
    struct Block { uint32_t key = 0; uint32_t leaf = 0; std::string val; };
    struct Bucket { std::vector<Block> blocks; };     // <= Z real blocks
    static constexpr uint32_t kEmpty = 0xFFFFFFFEu;   // empty-slot marker in ciphertext

    uint32_t bucketOnPath(uint32_t leaf, uint32_t level) const { return ((1u << level) - 1) + (leaf >> (L_ - level)); }
    uint32_t randomLeaf() const;
    std::string encryptSlot(const Block* b) const;
    bool        decryptSlot(const std::string& c, Block& out) const;
    void        writeBuckets(const std::vector<uint32_t>& ids, const std::unordered_map<uint32_t, Bucket>& content, bool init);
    void        readBuckets(const std::vector<uint32_t>& ids, std::unordered_map<uint32_t, Bucket>& out);
    void        parallelFor(size_t n, const std::function<void(size_t)>& f) const;

    bool     isCached(uint32_t b) const { return b < top_count_; }
    void     logPos(uint32_t key);
    void     logStash(uint32_t key);
    void     clearStaged();

    uint32_t capacity_, Z_, value_bytes_, L_, n_leaves_, stash_limit_;
    uint32_t cached_levels_ = 0, top_count_ = 0;
    std::vector<Bucket> top_;                           // treetop buckets (plaintext)
    uint64_t n_buckets_;
    unsigned threads_;
    std::string aes_key_;
    std::unique_ptr<PathStorage> own_storage_;           // built-in memory store
    PathStorage* storage_ = nullptr;
    bool loaded_ = false;

    std::unordered_map<uint32_t, uint32_t> pos_;       // key -> leaf
    std::unordered_map<uint32_t, Block>    stash_;     // key -> block

    // staged state of a prepared batch: pos_ / stash_ are changed in place,
    // with the first-touch old value of every changed key logged for abort().
    bool staged_ = false;
    std::unordered_map<uint32_t, int64_t>  undo_pos_;     // key -> old leaf, -1 = absent
    std::unordered_map<uint32_t, std::pair<bool, Block>> undo_stash_;   // key -> (present, old block)
    std::unordered_map<uint32_t, Bucket>   st_cache_;     // every bucket of the batch (treetop included)
    std::vector<uint32_t>                  st_ids_;

    Stats stats_;
    std::vector<uint32_t> forced_;      // (11/05/26) leaves of the DUMMY ops of the next prepare() (settling)
    uint64_t settle_g_ = 0;
};

#endif // DEFLEX_BATCH_PATH_ORAM_H
