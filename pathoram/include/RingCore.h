//
// RingCore.h - batched Ring ORAM as in Obladi (OSDI'18), shared by the Obladi
// baseline (tpcc/src/ObladiStore) and DeFlex's Ring ORAM shards
// (BatchRingORAM), so both systems run the SAME ORAM code (10/25/26).
//
// Ring ORAM (Ren et al.) with Obladi's batching:
//   * access(batch): every request reads ONE slot per bucket on its path (the
//     block, or a random unread dummy); the block is remapped to a fresh leaf
//     and kept in the stash.  A bucket read S times is early-reshuffled.
//     Every A accesses: EvictPath on the next leaf in reverse-lexicographic
//     order (read the Z real slots per bucket, write back Z+S fresh slots).
//     The physical reads of a batch (paths, reshuffle and eviction reads) go
//     out in ONE read round.
//   * physical writes are buffered: "if a bucket is repeatedly modified during
//     an epoch, only the last version must be written back"; reads of a
//     buffered bucket are served locally (no storage I/O).  flush() writes
//     every bucket modified since the last flush, once (Obladi: at the end of
//     the epoch), in ONE write round; every slot of it is re-encrypted.
//   * metadata (position map, bucket metadata) and stash: trusted memory.
// Which buckets are read / written is a function of public information
// (uniform leaves, the deterministic eviction order, read counts), as in
// Ring ORAM / Obladi.  Crypto: Util::aes_* on the same slot format as
// BatchPathORAM ([key|leaf|len|value], padded); it runs in two parallel
// passes per batch (decrypt) / per flush (encrypt) on DxThreadPool.  Dummy
// slots are encrypted at every write-back (cost paid) but not kept.
//
#ifndef DEFLEX_RING_CORE_H
#define DEFLEX_RING_CORE_H

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

class DxThreadPool;

// Remote ORAM storage (10/25/26, multi-machine Obladi): the untrusted server
// that holds the bucket slots.  RingCore keeps metadata, position map and
// stash (trusted proxy) and sends one read per batch / one write per flush.
// Slots are addressed by loc = bucket * (Z+S) + slot.  The server returns
// slot_bytes of random data for a slot that holds no block (a dummy), so the
// wire bytes are those of a server storing every slot.
class RingRemote {
public:
    struct BucketImage {
        uint32_t bucket = 0;
        std::vector<uint8_t> real;          // per slot: 1 = block (server keeps it), 0 = dummy (sent, dropped)
        std::vector<std::string> slots;     // Z+S ciphertexts
    };
    virtual ~RingRemote() = default;
    virtual void init(uint64_t buckets, uint32_t slots_per_bucket, uint32_t slot_bytes) = 0;
    virtual std::vector<std::string> read(const std::vector<uint64_t>& locs) = 0;   // one round trip
    // merge=false: each image REPLACES its bucket; true (bulk load): adds its blocks
    virtual void write(std::vector<BucketImage>& images, bool merge = false) = 0;
};

class RingCore {
public:
    struct Config {
        uint32_t Z = 100, S = 196, A = 168;
        uint64_t capacity = 0;        // max blocks; leaves = pow2 >= ceil(capacity / Z)
        uint32_t value_bytes = 0;     // fixed value width
        unsigned threads = 0;         // crypto threads (0 = whole pool)
        uint64_t seed = 1;
        RingRemote* remote = nullptr; // null = slots kept in this process (in-process / DeFlex shards)
    };
    enum class Op : uint8_t { READ, WRITE, EXTRACT, DUMMY };   // WRITE = insert or update
    struct Req { Op op = Op::DUMMY; uint32_t key = 0; std::string val; };
    struct Res { bool found = false; std::string val; };       // value BEFORE this request
    struct Counters {
        uint64_t accesses = 0, evictions = 0, reshuffles = 0, flushes = 0;
        uint64_t slot_reads = 0, slot_writes = 0, local_slot_reads = 0;
        uint64_t read_rounds = 0, write_rounds = 0, decrypts = 0, encrypts = 0;
        uint64_t peak_stash = 0;
        uint64_t grows = 0, settle_evictions = 0;   // (11/05/26)
        uint64_t init_slot_writes = 0;              // (11/08/26) proof (I): bulk load writes all buckets once
    };

    // One write-back of the buckets modified since the previous one.  The
    // plaintext is moved into the job, so the job is immutable except for ct
    // (filled by encryptJob) and the done flag.
    struct FlushJob {
        struct Ent { uint32_t b, s, key, leaf; std::string val; };
        std::vector<Ent> ents;                        // real slots of the written buckets
        std::vector<std::string> ct;                  // their new ciphertexts (encryptJob)
        std::unordered_map<uint64_t, uint32_t> at;    // bucket*slots+slot -> ents index
        std::vector<uint32_t> buckets;
        uint64_t dummy_slots = 0;                     // encrypted too (cost), not kept (remote: sent, then dropped)
        std::mutex m;
        std::condition_variable cv;
        bool done = false;
        void markDone() { { std::lock_guard<std::mutex> g(m); done = true; } cv.notify_all(); }
        void wait() { std::unique_lock<std::mutex> g(m); cv.wait(g, [&] { return done; }); }
        bool isDone() { std::lock_guard<std::mutex> g(m); return done; }
    };

    explicit RingCore(const Config& c);
    void bulkLoad(const std::vector<std::pair<uint32_t, std::string>>& records);
    // One batch; requests are applied in order (a later request on the same
    // key sees the earlier one's effect), as sequential accesses would.
    std::vector<Res> access(const std::vector<Req>& reqs);
    // (11/05/26) two-phase growth (proof Def. 8.3, BRO grow): append one leaf level.
    // Drains every pending write-back, extends each leaf label by one fresh uniform
    // bit (heap numbering: old buckets keep their index), writes the new level once
    // with dummy slots, doubles the capacity and restarts the settling order.
    // In-process storage only (remote = null).
    void grow();
    // n settling EvictPaths along rev_D(settle_g), rev_D(settle_g+1), ... (one read round).
    void settle(uint32_t n);
    uint64_t settled() const { return settle_g_; }
    // (11/05/26) baselines' repartitioning: drain, read every slot, return all records
    std::vector<std::pair<uint32_t, std::string>> exportAll();
    void flush();                          // write back every modified bucket (last version), synchronously
    // Asynchronous write-back (10/25/26): beginFlush() snapshots the modified
    // buckets (foreground, fast) and returns the job (nullptr if nothing to
    // write); encryptJob() encrypts it - on any thread, concurrently with
    // access(); the foreground installs the ciphertexts at the next access(),
    // beginFlush() or waitFlush().  Until then the job's buckets are read
    // locally from the job (as Obladi serves buffered buckets locally).  At
    // most one job is outstanding: beginFlush() waits for the previous one.
    std::shared_ptr<FlushJob> beginFlush();
    void encryptJob(FlushJob& j, DxThreadPool& pool) const;
    void waitFlush();

    bool     contains(uint32_t key) const { return pos_.count(key) != 0; }
    uint64_t size() const { return pos_.size(); }
    bool     peek(uint32_t key, std::string& val) const;
    size_t   stashSize() const { return stash_.size(); }
    size_t   pendingBuckets() const { return dirty_.size(); }
    const Counters& counters() const { return ct_; }
    uint32_t leaves() const { return leaves_; }
    uint32_t levels() const { return D_ + 1; }
    uint64_t buckets() const { return bk_.size(); }
    uint64_t slotBytes() const;
    const Config& config() const { return cfg_; }

private:
    struct Src { std::string data; bool is_ct = false; };
    struct Bucket {
        std::vector<uint32_t>    id;      // Z+S: block key or kEmpty
        std::vector<uint8_t>     valid;   // not read since the last write-back
        std::vector<uint8_t>     pend;    // 1: content in inflight_ (written back, not flushed); 2: in job_ (flushing)
        std::vector<std::unique_ptr<std::string>> ct;   // materialised ciphertexts of real slots (null = none; 8 B per slot)
        uint32_t count = 0;
    };
    Config cfg_;
    uint32_t Z_, S_, A_, slots_, D_ = 0, leaves_ = 0;
    std::vector<Bucket> bk_;
    std::vector<uint8_t> is_dirty_;    // 0 clean, 1 written back (buffered), 2 being flushed
    std::shared_ptr<FlushJob> job_;     // outstanding asynchronous write-back
    std::vector<uint32_t> dirty_;
    std::unordered_map<uint32_t, uint32_t> pos_;   // key -> leaf
    std::unordered_map<uint32_t, uint64_t> loc_;   // key -> bucket*slots+slot (absent = stash)
    std::unordered_map<uint32_t, Src> stash_, inflight_;
    // (11/05/26) deferred materialization (proof Lemma 9.2): a READ / EXTRACT planned while its block's
    // content is still ciphertext (or not yet fetched) waits for it; a WRITE / EXTRACT that detaches such a
    // block moves the pending content to an orphan that only serves the earlier answers.
    struct Orphan { Src src; std::vector<size_t> ans; };
    std::unordered_map<uint32_t, Orphan> orphan_;
    std::unordered_map<uint32_t, std::vector<size_t>> pend_ans_;
    std::string aes_key_;
    std::mt19937_64 rng_;
    uint64_t evict_g_ = 0;
    uint64_t settle_g_ = 0;              // (11/05/26) next index of the settling order
    Counters ct_;

    uint32_t node(uint32_t leaf, uint32_t k) const { return ((1u << k) - 1) + (leaf >> (D_ - k)); }
    uint32_t randLeaf() { return uint32_t(rng_() % leaves_); }
    void par(size_t n, const std::function<void(size_t)>& f);
    std::string enc(uint32_t key, uint32_t leaf, const std::string& v) const;
    std::string dec(const std::string& c) const;
    Src  takeSlot(uint32_t b, uint32_t s);
    void markDirty(uint32_t b);
    void writeBucket(uint32_t b, const std::vector<uint32_t>& keys);
    void takeReals(uint32_t b);
    void readPath(uint32_t leaf, uint32_t target, bool has_target);
    void evictPath(uint32_t leaf);
    void decryptPending();
    Src* find(uint32_t key);
    void installJob(bool wait);
    // remote storage: the physical slot reads of the current batch
    std::vector<std::pair<uint64_t, uint32_t>> fetch_;   // (loc, key or kEmpty for a dummy)
    void fetchDummy(uint32_t b, uint32_t avoid_count);
    void fetchRemote();
    void sendJob(FlushJob& j, DxThreadPool& pool) const;
};

#endif // DEFLEX_RING_CORE_H
