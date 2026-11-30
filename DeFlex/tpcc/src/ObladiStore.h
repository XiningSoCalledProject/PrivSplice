#pragma once
// ============================================================================
// ObladiStore — the Obladi baseline under the SAME TPC-C engine, scheduling
// and driver as DeFlex (10/25/26).  Only the storage below executeOramOps
// differs: one batched Ring ORAM, as in Obladi (OSDI'18) and in Snoopy's
// Obladi baseline (snoopy/scripts/obladi/config/batch-500.json):
//
//   oram_z = 100, oram_s = 196, oram_a = 168, oram_encrypt_blocks = true,
//   oram_pad_batches = true, oram_write_without_read = false,
//   backing_store_type = oram_par_server (one ORAM, parallel server work)
//
// The ORAM is pathoram/RingCore (shared with DeFlex's Ring ORAM shards, so
// both systems run the same ORAM code): Ring ORAM (Ren et al.) batched as in
// Obladi - one read round per batch (paths, early reshuffles, evictions every
// A accesses), physical writes buffered and flushed ONCE per engine epoch
// (only the last version of each modified bucket; buffered buckets are read
// locally), metadata / position map / stash in trusted proxy memory.  See
// RingCore.h.  calls_per_epoch = R + 1 (engine epoch = R read sub-epochs +
// the write batch): the store flushes after every (R+1)-th call.
//
// Semantics = DeFlexStore::execute: READ of an unknown row -> "", UPDATE of
// an unknown row fails the call, INSERT of an existing row = UPDATE, values
// are the raw tuple ('\0' padding cut).  Network: same env variables.
// ============================================================================
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "MultiRingORAM_Servers.h"
#include "ObjectKey.h"

struct ObladiStoreConfig {
    uint32_t Z = 100, S = 196, A = 168;
    uint64_t max_blocks = 0;          // 0 = rows at load + extra_blocks
    uint64_t extra_blocks = 1000000;  // room for rows inserted during the run
    uint32_t record_bytes = 0;        // fixed value size (required)
    uint64_t seed = 42;
    unsigned threads = 0;             // crypto threads (0 = whole pool)
    bool     skip_empty = true;       // a call with no real op sends nothing (as DeFlexStore)
    uint32_t calls_per_epoch = 0;     // flush after every n-th call (R+1); 0 = after every call
    bool     async_flush = false;     // encrypt the epoch's write-back in the background (RingCore::beginFlush)
    // Multi-machine (10/25/26): "host:port" of obladi_storage_server.  Empty =
    // the ORAM slots stay in this process (network emulated by rtt_ms/bw_mbps).
    std::string storage;
    double   rtt_ms = 0, bw_mbps = 0;
    bool     charge_write_rtt = true, count_write_bytes = true;
    void netFromEnv();
};

struct ObladiStats {
    uint64_t calls = 0, failed_calls = 0, skipped_empty = 0;
    uint64_t real_ops = 0, pad_ops = 0, reads = 0, updates = 0, inserts = 0;
    uint64_t accesses = 0, evictions = 0, reshuffles = 0;
    uint64_t slot_reads = 0, slot_writes = 0, decrypts = 0, encrypts = 0;
    uint64_t storage_rounds = 0, bytes = 0, peak_stash = 0;
    double   net_ms = 0, compute_ms = 0, read_ms = 0, evict_ms = 0;
};

struct ObladiCallProfile {
    uint64_t call = 0;
    bool     write_call = false;
    uint32_t real = 0, padded = 0, evictions = 0, reshuffles = 0;
    double   read_ms = 0;     // the batch: path reads, early reshuffles, evictions (metadata) + decryption
    double   evict_ms = 0;    // epoch write-back (flush): encryption of every modified bucket
    double   net_ms = 0;      // emulated network charged for this call
    double   total_ms = 0;
    uint64_t bytes = 0, rounds = 0, stash = 0;
};

class ObladiStore {
public:
    explicit ObladiStore(const ObladiStoreConfig& cfg);
    ~ObladiStore();

    void load(const std::vector<std::pair<ObjectKey, std::string>>& rows);
    ExecutionResult execute(const std::vector<Operat>& ops, uint32_t batch_size, bool pad_to_batch_size);

    bool peek(const ObjectKey& k, std::string& v) const;
    std::vector<std::pair<ObjectKey, std::string>> dumpAll() const;

    const ObladiStats& stats() const { return st_; }
    const std::vector<ObladiCallProfile>& profile() const { return profile_; }
    const ObladiStoreConfig& config() const { return cfg_; }
    uint32_t leaves() const;
    uint32_t levels() const;
    uint64_t capacity() const;
    uint64_t slotBytes() const;
    std::string describe() const;
    void flush();             // write back now (end of a run)

private:
    struct Impl;
    std::unique_ptr<Impl> im_;
    ObladiStoreConfig cfg_;
    ObladiStats st_;
    std::vector<ObladiCallProfile> profile_;

    std::unordered_map<ObjectKey, uint32_t, ObjectKeyHash> id_of_;
    std::vector<ObjectKey> key_of_;      // id -> ObjectKey (index 0 unused)
    std::vector<char>      exists_;
    uint32_t idFor(const ObjectKey& k, bool create);
};
