#pragma once
// ============================================================================
// DeFlexStore — DeFlex as the storage layer under SidePart's TPC-C engine.
//
// SidePart's engine (EpochRunner / MVTSO, R read sub-epochs + one write batch)
// calls MultiRingORAM_Servers::executeOramOps(ops, batch_size, ...) once per
// read sub-epoch and once for the write batch.  Here every such call is ONE
// DeFlex epoch:
//
//   ops (ObjectKey rows)  --dictionary-->  uint32 DeFlex keys
//   padded with dummy READs of never-used keys to a fixed public size
//   (ceil(n / batch_size) * batch_size, batch_size = bread or bwrite)
//   -> QueryProxy::runEpoch (resolve list L_q, sibling covers, sweep,
//      VRO-local eviction every W epochs, IOO provisioning)
//   -> PathServerProxy + BatchPathORAM per shard (in process; shards run in
//      parallel threads, as separate machines would)
//
// Semantics are those of SidePart's executeOramOps:
//   READ of an unknown row   -> ""         UPDATE of an unknown row -> fails
//   INSERT of an existing row -> UPDATE    values: raw tuple, '\0' padding cut
//
// No synopsis of any kind is used: every row a transaction needs is read
// through DeFlex.
//
// Network (same env variables as SidePart's NetEmu.h, so both systems see the
// same link): the QP and its SPs are the trusted side, the ORAM storage is the
// remote untrusted side.  Per DeFlex epoch the store measures, from the
// BatchPathORAM counters of every shard,
//     rounds = max over shards of (storage read round trips
//                                  + write-back rounds if DEFLEX_NET_WRITE_RTT=1)
//     bytes  = every slot read or written (all shards; eviction included;
//              DEFLEX_NET_COUNT_WRITES=0 counts the slots read only)
// and sleeps  rounds * RTT + bytes*8/BW   (DEPART_NET_SHARED=1: bytes of all
// shards share one NIC; 0: the busiest shard's bytes).  Optional
// DEFLEX_QP_SP_RTT_MS charges the QP<->SP rounds too (probe, access, eviction),
// for a deployment where SPs are not co-located with the QP.
// ============================================================================
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "MultiRingORAM_Servers.h"
#include "ObjectKey.h"

struct DeFlexStoreConfig {
    // DeFlex parameters
    uint32_t C = 65536;            // shard capacity
    double   alpha = 0.4;          // load cap
    uint32_t b = 60;               // sweep items per epoch per sweeping VRO
    uint32_t evict_every = 10;     // W
    double   eta = 0.25;
    uint32_t kappa = 1;
    double   eps_root = 1.0;
    bool     in_place = true;    // (v8.9 Def 3.17) in-place retention; false = v8.8 (always EXTRACT)
    uint32_t max_sweeping = 16;    // L_q = query_slots + b * max_sweeping
    uint32_t query_slots = 0;      // max queries per DeFlex epoch (0 = 2 * max batch)
    uint32_t q_max = 0;            // max inserts per DeFlex epoch (0 = query_slots, capped at alpha*2C)
    uint32_t record_bytes = 0;     // fixed value size (required)
    double   init_fill = 0.8;      // initial load / (alpha*C) per shard
    uint64_t seed = 42;
    // shard ORAM
    uint32_t Z = 4;
    uint32_t leaves_div = 4;       // leaves = C / leaves_div (2C slots at Z=4, div=4)
    unsigned sp_threads = 1;       // BatchPathORAM crypto threads per shard
    uint32_t cache_levels = 0;     // treetop levels kept in SP memory (0 = none; capped at L)
    bool     parallel_shards = true;
    // A call with no real op (an idle read sub-epoch) runs no DeFlex epoch.
    // This is what SidePart reveals with pad_uncontacted_shards = false (a
    // round with no contacted shard sends nothing).  false = every call runs a
    // full padded DeFlex epoch (fixed public schedule).
    bool     skip_empty = true;
    // Merge each write batch into the NEXT call (the next epoch's first read
    // sub-epoch): one DeFlex epoch instead of two.  The write batch is checked
    // and staged in QP (trusted) memory and acknowledged at once; the merged
    // epoch carries the staged writes first, then the reads (padded write part
    // + padded read part, so its size is public); a read of a staged row
    // returns the staged value.  query_slots must cover bread + bwrite.
    bool     merge_writes = false;
    // Shard ORAM (10/25/26).  false = BatchPathORAM (Path ORAM, Z, treetop).
    // true = BatchRingORAM: Ring ORAM with Obladi's batching (pathoram/
    // RingCore, the SAME code as the Obladi baseline): ring_Z/S/A, physical
    // write-back buffered and flushed once per engine epoch (every
    // calls_per_epoch = R+1 calls), buffered buckets read locally.  The
    // DeFlex protocol (QP <-> SP messages, covers, sweep, padding) is unchanged.
    bool     ring_shards = false;
    uint32_t ring_Z = 100, ring_S = 196, ring_A = 168;
    uint32_t calls_per_epoch = 0;   // ring: flush after every n-th call; 0 = after every call
    bool     async_flush = false;   // ring: encrypt the epoch's write-back in the background (RingCore::beginFlush)
    // Multi-machine (10/25/26): "host:port" of each deflex_sp_server.  Empty =
    // every shard in this process.  Shard s lives on node (s-1) mod N; SP and
    // its ORAM storage are on that node; QP <-> SP messages go over real TCP.
    std::vector<std::string> sp_nodes;
    // (11/08/26) placement of shards on SP nodes.  0 = round robin, shard s on node (s-1) mod N.
    // k > 0 = BLOCK placement: shards 1..k on node 0, k+1..2k on node 1, ... (node ((s-1)/k) mod N),
    // so a growing database fills one server and then "activates" the next one.
    uint32_t shards_per_node = 0;
    // (11/08/26) hard shard limit (0 = none): DeFlex refuses an IOO beyond it, DP-ORAM a repartition
    // beyond it; execute() then fails with "CAPACITY_REACHED" and the YCSB driver ends the run.
    uint32_t max_shards = 0;
    // (11/09/26) expected final number of keys (0 = unknown).  The QP's key -> id hash map is sized
    // for it at load, so it never rehashes during the run (a rehash of 12M / 25M / 50M keys stalls
    // one epoch for 1.6 / 3.5 / 7.4 s on c7i.16xlarge).
    uint64_t reserve_keys = 0;
    // (11/05/26) two-phase growth (DeFlexParams::grow_max / alpha_grow / settle_ex).  0 = off.
    uint32_t grow_max = 0;
    double   alpha_grow = 0.0;
    uint32_t settle_ex = 0;
    // (11/06/26) DP-ORAM baseline: at C_max (g = G) stop instead of repartitioning
    // (execute() then fails with "CAPACITY_REACHED" and the driver ends the run).
    bool     stop_at_max = false;
    // network (filled from env by fromEnv())
    double   rtt_ms = 0, bw_mbps = 0, qp_sp_rtt_ms = 0;
    bool     shared_nic = true, charge_write_rtt = true;
    bool     count_write_bytes = true;   // DEFLEX_NET_COUNT_WRITES=0: charge read bytes only
                                         // (SidePart's NetEmu charges the read path only)
    void netFromEnv();
};

struct DeFlexStoreStats {
    uint64_t calls = 0, failed_calls = 0, skipped_empty = 0;
    uint64_t real_ops = 0, pad_ops = 0, reads = 0, updates = 0, inserts = 0;
    uint64_t storage_rounds = 0, qp_sp_rounds = 0, bytes = 0, slot_reads = 0, slot_writes = 0;
    double   net_ms = 0, compute_ms = 0;
    uint64_t peak_qp_stash = 0, peak_shard_stash = 0, evictions = 0;
    uint64_t truncated_values = 0;
};

// One DeFlex epoch (= one executeOramOps call that ran), broken down by phase.
// Times are wall-clock ms; *_sp_max_ms = the slowest shard's handler in that
// round; net_* = emulated network time charged for that round.
// (10/28/26) QP-level counters for the eps_root sensitivity study (cumulative
// since load; take deltas over the measurement window).
struct DeFlexEpsStats {
    uint64_t remaps = 0, remap_stay = 0, retains = 0;
    uint64_t evict_writes_real = 0, evict_writes_dummy = 0, evictions = 0, sp_ops = 0;
    uint64_t access_ops_real = 0, access_ops_dummy = 0, sweep_slots = 0, sweep_records = 0;   // (10/29/26) write breakdown
    uint64_t resolve_bytes = 0, access_bytes = 0, evict_bytes = 0;
    uint32_t occ_max = 0, occ_min_remaining = 0; double occ_mean = 0;
    double   mean_vro_shards = 0;
};

struct DeFlexEpochProfile {
    uint64_t call = 0;            // executeOramOps call number
    bool     write_call = false;  // the write batch (else a read sub-epoch)
    uint32_t real = 0, padded = 0;
    bool     evicted = false;
    size_t   shards = 0;
    double   run_ms = 0;          // QueryProxy::runEpoch, compute only
    double   qp_plan_ms = 0;      // runEpoch minus its communication rounds: QP planning
                                  // (resolve list, dedup, covers, sweep, eviction plan, commit)
    double   resolve_ms = 0, resolve_sp_max_ms = 0;     // QP->SP probe broadcast round
    double   access_ms = 0, access_sp_max_ms = 0;       // access batch round (SP ORAM)
    double   evict_ms = 0, evict_sp_max_ms = 0;         // eviction batch round (SP ORAM)
    double   control_ms = 0;                            // commit / other control rounds
    double   net_access_ms = 0, net_evict_ms = 0, net_other_ms = 0, net_qpsp_ms = 0;
    uint64_t bytes_access = 0, bytes_evict = 0, bytes_other = 0;
    uint64_t storage_rounds_access = 0, storage_rounds_evict = 0;
    double   total_ms = 0;        // whole call, network sleep included
    // QueryProxy::runEpoch phases (QueryProxy::PhaseTimes)
    double   qp_provision = 0, qp_resolve_build = 0, qp_resolve_round = 0, qp_dedup = 0, qp_plan = 0,
             qp_access_round = 0, qp_apply = 0, qp_evict_plan = 0, qp_evict_round = 0, qp_evict_finish = 0;
    uint64_t qp_stash = 0, qp_probes = 0, qp_plan_ops = 0;
    uint32_t contacted = 0;       // (10/27/26) shards that received the access batch (contact-only)
};

class DeFlexStore {
public:
    explicit DeFlexStore(const DeFlexStoreConfig& cfg);
    ~DeFlexStore();

    // Initial database: every row once.  Chooses S0 (power of two) so that the
    // initial load per shard is <= init_fill * alpha * C, plans the layout with
    // the QP and bulk-loads every shard (in parallel).
    void load(const std::vector<std::pair<ObjectKey, std::string>>& rows);

    // The executeOramOps backend.
    ExecutionResult execute(const std::vector<Operat>& ops, uint32_t batch_size, bool pad_to_batch_size);

    // Run the staged write batch on its own (end of a run).  No-op if none.
    ExecutionResult flush();
    size_t pendingWrites() const { return pending_.size(); }

    // Inspection (tests, final checks): current committed value of a row.
    bool peek(const ObjectKey& k, std::string& v) const;
    std::vector<std::pair<ObjectKey, std::string>> dumpAll() const;   // slow: every key

    const DeFlexStoreStats& stats() const { return st_; }
    const std::vector<DeFlexEpochProfile>& profile() const { return profile_; }
    const DeFlexStoreConfig& config() const { return cfg_; }
    uint32_t initialShards() const { return s0_; }
    size_t   shards() const;
    uint64_t deflexEpochs() const;
    uint64_t merges() const;
    uint64_t spOps() const;
    DeFlexEpsStats epsStats() const;
    uint32_t resolveListLen() const { return lq_; }
    uint32_t qMax() const { return qmax_; }
    // (11/05/26) growth state: g_t, settling?, C_t (released), grow starts / releases / catch-ups
    struct GrowthInfo { uint32_t g = 0; bool growing = false; uint32_t C = 0; uint64_t starts = 0, releases = 0, catchups = 0, settle = 0; };
    GrowthInfo growth() const;
    size_t   keys() const { return id_of_.size(); }
    std::string describeNet() const;

private:
    struct Impl;
    std::unique_ptr<Impl> im_;
    DeFlexStoreConfig cfg_;
    DeFlexStoreStats  st_;
    std::vector<DeFlexEpochProfile> profile_;
    struct PendingWrite { uint32_t id; int op; std::string val; };   // op: QueryOp
    std::vector<PendingWrite> pending_;                 // staged write batch (merge_writes)
    std::unordered_map<uint32_t, size_t> pending_idx_;  // id -> index in pending_
    size_t pending_pad_ = 0;                            // padded size of the staged batch
    uint32_t s0_ = 0, lq_ = 0, qmax_ = 0;

    std::unordered_map<ObjectKey, uint32_t, ObjectKeyHash> id_of_;
    std::vector<ObjectKey> key_of_;      // id -> ObjectKey (index 0 unused)
    std::vector<char>      exists_;      // id -> row exists
    uint32_t idFor(const ObjectKey& k, bool create);
};
