//
// Query_Proxy.h
//
// DeFlex query proxy, aligned with the proof draft (v8.3).
//
// Per-epoch pipeline (runEpoch does all of it):
//   1. sweep   = nextSweepItems()                 Def 3.7: b snapshot items per
//                                                 sweeping VRO, secret order
//   2. probes  = buildResolveList(node, sweep)     A8: fixed length L_q, keys of
//                                                 client queries + sweep tags,
//                                                 padded with DUMMY probes
//   3. merged  = probePositions(probes)            broadcast to ALL shards
//   4. dedup   = dedupVersionChains(...)           value semantics (unchanged)
//   5. plan    = planEpoch(...)                    ONE access slot per client
//                                                 query and per sweep item; each
//                                                 slot = sibling-cover pair
//                                                 (Def 3.1) + Root transition
//   6. results = dispatchBatches(buildAccessBatches(plan))
//   7. applyEpochResults(...)                      fill QP stash values, apply
//                                                 final values / deletes
//   8. every W epochs: planEviction() + dispatch   Def 3.9: VRO-local eviction,
//      + finishEviction()                          B_t(V) slots per shard of V;
//                                                 merges at this boundary (D3)
//   9. ensureProvisioned()                         D1: counter-driven activation
//                                                 of ONE IOO = TWO shards, built
//                                                 synchronously by the registered
//                                                 provisioner (must be idempotent)
//  10. checkpoint -> COMMITTED -> EPOCH_COMMIT     durability point
//
// Atomic epochs and recovery - a FAILURE-RECOVERY PROTOTYPE, not durable
// distributed transactions (the SP undo logs are in memory, so an SP crash is
// not survivable; QP crashes and network failures are):
//   Every SP mutation is tagged with the epoch number E and undo-logged on the
//   SP.  At the end of E the QP writes an encrypted checkpoint (atomic rename +
//   fsync) - the DURABILITY POINT - and only then reports the epoch's txns as
//   COMMITTED and broadcasts EPOCH_COMMIT(E).  Before executing E it writes an
//   encrypted INTENT record (the EpochNode).  Any failure inside E sets
//   recovery_required: runEpoch() refuses to run until recover() has
//   (1) reloaded the checkpoint (state at end of E-1, including RNG states),
//   (2) made EVERY shard ROLLBACK to E-1 (all must ack, otherwise it stays in
//       recovery), and (3) replayed E from the intent record.  Because the RNG
//   states are restored, the replay's QP<->SP messages are identical to a
//   failure-free run of E.  NOT covered by the privacy theorem (proof Remark
//   "failure model"): the failure position (the failed attempt is a prefix of
//   the same trace) and the rollback's SP<->storage traffic, which depends on
//   the private undo records.  The theorem covers failure-free execution only.
//
// Transaction states: RECEIVED (complete, admitted) -> VALIDATED (passed the
// version-chain validation) -> EXECUTED (applied in QP stash / shards) ->
// COMMITTED (checkpoint durable).  ABORTED for incomplete txns, txns with
// DELETE in strict mode, txns on the reserved key, and validation aborts.
// Without a checkpoint path there is no durability point: txns stay EXECUTED.
//
// Formal scope (proof v8.5):
//   * Implemented: the OBSERVABLE-sweep baseline (Thm 7.1, eps*).  The hidden
//     eviction-embedded sweep (Sec. 8, eps_hid) is NOT implemented.
//   * Formally supported client ops: READ, UPDATE, INSERT.  DELETE is a future
//     extension (DeFlexParams::allow_delete, off by default).
//   * Slot rule: EVERY received query of EVERY txn consumes exactly one access
//     slot (INSERT = placement + one covered access).  Non-committing txns run
//     as touch-only slots.  Placement (P1) and the VRO of dummy slots for
//     non-existent keys are drawn from a separate RNG stream = pi.
//   * Count-level observation is a post-processing of the sibling-pair trace
//     (proof Lemma 7.5).  Full physical-trace privacy additionally needs (M5):
//     RingORAM-level trace equivalence of real and dummy ops, to be measured
//     with tools/trace_equivalence.
//
// Removed (and why):
//   * shard-level exponential mechanism on SP-reported occupancy (Remark 3.5);
//   * capacity fallback / overflow spill (failure event E_cap instead);
//   * binary-decomposition VRO regrouping every epoch (instant merges with no
//     sweep broke the bounded-staleness invariant, Lemma 5.12);
//   * direct DELETE(old)+INSERT(new) moves and the cross-epoch buffer: writing
//     straight to the destination shard reveals the post-remap position
//     (Remark 3.11).  Records now go through the QP stash and VRO-local eviction;
//   * global padding of every shard's batch to the max size (its size is a
//     function of the private per-shard load);
//   * skipping the ORAM for buffered / repeated objects: every client query
//     consumes exactly one access slot, so per-VRO slot counts do not reveal
//     repeats.
//

#ifndef QUERY_PROXY_H
#define QUERY_PROXY_H

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <random>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include "Proxy_Protocol.h"
#include "Relocation.h"

// --- Transaction model (unchanged) -------------------------------------------
enum class QueryOp : uint8_t { READ = 0, UPDATE = 1, INSERT = 2, DELETE = 3 };

struct Query {
    uint32_t    obj_key  = 0;
    QueryOp     op       = QueryOp::READ;
    std::string val;
    bool        received = false;
    bool        last_one = false;
};

struct Txn {
    uint32_t           client_id = 0;
    uint32_t           txn_id    = 0;
    uint64_t           timestamp = 0;
    std::vector<Query> queries;
};

enum class TxnStatus : uint8_t {
    UNKNOWN = 0, RECEIVED = 1, VALIDATED = 2, EXECUTED = 3, COMMITTED = 4, ABORTED = 5 };

struct EpochNode {
    uint64_t          epoch_id = 0;
    std::vector<Txn>  txns;
};

// --- Batches -------------------------------------------------------------------
struct BatchedQuery {
    uint32_t    obj_key  = 0;
    WireOpCode  op       = WireOpCode::EXTRACT;
    std::string val;
    bool        is_dummy = false;
    uint64_t    tag      = 0;
};

struct ShardBatch {
    uint32_t                  shard_id = 0;
    std::vector<BatchedQuery> queries;
};

// --- QP stash entry -------------------------------------------------------------
// A record that has been accessed (extracted from its shard) or inserted and is
// waiting for eviction.  logical_shard is its CURRENT logical position (after
// all Root transitions so far); eviction writes it there.
struct StashEntry {
    uint32_t    key           = 0;
    uint64_t    tag           = 0;
    std::string val;
    uint32_t    logical_shard = 0;
    bool        val_known     = false;   // false until the EXTRACT reply arrives
    bool        in_flight     = false;   // part of an eviction not yet confirmed
};

namespace emp { class NetIO; }

// Transport to the server proxies (sealed payloads).  The default is the emp
// NetIO links; tests plug in an in-process transport with failure injection.
class ShardTransport {
public:
    virtual ~ShardTransport() = default;
    virtual void    send(uint32_t shard, ProxyOp op, const std::string& sealed) = 0;
    virtual ProxyOp recv(uint32_t shard, std::string& sealed) = 0;
    virtual std::vector<uint32_t> shards() const = 0;   // every reachable shard
};

struct InitialPlacement { uint32_t key = 0; uint32_t shard = 0; uint64_t tag = 0; };

struct ServerProxyLink {
    uint32_t     server_id = 0;
    std::string  host;
    int          port = 0;
    emp::NetIO*  netio = nullptr;
};

class QueryProxy {
public:
    QueryProxy() = default;
    ~QueryProxy();

    // -- Configuration / bootstrap --------------------------------------------
    // Must be called before anything else.  Validates the proof's parameter
    // assumptions (A5, A6, A8 R2).
    void configure(const DeFlexParams& params, uint64_t seed);

    // Shared AES-256-GCM key (same on every server proxy).  Required before any
    // network call; also seals the checkpoint and intent files.
    void setChannelKey(const ChannelKey& key) { key_ = key; has_key_ = true; }

    // Durability: checkpoint file path (intent file = path + ".intent").
    // Without it there is no durability point and no recovery.
    void setCheckpointPath(const std::string& path) { checkpoint_path_ = path; }

    // Optional custom transport (non-owning); default = emp NetIO links.
    void setTransport(ShardTransport* t) { custom_transport_ = t; }

    // Builds TWO new shards synchronously: create the RingORAMs + ServerProxies,
    // call addServerProxy() for both and connectToServerProxies(), then return.
    // The query proxy then calls activateIoo() itself.
    using IooProvisioner = std::function<void(uint32_t shard_a, uint32_t shard_b)>;
    void setIooProvisioner(IooProvisioner p) { provisioner_ = std::move(p); }

    // Initial shards (even count).  Initial data must be placed uniformly at
    // random within each initial VRO for the "no initial sweep" shortcut.
    void bootstrapShards(const std::vector<uint32_t>& shard_ids);

    // Initial data, preferred path: the QP decides the layout with the same
    // two-stage rule as inserts (so uniformity within each VRO holds by
    // construction).  Load each record on its shard, then installInitialLayout()
    // sends the handle tags.
    std::vector<InitialPlacement> planInitialLayout(const std::vector<uint32_t>& keys);
    void installInitialLayout(const std::vector<InitialPlacement>& layout);

    // Alternative for data that is ALREADY loaded: (key, shard).  Uniformity
    // within each VRO is then a caller precondition; uniformLooking() is only
    // a sanity check (per-shard counts within a 6-sigma binomial band).
    std::unordered_map<uint32_t, std::vector<std::pair<uint32_t, uint64_t>>>
    assignBootstrapTags(const std::vector<std::pair<uint32_t, uint32_t>>& key_shard);
    void bootstrapRecords(const std::vector<std::pair<uint32_t, uint32_t>>& key_shard);
    static bool uniformLooking(const VroManager& vros,
                               const std::vector<std::pair<uint32_t, uint32_t>>& key_shard);

    // After bootstrap: provision headroom and write the first checkpoint.
    void finishBootstrap();

    // -- Step 1: client collection + completeness (unchanged) -----------------
    void submitTxn(const Txn& t);
    static bool isComplete(const Txn& t);
    TxnStatus statusOf(uint32_t client_id, uint32_t txn_id) const;
    uint64_t sealEpoch();
    bool popEpoch(EpochNode& out);
    uint64_t runOneInterval(uint64_t interval_ms);

    // -- Server-proxy links ----------------------------------------------------
    void addServerProxy(uint32_t server_id, const std::string& host, int port);
    void connectToServerProxies();

    // -- Resolve (A8) -----------------------------------------------------------
    std::vector<SweepItem> nextSweepItems() { return vros_.nextSweepItems(); }
    std::vector<ObjectProbe> buildResolveList(const EpochNode& node,
                                              const std::vector<SweepItem>& sweep);

    struct MergedProbeResult {
        std::vector<ObjectProbe> resolved;                       // same order as probes
        std::unordered_map<uint32_t, uint32_t> shard_capacity;   // remaining (E_cap check only)
        std::unordered_map<uint32_t, bool>     shard_is_ringoram;
    };
    // Pure merge of all shards' replies (unit-testable).
    static MergedProbeResult mergeProbeReplies(
        const std::vector<ObjectProbe>& probes,
        const std::vector<std::pair<ProbeReplyHeader, std::vector<ObjectProbe>>>& replies);
    // Networked: broadcast to EVERY shard, merge, record remaining capacities.
    MergedProbeResult probePositions(const std::vector<ObjectProbe>& probes, int pace_round = -1);
    void noteShardRemaining(const MergedProbeResult& merged);

    // initial_exists for dedup: key is in the QP stash or found on a shard.
    std::unordered_map<uint32_t, bool> initialExists(const EpochNode& node,
                                                     const MergedProbeResult& merged) const;

    // -- Step 8: version-chain dedup (raw queries -> deduped queries) --------
    // Runs BEFORE planEpoch.  Defines VALUE semantics only; the physical access
    // pattern is decided by planEpoch (one slot per query).  For each object, orders the epoch's operations
    // on it by (timestamp, in-txn order) into a version chain, then dedups:
    //
    //   * Keep the FIRST READ (reads the pre-epoch value; must hit the ORAM).
    //   * Keep the LAST UPDATE (the final written value; must hit the ORAM).
    //   * A middle READ is a SNAPSHOT read: it reads the latest write BEFORE its
    //     own timestamp.
    //       - if that latest write is an in-epoch middle UPDATE, the read is
    //         served from the value buffer (NOT sent to the ORAM), and that
    //         UPDATE's value is stored in the buffer for it;
    //       - if there is no earlier write, the read sees the pre-epoch value,
    //         same as the first READ -> it is coalesced (NOT sent to the ORAM).
    //   * Middle UPDATEs are dropped from what hits the ORAM (overwritten by the
    //     last UPDATE); their value only survives in the buffer if a later read
    //     needs it.
    //   * INSERT / DELETE are kept as-is (an object's chain normally starts with
    //     INSERT or has a terminal DELETE; those are not coalesced away).
    //
    // Output:
    //   deduped   : the reduced operation set that must actually hit the ORAM,
    //               one EpochNode (single synthetic txn per surviving op is not
    //               needed — we keep the surviving ops flat, tagged with their
    //               original client/txn so status + results still route back).
    //   val_buffer: obj_key -> (reader timestamp -> value) for reads served
    //               locally from an in-epoch write (buildBatches / result
    //               assembly uses this to answer those reads without an ORAM op).
    // A locally-served read (not sent to the ORAM).  Identity is the STABLE
    // (client_id, txn_id, query_idx) triple — a reader timestamp alone is NOT
    // unique (a txn may read the same object twice at the same timestamp).
    //   use_first_oram_read == true  : this read sees the pre-epoch value; its
    //                                  result is the first ORAM read's result
    //                                  (val is empty here, filled at assembly).
    //   use_first_oram_read == false : this read is a snapshot of an in-epoch
    //                                  write; `val` holds that value directly.
    struct ReadResultRef {
        uint32_t    client_id = 0;
        uint32_t    txn_id    = 0;
        uint32_t    query_idx = 0;   // index within its txn
        uint32_t    obj_key   = 0;
        std::string val;
        bool        use_first_oram_read = false;
        bool        not_found = false;   // true = object was DELETED by THIS txn
                                         // earlier (read-your-own-delete) -> the
                                         // read returns NOT_FOUND (not an abort).
    };

    // Effective final state of an object after this epoch (drives relocation):
    //   EXISTS          : existed and still exists (update-in-place or read-only)
    //   RECREATED       : now exists as a NEW incarnation (fresh placement)
    //   TERMINAL_DELETE : existed at epoch start, now deleted (physical DELETE)
    //   ABSENT          : never existed and ends absent (no physical op / no-op,
    //                     e.g. INSERT-then-DELETE or DELETE of an absent object)
    enum class ObjFinalState : uint8_t {
        EXISTS = 0, RECREATED = 1, TERMINAL_DELETE = 2, ABSENT = 3 };

    struct DedupResult {
        // Surviving ops that must hit the ORAM.  They are placed back into
        // COPIES of their ORIGINAL txns (keeping client_id/txn_id/timestamp),
        // with each txn's queries restored to program order (by query_idx), so
        // statusOf() still returns COMMITTED and results route back.  A txn
        // whose every op was deduped away simply has no surviving ops.
        EpochNode oram_ops;
        // Reads answered locally (NOT in oram_ops).  See ReadResultRef.
        std::vector<ReadResultRef> served_reads;
        // Txns that must ABORT because they read a DELETED (not-yet-recreated)
        // object.  Caller marks these ABORTED in client_status_.
        std::vector<std::pair<uint32_t,uint32_t>> aborted;   // (client_id, txn_id)
        // Per-object effective final state (drives relocation).  This is the
        // VALIDATION-SURVIVING object universe: only objects touched by a valid
        // (non-aborted) txn appear.  A key absent from this map has no surviving
        // valid txn and must be SKIPPED by relocation (not defaulted to EXISTS).
        //   EXISTS          -> normal relocation (existing or new by `found`)
        //   RECREATED       -> treat as a NEW object (fresh placement)
        //   TERMINAL_DELETE -> do NOT relocate; occupancy -1 on its shard
        //   ABSENT          -> no relocation, no placement, no occupancy change
        std::unordered_map<uint32_t, ObjFinalState> final_state;
    };
    // initial_exists: obj_key -> did the object exist at epoch start (from the
    //   probe round's `found`).  Needed to decide PHYSICAL effect of DELETE:
    //   deleting an object that never existed (ABSENT) is a no-op; only an
    //   object that existed (or was recreated over an existing one) needs a
    //   physical DELETE.  Keys absent from the map default to "did not exist".
    DedupResult dedupVersionChains(
        const EpochNode& node,
        const std::unordered_map<uint32_t,bool>& initial_exists) const;

    // Admission status of a txn (RECEIVED or ABORTED), as set by submitTxn.
    TxnStatus admissionStatus(const Txn& t) const;
    // RECEIVED -> VALIDATED, or ABORTED for validation aborts.
    void markValidation(const EpochNode& node, const DedupResult& dedup);

    // -- Access planning (Defs 3.1, 3.2, 3.4, 3.7) -------------------------------
    struct EpochPlan {
        uint64_t epoch_id = 0;
        std::vector<std::pair<uint32_t, BatchedQuery>> ops;      // (shard, op), slot order
        // cost accounting (by purpose)
        uint64_t slots_workload_real = 0;    // received query on an existing record
        uint64_t slots_insert = 0;           // query that creates a record (placement + access)
        uint64_t slots_workload_dummy = 0;   // absent key / touch-only create -> dummy access
        uint64_t slots_sweep_record = 0;     // sweep item that is a record handle
        uint64_t slots_sweep_padding = 0;    // sweep padding (or handle already gone)
        std::unordered_map<uint32_t, uint64_t> slots_per_vro;    // this epoch's slots
        uint64_t num_access_slots = 0;
        std::set<uint32_t> accessed_keys;
        std::set<uint32_t> created_keys;
        std::unordered_map<uint32_t, std::string> pre_stash_values;
        // (v8.9 Def 3.17) records read/updated IN PLACE this epoch: tag -> key
        std::unordered_map<uint64_t, uint32_t> retained;
    };
    // Mutates QP state (stash, VRO counters, rng).  Every query of every
    // COMPLETE txn consumes exactly one access slot (validation-aborted txns
    // included, executed as touch-only accesses); every sweep item consumes one.
    EpochPlan planEpoch(const EpochNode& node, const MergedProbeResult& merged,
                        const DedupResult& dedup, const std::vector<SweepItem>& sweep);

    // Group the plan's ops by shard (only contacted shards), shuffled per shard.
    std::vector<ShardBatch> buildAccessBatches(const EpochPlan& plan);

    // Send batches tagged with epoch number `epoch`, collect replies.
    std::unordered_map<uint32_t, std::vector<WireResult>>
    dispatchBatches(const std::vector<ShardBatch>& batches, uint64_t epoch, int pace_round = -1);
    // Number of the epoch the next runEpoch()/planEpoch() executes.
    uint64_t currentEpochNumber() const { return epochs_done_ + 1; }

    // Fill stash values from EXTRACT replies, apply final values/deletes from
    // dedup.  Returns pre-epoch values of the keys accessed this epoch (for
    // answering reads).  Advances the epoch counter.
    std::unordered_map<uint32_t, std::string> applyEpochResults(
        const EpochPlan& plan, const DedupResult& dedup,
        const std::unordered_map<uint32_t, std::vector<WireResult>>& results);

    // -- VRO-local eviction (Def 3.9), two-phase ---------------------------------
    // planEviction() builds B_t(V) slots on every shard of V and marks the real
    // writes in_flight WITHOUT removing them from the stash.  After every batch
    // is confirmed, commitEviction() removes them; on any failure,
    // abortEviction() clears in_flight and keeps them (no record is lost; the
    // shards may hold partial copies -> treat as a system abort + reconcile).
    bool evictionPending() const { return eviction_pending_; }

    // -- Cost accounting (DeFlex level; ORAM-level cost = SP ops x RingORAM
    //    slot I/O per access, measured separately).  Counted only for epochs
    //    that completed; a failed attempt is not counted, its replay is.
    struct CostStats {
        uint64_t epochs = 0;
        uint64_t slots_workload_real = 0, slots_insert = 0, slots_workload_dummy = 0;
        uint64_t slots_sweep_record = 0, slots_sweep_padding = 0;
        uint64_t evict_writes_real = 0, evict_writes_dummy = 0, evictions = 0;
        uint64_t sp_ops = 0;                 // = 2*access slots + eviction writes; each = 2 RingORAM accesses
        uint64_t resolve_bytes = 0, access_bytes = 0, evict_bytes = 0;   // sealed QP->SP bytes
        uint64_t merges = 0, ioo_activations = 0;
        uint64_t retains = 0;                // (v8.9) accesses served in place (RETAIN)
        // (10/29/26) write breakdown: access-round SP ops that carry a real record
        // (EXTRACT / RETAIN of a record on that shard) vs dummy ones (cover shard,
        // record already in the QP stash, absent key, sweep padding).  Sum = 2*slots.
        uint64_t access_ops_real = 0, access_ops_dummy = 0;
        // (11/05/26) two-phase growth
        uint64_t grow_starts = 0, grow_releases = 0, settle_evictions = 0, grow_catchups = 0;
    };
    const CostStats& costStats() const { return cost_; }
    // Wall time (ms) of each phase of the LAST runEpoch (profiling only).
    struct PhaseTimes {
        double provision = 0, resolve_build = 0, resolve_seal = 0, resolve_round = 0, dedup = 0,
               plan = 0, batch_build_seal = 0, access_round = 0, apply = 0,
               evict_plan = 0, evict_round = 0, evict_finish = 0, total = 0;
        uint64_t stash_size = 0, probes = 0, plan_ops = 0;
    };
    const PhaseTimes& lastPhaseTimes() const { return phase_; }
    // Pacing (M6): number of send rounds released after their deadline.
    uint64_t paceMisses() const { return pace_misses_; }
    void resetCostStats() { cost_ = CostStats(); }
    std::vector<ShardBatch> planEviction();
    void                    commitEviction();
    void                    abortEviction();
    std::vector<uint32_t>   finishEviction();    // reset n_{V,t}; merges (D3)

    // -- IOO activation (D1) ------------------------------------------------------
    IooProvisionDecision planIooForNextEpoch() const;
    void activateIoo(uint32_t shard_a, uint32_t shard_b);
    // Activate IOOs (via the provisioner) until headroom >= q_max.  Throws if
    // activation is needed but no provisioner is registered.  Returns the
    // number of IOOs activated.
    uint32_t ensureProvisioned();

    // -- Two-phase growth (11/05/26; proof (D0) and the growth step) -------------
    // g_t, whether a step is settling, C_t (released) and the physical shard capacity.
    uint32_t growStep() const { return grow_g_; }
    bool     growing() const { return growing_; }
    uint64_t settleLeft() const { return settle_left_; }
    uint32_t currentCapacity() const { return params_.shard_capacity; }
    uint32_t physicalCapacity() const { return growing_ ? 2 * params_.shard_capacity : params_.shard_capacity; }

    // -- One full epoch -------------------------------------------------------------
    struct EpochOutcome {
        uint64_t epoch_number = 0;
        DedupResult dedup;
        std::unordered_map<uint32_t, std::string> pre_epoch_values;
        bool evicted = false;
        std::vector<uint32_t> merged_vros;
        uint32_t iooActivated = 0;
        bool durable = false;            // checkpoint written -> txns COMMITTED
    };
    // Throws if recovery is required.  Any failure inside sets it.
    EpochOutcome runEpoch(const EpochNode& node);

    // -- Recovery ---------------------------------------------------------------
    bool recoveryRequired() const { return recovery_required_; }
    // Reload checkpoint, roll every shard back, replay the interrupted epoch if
    // an intent record exists.  Returns true if an epoch was replayed (its
    // outcome in *replayed when non-null).  Throws (staying in recovery) if
    // some shard cannot be rolled back.
    bool recover(EpochOutcome* replayed = nullptr);
    void saveCheckpoint() const;
    void loadCheckpoint();

    // -- Inspection ---------------------------------------------------------------
    const std::unordered_map<uint32_t, StashEntry>& stash() const { return stash_; }
    const VroManager& vros() const { return vros_; }
    uint64_t epochsDone() const { return epochs_done_; }
    // (10/28/26) eps sensitivity: Root remaps done / remaps that kept the shard,
    // per-shard occupancy (C - remaining usable slots, from SP reports + evictions).
    uint64_t remapCount() const { return remap_n_; }
    uint64_t remapStayCount() const { return remap_stay_; }
    struct Occupancy { uint32_t max_used = 0; double mean_used = 0; uint32_t min_remaining = UINT32_MAX; size_t shards = 0; };
    Occupancy occupancy() const;
    double meanVroShards() const;

private:
    CostStats cost_;
    uint64_t  remap_n_ = 0, remap_stay_ = 0;
    PhaseTimes phase_;
    std::chrono::steady_clock::time_point pace_start_{};
    uint64_t  pace_misses_ = 0;
    void paceRound(int k);
    uint64_t  last_bytes_ = 0;               // sealed bytes of the last probe / dispatch call
    uint64_t  last_evict_real_ = 0, last_evict_dummy_ = 0;
    void exchangeWithServerProxy(ServerProxyLink& link,
                                 const std::vector<ObjectProbe>& probes,
                                 ProbeReplyHeader& out_header,
                                 std::vector<ObjectProbe>& out_probes);
    ServerProxyLink* linkFor(uint32_t server_id);
    void eraseStash(uint32_t key);
    void requireKey() const;
    ShardTransport& transport();
    void broadcastControl(ProxyOp op, ProxyOp expect, uint64_t epoch, bool must_reach_all,
                          int pace_round = -1, const std::string& extra = std::string());
    void startGrowth();
    void settleRound(uint32_t n);
    void releaseGrowth();
    void sendTagAssignPadded(
        const std::unordered_map<uint32_t, std::vector<std::pair<uint32_t, uint64_t>>>& per_shard);
    void setStatus(const Txn& t, TxnStatus from, TxnStatus to);
    void writeIntent(const EpochNode& node) const;
    bool readIntent(EpochNode& node) const;
    void removeIntent() const;
    bool touchOnly(const Txn& txn,
                   const std::set<std::pair<uint32_t, uint32_t>>& vaborted) const;

    // Epoch FIFO / client status (unchanged)
    mutable std::mutex       queue_mu_;
    std::vector<Txn>         staging_;
    std::queue<EpochNode>    fifo_;
    uint64_t                 next_epoch_id_ = 0;
    std::unordered_map<uint32_t, std::unordered_map<uint32_t, TxnStatus>> client_status_;

    std::unordered_map<uint32_t, ServerProxyLink> links_;

    // DeFlex state
    DeFlexParams params_;
    bool         configured_ = false;
    VroManager   vros_;
    std::mt19937_64 rng_;      // position / cover / remap / shuffle randomness
    std::mt19937_64 pi_rng_;   // placement randomness pi (P1, dummy-slot VROs)
    std::unordered_map<uint32_t, StashEntry> stash_;       // QP global stash
    std::unordered_map<uint64_t, uint32_t>   stash_tag_;   // tag -> key (stash)
    std::unordered_map<uint32_t, uint32_t>   remaining_;   // shard -> remaining slots
    uint64_t epochs_done_ = 0;
    bool     eviction_pending_ = false;
    ChannelKey key_{};
    bool       has_key_ = false;
    IooProvisioner provisioner_;
    std::string    checkpoint_path_;
    bool           recovery_required_ = false;
    ShardTransport* custom_transport_ = nullptr;
    std::unique_ptr<ShardTransport> net_transport_;
    std::vector<uint32_t> evict_keys_;                    // in-flight eviction writes
    std::unordered_map<uint32_t, uint32_t> evict_real_;   // shard -> real writes in flight
    // (11/05/26) two-phase growth state (public)
    uint32_t grow_g_ = 0;
    bool     growing_ = false;
    uint64_t settle_left_ = 0;
};

#endif // QUERY_PROXY_H
