//
// Relocation.h
//
// DeFlex placement / relocation / VRO lifecycle, aligned with the proof draft
// (deflex_proof v8.3).  Section numbers below refer to that draft.
//
// What changed vs. the previous version (and why):
//
//   * NEW-OBJECT PLACEMENT is two-stage (Def. 3.4):
//       (P1) the exponential mechanism picks a VRO (not a shard), using ONLY
//            the query proxy's own lineage counters N_V.  Shard-level
//            remaining capacity reported by the server proxies is NOT an input
//            any more: it depends on earlier relocation outcomes (occupancy
//            leakage, Remark 3.5).
//       (P2) the initial shard is uniform over ALL shards of that VRO; the
//            record enters the QP stash and is written by eviction.
//
//   * EXISTING-OBJECT RELOCATION is the Root transition T_V, implemented as
//     "stay with prob. p_V, else uniform over the whole VRO" with
//         p_V = (r - 1) / (r + |V| - 1),   r = exp(eps_root / 2)    (Sec. 2)
//     There is NO capacity fallback / overflow spill any more: a full shard is
//     the failure event E_cap (abort), handled by capacity reservation (Def 3.8).
//
//   * VROs are no longer re-derived each epoch from the binary decomposition
//     of the shard count (which merged VROs instantly, with no sweep).  They
//     have an explicit lifecycle (Def. 3.3, D1-D4):
//       - an IOO activation adds TWO shards as a level-0 VRO;
//       - a VRO formed by a merge records a FORMATION SNAPSHOT of its record
//         handles and sweeps every snapshot handle once, in a secret
//         keyed-permutation order (Def. 3.7, Lemma 5.5);
//       - two VROs of the same size merge only when both sweeps are done, and
//         merges take effect at an eviction boundary (D3).
//
//   * IOO activation is driven by the QP lineage counters (headroom < q_max),
//     never by shard occupancy (D1, A3).
//
//   * Eviction size per VRO: every shard of V writes exactly
//         B_t(V) = ceil((1 + eta) * p_V * n_{V,t}) + kappa,
//         p_V = r / (r + |V| - 1),
//     where n_{V,t} counts SCHEDULED SLOTS of V in the window (real or dummy
//     access slots, sweep slots, inserts) — not real admissions (Def. 3.9).
//
// This module is pure computation (no sockets, no RingORAM dependency).
//

#ifndef RELOCATION_H
#define RELOCATION_H

#include <array>
#include <cstdint>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

// ── Total usable capacity of one RingORAM shard (unchanged) ─────────────────
//   capacity = (2^height - 1) * (bucket_size - S)
inline uint32_t computeOramCapacity(uint32_t height, uint32_t bucket_size, uint32_t S) {
    uint32_t num_buckets = (height >= 32) ? 0xFFFFFFFFu
                                          : ((1u << height) - 1u);
    uint32_t real_slots_per_bucket = (bucket_size > S) ? (bucket_size - S) : 0u;
    return num_buckets * real_slots_per_bucket;
}

// ── All DeFlex knobs in one place ───────────────────────────────────────────
struct DeFlexParams {
    // Root transition: r = exp(eps_root / 2).  Proof assumption A6: r < 5.
    double   eps_root = 1.0;

    // Shard capacity C = C_usable = C_physical - 1: the number of REAL record
    // slots per shard.  One physical RingORAM slot of every shard holds the
    // reserved dummy block (kReservedDummyKey).  QP accounting, (P1) placement,
    // snapshot padding and the E_cap analysis all use this same C.  The load cap alpha:
    // a VRO accepts inserts only while N_V < floor(alpha * |V| * C)  (A5).
    uint32_t shard_capacity = 0;
    double   alpha_load     = 0.4;

    // (P1) exponential mechanism over VROs:  u_V = lambda_s*s_V + lambda_r*r_V,
    // Pr[V] ∝ exp(eps_ins * u_V / (2 * du)).  Its inputs are QP counters only,
    // so eps_ins does NOT enter the access-privacy bound (Remark 3.5); it only
    // sets how strongly placement balances load.
    double   lambda_s = 1.0;
    double   lambda_r = 0.5;
    double   eps_ins  = 1.0;
    double   du       = 1.0;

    // Sweep: b snapshot items processed per epoch per sweeping VRO (Def 3.7).
    uint32_t sweep_per_epoch = 64;

    // Eviction every W epochs; B_t(V) = ceil((1+eta) p_V n) + kappa  (Def 3.9).
    uint32_t evict_every = 5;
    double   eta         = 0.5;
    uint32_t kappa       = 1;

    // Fixed Resolve list length L_q (A8 R2): every epoch exactly L_q probes.
    uint32_t resolve_list_len = 0;

    // Max inserts per epoch (drives counter-based IOO activation).
    uint32_t q_max = 0;

    // Optional QP stash cap (0 = unbounded).  Exceeding it = E_stash (abort).
    uint64_t stash_limit = 0;

    // Fixed value-slot size in bytes for every request/reply value (A2).
    // Must be > 0 and equal ServerProxy::setFixedValueBytes on every shard.
    uint32_t record_bytes = 0;

    // DELETE is NOT a formally supported operation (proof A5: no deletes).
    // false (default, strict): any txn containing DELETE is rejected (ABORTED)
    //   and its received queries run as touch-only slots.
    // true (EXPERIMENTAL): DELETE is executed; the lineage counter is not
    //   decremented and deleted handles become dummy sweep items.  Not covered
    //   by the v8.3 theorem (tombstones / snapshot invalidation unanalysed).
    bool allow_delete = false;

    // Secret AES-128 key for the sweep permutations (sigma_V).  Set it from a
    // CSPRNG at deployment; the default all-zero key is for tests only.
    std::array<uint8_t, 16> prp_key{};

    // QP pacing (proof condition M6).  0 = off.  When > 0, every send round of
    // an epoch is released at a PUBLIC deadline:
    //     epoch start + (k+1) * pace_round_us, k = 0 Resolve, 1 access batches,
    //                                        2 eviction batches, 3 EPOCH_COMMIT
    // so the send times do not depend on how long the QP computed (stash
    // size, dedup work, sweep handling).  The caller must start epochs at
    // public times (e.g. a fixed interval).  If the QP is not ready by a
    // deadline the round is sent late and counted in QueryProxy::paceMisses()
    // (event E_time): choose pace_round_us so that this never happens.
    uint32_t pace_round_us = 0;

    // (10/28/26, proof v8.9 Def. 3.17) In-place retention: an accessed record
    // that is stored on its contacted shard and whose Root transition keeps it
    // there is read / updated IN PLACE (RETAIN) instead of extracted to the QP
    // stash.  Eviction budget (Def. 3.13): B = ceil((1+eta)(q_V n + n_ins/|V|)) + kappa,
    // q_V = 1/(r+|V|-1).  false = v8.8 behaviour (always EXTRACT, coefficient r/(r+|V|-1)).
    bool in_place = true;
    // (11/05/26) Two-phase growth (proof Defs. "two-phase growth" (D0) and "growth step").
    // grow_max = G: number of vertical growth steps allowed (C_max = C_0 * 2^G; 0 = off,
    // IOOs only, the previous behaviour).  A step starts when every alive VRO has
    // N_V >= alpha_grow * |V| * C_t (alpha_grow < alpha_load), or when the headroom falls
    // below q_max; every SP then appends one leaf level.  In each eviction window every SP
    // runs settle_ex settling evictions; after ceil(L_new / settle_ex) windows the step is
    // released and C_t doubles.  shard_leaves = leaf count of a shard at g = 0 (public).
    // IOO activation (D1) happens only once g = G.
    uint32_t grow_max    = 0;
    double   alpha_grow  = 0.0;
    uint32_t settle_ex   = 0;
    uint32_t shard_leaves = 0;
};

// ── Root-transition helpers ────────────────────────────────────────────────
double   rootR(double eps_root);                          // r
double   rootStayProb(double eps_root, uint32_t vro_size); // p_V (stay), Sec. 2
double   rootRowMax(double eps_root, uint32_t vro_size);   // r/(r+|V|-1), Def 3.9
double   rootOffDiag(double eps_root, uint32_t vro_size);  // q_V = 1/(r+|V|-1), v8.9 Def 3.13
uint32_t evictionSlotsPerShard(double eta, uint32_t kappa, double p_v, uint64_t n_slots);

// ── Keyed permutation of [0, n) (sigma_V) ──────────────────────────────────
// Balanced Feistel network with an AES-128 round function (6 rounds) plus
// cycle walking: a PRP on [0, n) under the PRF assumption for AES, O(1)
// memory.  `tweak` (the VRO id) separates the permutations of different VROs
// under one key.  Required property for the proof: sigma_V is independent of
// all positions and of the workload (Lemma 5.4, assumption A1).
class KeyedPermutation {
public:
    KeyedPermutation() = default;
    KeyedPermutation(const std::array<uint8_t, 16>& key, uint64_t tweak, uint64_t n);
    uint64_t size() const { return n_; }
    uint64_t tweak() const { return tweak_; }
    uint64_t at(uint64_t i) const;          // requires i < size()
private:
    std::array<uint8_t, 16> key_{};
    uint64_t tweak_ = 0, n_ = 0, half_mask_ = 1;
    unsigned half_bits_ = 1;
    uint64_t roundF(unsigned round, uint64_t x) const;
    uint64_t encryptOnce(uint64_t x) const;
};

// ── Record handles (Def 3.6) ───────────────────────────────────────────────
// A record's handle is (origin VRO id, insertion index within that VRO).  It
// never changes when the record moves.  The 64-bit tag stored by the server
// proxies is the handle itself (server proxies are in the trusted domain,
// A8 R4).  Tag 0 is reserved for "no tag / dummy".
inline uint64_t makeHandleTag(uint32_t vro_id, uint32_t index) {
    return (static_cast<uint64_t>(vro_id) + 1ULL) << 32 | index;
}

// ── One virtual Root ORAM ──────────────────────────────────────────────────
struct Vro {
    uint32_t              id = 0;
    uint32_t              level = 0;        // |V| = 2^(level+1) shards
    std::vector<uint32_t> shards;           // halves: A = first |V|/2, B = rest
    bool                  is_ioo = false;   // r_V = 0 for an activated IOO pair
    bool                  alive = true;     // false once merged into a parent
    uint64_t              formed_epoch = 0;

    uint32_t ins_count = 0;                 // inserts whose origin VRO is this one
    uint64_t lineage   = 0;                 // N_V: records in V's lineage (no deletes)

    // Formation snapshot = handles of every record in V when V was formed:
    // segments (origin VRO id, count) of all ancestors' insertion buckets.
    std::vector<std::pair<uint32_t, uint32_t>> snapshot;
    uint64_t         snapshot_total = 0;
    KeyedPermutation perm;                  // sigma_V over |V|*C padded items
    uint64_t         sweep_cursor = 0;
    bool             sweep_done = true;

    uint64_t window_slots = 0;              // n_{V,t} in the current window (all slots)
    uint64_t window_ins_slots = 0;          // of which INSERT slots (n^ins_{V,t}, v8.9)

    uint32_t half() const { return static_cast<uint32_t>(shards.size() / 2); }
};

struct SweepItem {
    uint32_t vro_id  = 0;
    bool     padding = false;   // padding item -> dummy access in vro_id
    uint64_t tag     = 0;       // valid iff !padding
};

struct PlacementResult {
    uint32_t vro_id = 0;
    uint32_t shard  = 0;        // uniform initial logical position in the VRO
    uint64_t tag    = 0;        // newly allocated handle
};

struct IooProvisionDecision {
    bool     create_new_ioo = false;
    uint32_t new_shard_ids[2] = {0, 0};  // an IOO activation adds TWO shards
    uint64_t headroom_before = 0;        // sum_V (floor(alpha|V|C) - N_V)^+
};

// ── VRO manager: lifecycle, placement, sweep, eviction sizing ──────────────
class VroManager {
public:
    void configure(const DeFlexParams& p) { p_ = p; }
    const DeFlexParams& params() const { return p_; }

    // Initial shards (even count, ascending): pairs grouped by the binary
    // decomposition of the number of pairs, largest first.  Initial VROs need
    // no sweep, PROVIDED the initial data is placed uniformly inside each VRO.
    void bootstrap(const std::vector<uint32_t>& shard_ids, uint64_t epoch);

    // Handle for one record pre-loaded on `shard` at start-up.
    uint64_t registerBootstrapRecord(uint32_t shard);

    // D1: a new IOO = two shards = one level-0 VRO (no sweep needed).
    uint32_t activateIoo(uint32_t shard_a, uint32_t shard_b, uint64_t epoch);

    bool                  hasShard(uint32_t shard) const;
    uint32_t              vroIdOfShard(uint32_t shard) const;   // throws if unknown
    const Vro&            vro(uint32_t id) const { return vros_.at(id); }
    std::vector<uint32_t> aliveIds() const;
    std::vector<uint32_t> allShards() const;
    uint64_t              loadCap(const Vro& v) const;          // floor(alpha|V|C)
    uint64_t              headroom() const;
    // (11/05/26) growth: C_t changes at a release; (D0) threshold test on the lineage counters
    void                  setShardCapacity(uint32_t c) { p_.shard_capacity = c; }
    bool                  allAtGrowthThreshold(double alpha_g) const;

    // (P1)+(P2): pick a VRO by the exponential mechanism over QP counters
    // using the PLACEMENT randomness pi (pi_rng), then a uniform shard in it
    // using the POSITION randomness (pos_rng); allocate a handle; N_V += 1.
    PlacementResult placeInsert(std::mt19937_64& pi_rng, std::mt19937_64& pos_rng);

    // VRO for a dummy access on behalf of a non-existent key: same (P1)
    // distribution, drawn from pi_rng, no state change.  Its outcome is part of
    // pi, hence of the (pi-conditioned) leakage.
    uint32_t sampleVroForDummy(std::mt19937_64& pi_rng) const;

    // Root transition T_V from `cur` (Sec. 2 implementation form).
    uint32_t rootTransition(uint32_t vro_id, uint32_t cur, std::mt19937_64& rng) const;

    // Sibling-cover (Def 3.1): uniform shard in the OTHER half of `real_shard`.
    uint32_t coverShard(uint32_t vro_id, uint32_t real_shard, std::mt19937_64& rng) const;

    // Dummy access (Def 3.2): fresh uniform pair (U_A, U_B).
    std::pair<uint32_t, uint32_t> dummyPair(uint32_t vro_id, std::mt19937_64& rng) const;

    // Count one scheduled slot towards n_{V,t}.
    void noteSlot(uint32_t vro_id, bool insert_slot = false);

    // This epoch's sweep items for every VRO still sweeping (b per VRO).
    std::vector<SweepItem> nextSweepItems();

    // B_t(V) for the current window.
    uint32_t evictionSlotsPerShard(uint32_t vro_id) const;

    // End of an eviction window: reset n_{V,t}, then perform every merge that
    // D3 allows.  Returns ids of VROs formed by merges at this boundary.
    std::vector<uint32_t> finishEvictionWindow(uint64_t epoch);

    // Counter-driven activation decision (D1): activate one IOO (two shards)
    // iff headroom < q_max.  New shard ids are >= min_new_id.
    IooProvisionDecision planProvision(uint32_t min_new_id) const;

    // Checkpointing (QP durability point).
    void serialize(std::string& out) const;
    void deserialize(const std::string& in);

private:
    DeFlexParams p_;
    std::vector<Vro> vros_;                              // index == id
    std::unordered_map<uint32_t, uint32_t> shard_vro_;   // shard -> alive VRO id

    uint32_t addVro(Vro v);
    uint32_t mergeVros(uint32_t a, uint32_t b, uint64_t epoch);
    bool     snapshotTag(const Vro& v, uint64_t idx, uint64_t& tag) const;
    std::vector<uint32_t> placementCandidates() const;
    uint32_t emPick(const std::vector<uint32_t>& cands, std::mt19937_64& rng) const;
};

#endif // RELOCATION_H
