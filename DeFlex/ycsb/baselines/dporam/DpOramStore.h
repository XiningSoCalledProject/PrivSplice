#pragma once
// ============================================================================
// DpOramStore — DP-ORAM (Root ORAM, Wagh/Cuff/Mittal, PoPETs 2018) as a YCSB
// baseline, deployed on the SAME shards, SP server and network code as DeFlex
// (11/05/26).
//
// github.com/inspire-group/Root-ORAM is a stash-size SIMULATOR (integer
// labels, no data / network / insert), so the algorithm is implemented here.
// Mapping of Root ORAM onto shards:
//   * the 2^I subtrees below the top I levels  = S shards (S = 2^I);
//     each subtree's leaves and paths          = that shard's ORAM (Ring ORAM
//                                                like DeFlex, or Path ORAM);
//   * the top I levels + stash (client side)   = the QP stash;
//   * position map (client)                    = QP map key -> subtree.
// One access to key k (Root ORAM PathOram::access + update_pos, New/):
//   read the path of k's assigned subtree s  -> one access op on shard s
//     (EXTRACT / in-place RETAIN if k is on s; a dummy op if k sits in the
//      QP stash waiting for s — Root ORAM still reads its assigned path);
//   remap: with prob. pValue = S / (S - 1 + e^{eps/2}) a uniform subtree,
//     else stay in s  (update_pos at subtree granularity; stay prob.
//     r / (r + S - 1), r = e^{eps/2}: the same transition as DeFlex's Root
//     transition over a VRO of S shards);
//   flush: the path write-back carries stash blocks of s -> W WRITE ops on s
//     (real for records waiting for s, else dummy), W = --dp-writeback.
// Leakage = which shard each access touches (Root ORAM's DP leakage); the
// epoch's total op count is padded to the public epoch size Q like DeFlex
// (--dp-pad 1), with dummy accesses to uniform shards.
// Same epoch batching, dedup, trace, shard ORAM, ring write-back cadence and
// output columns as ycsb_deflex, so results line up row for row.
// ============================================================================
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "DeFlexStore.h"   // DeFlexStoreConfig / Stats / EpsStats / EpochProfile, Operat, ExecutionResult

struct DpOramConfig {
    DeFlexStoreConfig base;      // C, eps_root, record_bytes, ring/Path params, sp_nodes, seed, ...
    uint32_t writeback = 1;      // WRITE ops piggy-backed on every access op (Root ORAM's flush)
    bool     pad = true;         // pad each epoch to the public size Q with dummy accesses
    // (11/08/26) repartitioning step: 0 = S -> 2S (double); k > 0 = S -> S + k (k = shards per
    // server: every repartition "activates" one more server).  Capped at base.max_shards.
    uint32_t repart_add = 0;
    // (11/08/26) initial subtree count S (any S >= 2, not only a power of two); 0 = derived from the
    // initial load like DeFlexStore (S0 = nextPow2(rows / (init_fill * alpha * C))).  Used for the
    // resizable baseline deployed on fewer servers than DeFlex may grow to (e.g. 6 x 8 = 48 shards).
    uint32_t init_shards = 0;
};

class DpOramStore {
public:
    explicit DpOramStore(const DpOramConfig& cfg);
    ~DpOramStore();

    void load(const std::vector<std::pair<ObjectKey, std::string>>& rows);
    ExecutionResult execute(const std::vector<Operat>& ops, uint32_t batch_size, bool pad_to_batch_size);
    bool peek(const ObjectKey& k, std::string& v) const;

    const DeFlexStoreStats& stats() const { return st_; }
    const std::vector<DeFlexEpochProfile>& profile() const { return profile_; }
    DeFlexEpsStats epsStats() const;
    uint32_t initialShards() const { return S_; }
    size_t   shards() const { return S_; }
    size_t   keys() const { return id_of_.size(); }
    uint32_t resolveListLen() const { return 0; }
    size_t   stashSize() const;
    std::string describeNet() const;
    double   pMove() const { return p_move_; }
    // (11/05/26) growing database (same counter rule as DeFlex: total count N, never occupancy):
    //   g < G and N + q >= alpha_grow * S * C_t  -> every shard appends one tree level (resizable
    //                                               tree ORAM; C_t doubles at once, no settling);
    //   g = G and N + q >= alpha * S * C_t       -> stop-the-world repartition: S -> 2S, every record
    //                                               re-assigned to a uniform subtree, every shard rebuilt.
    // grow_max = G = 0: repartitioning only.
    using GrowthInfo = DeFlexStore::GrowthInfo;
    GrowthInfo growth() const;
    double   stallMs() const;          // total wall time spent in growth / repartitioning

private:
    void growIfNeeded(uint64_t n);
    void verticalGrow();
    void repartition();
    struct Impl;
    std::unique_ptr<Impl> im_;
    DpOramConfig cfg_;
    DeFlexStoreStats st_;
    std::vector<DeFlexEpochProfile> profile_;
    uint32_t S_ = 0;
    double   p_move_ = 0;
    std::unordered_map<ObjectKey, uint32_t, ObjectKeyHash> id_of_;
};
