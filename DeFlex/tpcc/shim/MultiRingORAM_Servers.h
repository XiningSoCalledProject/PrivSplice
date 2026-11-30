#pragma once
// ============================================================================
// MultiRingORAM_Servers.h (DeFlex TPC-C shim).
//
// SidePart's transaction layer (Queries_Receiving: EpochRunner / MVTSO,
// DePart_TPCC_Driver.h, tpcc_std_txns.h) talks to storage through exactly one
// call, MultiRingORAM_Servers::executeOramOps(ops, ...).  This shim keeps the
// types that layer uses (OpType, Operat, ExecutionResult — fields copied from
// SidePart's header) and turns executeOramOps into a call to a pluggable
// backend: here the DeFlex store (tpcc/src/DeFlexStore.h).  SidePart's ORAM
// cluster code is not compiled at all.
// ============================================================================
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "ObjectKey.h"

enum class OpType { READ, UPDATE, INSERT, DELETE };

struct Operat {
    OpType      type = OpType::READ;
    uint32_t    data_primary_key = 0;
    std::string data_value;
    int         server_id = 0;
    bool        last_one         = false;
    bool        read_marker      = false;
    uint32_t    txn_timestamp_id = 0;
    bool        is_dummy         = false;
    uint32_t    global_op_id     = 0;
    uint16_t    table_id   = 0;
    uint32_t    w_id       = 0;
    uint32_t    d_id       = 0;
    uint64_t    logical_id = UINT64_MAX;
};

struct ExecutionResult {
    std::vector<std::string> per_slot_results;   // slot i = oram_bound_ops[i]
    bool        success = true;
    std::string error_message;
    double      total_elapsed_ms     = 0.0;
    size_t      total_real_ops_sent  = 0;
    size_t      total_dummy_ops_sent = 0;
    size_t      total_batches_sent   = 0;
};

class MultiRingORAM_Servers {
public:
    using Backend = std::function<ExecutionResult(const std::vector<Operat>&, uint32_t batch_size,
                                                  bool pad_to_batch_size, bool pad_uncontacted)>;
    void setBackend(Backend b) { backend_ = std::move(b); }

    ExecutionResult executeOramOps(const std::vector<Operat>& oram_bound_ops, uint32_t batch_size,
                                   bool pad_to_batch_size = true, bool pad_uncontacted_servers = true) {
        if (!backend_) { ExecutionResult er; er.success = false; er.error_message = "no storage backend"; return er; }
        return backend_(oram_bound_ops, batch_size, pad_to_batch_size, pad_uncontacted_servers);
    }
    // DeFlex has one logical store (it places records itself): every key -> 0.
    int serverOfKey(const ObjectKey&) const { return 0; }

private:
    Backend backend_;
};
