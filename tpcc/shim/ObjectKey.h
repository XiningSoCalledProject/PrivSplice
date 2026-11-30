#pragma once
// ============================================================================
// ObjectKey.h (DeFlex TPC-C shim) — logical row identity used by SidePart's
// transaction layer (Queries_Receiving, tpcc_std_txns.h).  Same interface as
// SidePart's include/ObjectKey.h:
//   ObjectKey{table_id, w_id, d_id, logical_id}, ordered, str()
//   TpccTable, tpcc_key:: encoders, objectKeyOf(op), setObjectKey(op, k)
// Only consistency WITHIN this build matters: the DeFlex store maps every
// ObjectKey to its own 32-bit DeFlex key, so the packing below need not match
// SidePart's byte for byte.  If you prefer, drop SidePart's own ObjectKey.h
// into tpcc/shim/ instead.
// ============================================================================
#include <cstdint>
#include <functional>
#include <string>
#include <tuple>

struct ObjectKey {
    uint16_t table_id   = 0;
    uint32_t w_id       = 0;
    uint32_t d_id       = 0;
    uint64_t logical_id = 0;

    bool operator<(const ObjectKey& o) const {
        return std::tie(table_id, w_id, d_id, logical_id) < std::tie(o.table_id, o.w_id, o.d_id, o.logical_id);
    }
    bool operator==(const ObjectKey& o) const {
        return table_id == o.table_id && w_id == o.w_id && d_id == o.d_id && logical_id == o.logical_id;
    }
    bool operator!=(const ObjectKey& o) const { return !(*this == o); }
    std::string str() const {
        return "(" + std::to_string(table_id) + "," + std::to_string(w_id) + "," + std::to_string(d_id) + "," +
               std::to_string(logical_id) + ")";
    }
};

struct ObjectKeyHash {
    size_t operator()(const ObjectKey& k) const {
        uint64_t h = k.logical_id * 0x9E3779B97F4A7C15ull;
        h ^= (uint64_t(k.table_id) << 48) ^ (uint64_t(k.w_id) << 20) ^ uint64_t(k.d_id);
        h ^= h >> 29; h *= 0xBF58476D1CE4E5B9ull; h ^= h >> 32;
        return size_t(h);
    }
};

enum class TpccTable : uint16_t {
    NONE = 0, WAREHOUSE = 1, DISTRICT, CUSTOMER, HISTORY, NEW_ORDER, ORDERS, ORDER_LINE, ITEM, STOCK
};

// Operat::logical_id == kLogicalIdFromPk -> the row id is data_primary_key.
constexpr uint64_t kLogicalIdFromPk = UINT64_MAX;

// Templates so this header does not depend on Operat (MultiRingORAM_Servers.h).
template <class Op>
inline ObjectKey objectKeyOf(const Op& op) {
    ObjectKey k;
    k.table_id   = op.table_id;
    k.w_id       = op.w_id;
    k.d_id       = op.d_id;
    k.logical_id = op.logical_id == kLogicalIdFromPk ? uint64_t(op.data_primary_key) : op.logical_id;
    return k;
}
template <class Op>
inline void setObjectKey(Op& op, const ObjectKey& k) {
    op.table_id   = k.table_id;
    op.w_id       = k.w_id;
    op.d_id       = k.d_id;
    op.logical_id = k.logical_id;
}

namespace tpcc_key {
inline ObjectKey mk(TpccTable t, uint32_t w, uint32_t d, uint64_t id) { return ObjectKey{uint16_t(t), w, d, id}; }
inline ObjectKey warehouse(uint32_t w)                             { return mk(TpccTable::WAREHOUSE, w, 0, w); }
inline ObjectKey district(uint32_t w, uint32_t d)                  { return mk(TpccTable::DISTRICT, w, d, d); }
inline ObjectKey customer(uint32_t w, uint32_t d, uint32_t c)      { return mk(TpccTable::CUSTOMER, w, d, c); }
inline ObjectKey history(uint32_t w, uint32_t d, uint64_t h)       { return mk(TpccTable::HISTORY, w, d, h); }
inline ObjectKey newOrder(uint32_t w, uint32_t d, uint32_t o)      { return mk(TpccTable::NEW_ORDER, w, d, o); }
inline ObjectKey orders(uint32_t w, uint32_t d, uint32_t o)        { return mk(TpccTable::ORDERS, w, d, o); }
// OL_NUMBER <= 15: (o, ol) packed collision-free, as in SidePart
inline ObjectKey orderLine(uint32_t w, uint32_t d, uint32_t o, uint32_t ol) {
    return mk(TpccTable::ORDER_LINE, w, d, uint64_t(o) * 16 + ol);
}
inline ObjectKey item(uint32_t i)                                  { return mk(TpccTable::ITEM, 0, 0, i); }
inline ObjectKey stock(uint32_t w, uint32_t i)                     { return mk(TpccTable::STOCK, w, 0, i); }
}  // namespace tpcc_key
