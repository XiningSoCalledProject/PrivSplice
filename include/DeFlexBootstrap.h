//
// DeFlexBootstrap.h - size-oblivious shard initialisation (proof condition M7).
//
// The storage server must not learn how many records a shard starts with:
// per-record access(INSERT) would cost one ORAM access per record and reveal
// the count (and, through it, correlate the initial positions the proof
// assumes independent).  Instead:
//
//   std::unique_ptr<RingORAM> oram;
//   {   NetIOConnector::SilentScope quiet(&conn);           // no per-slot upload
//       oram.reset(new RingORAM(C + 1, Z, name, block_size, &conn, S)); }
//   deflexBulkBootstrap(*oram, conn, name, records);        // ONE upload of the
//                                                            // whole tree
//   ServerProxy sp(id, port, oram.get(), true, C + 1);
//   sp.setChannelKey(k); sp.setFixedValueBytes(record_bytes);  // dummy block:
//                                                            // same on every shard
//
// The upload always carries get_total_slot_count() equal-length slots (a
// function of C, Z and S only), whatever records.size() is; the records ride
// inside slots that would otherwise be dummies (RingORAM's direct bulk
// placement).  Values are stored framed (ServerProxy::frameStored), as the
// server proxy expects.
//
#ifndef DEFLEX_BOOTSTRAP_H
#define DEFLEX_BOOTSTRAP_H

#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include "Server_Proxy.h"

template <class Oram, class Conn>
void deflexBulkBootstrap(Oram& oram, Conn& conn, const std::string& oram_name,
                         const std::vector<std::pair<uint32_t, std::string>>& records,
                         uint32_t usable_capacity) {
    if (records.size() > usable_capacity)
        throw std::runtime_error("deflexBulkBootstrap: more records than C");
    std::vector<std::pair<uint32_t, std::string>> framed;
    framed.reserve(records.size());
    for (const auto& r : records) {
        if (r.first == kReservedDummyKey) throw std::runtime_error("deflexBulkBootstrap: reserved key");
        framed.push_back({r.first, ServerProxy::frameStored(r.second)});
    }
    oram.bulk_load_stash(framed);
    conn.bulk_init_tree_stream(oram_name, oram.get_block_size(), oram.get_total_slot_count(),
                               [&oram](uint32_t i) { return oram.generate_one_dummy_slot(i); });
}

#endif // DEFLEX_BOOTSTRAP_H
