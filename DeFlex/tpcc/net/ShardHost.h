#pragma once
// ============================================================================
// ShardHost.h — the shards of ONE SP node (10/25/26), used by deflex_sp_server.
// Each shard = PathServerProxy + its ORAM (BatchRingORAM or BatchPathORAM),
// created exactly as DeFlexStore::Impl::init creates an in-process shard.
// Messages to one shard run in arrival order (per-shard serial queue on the
// global pool); different shards run in parallel.
// ============================================================================
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "NetCommon.h"
#include "Proxy_Protocol.h"

class ShardORAM;
class PathServerProxy;

namespace dxnet {

// Everything needed to build a shard (sent with CREATE_SHARD).
struct ShardSpec {
    uint8_t  ring = 1;
    uint32_t ring_Z = 100, ring_S = 196, ring_A = 168;
    uint32_t path_Z = 4, leaves = 0, cache_levels = 0;
    uint64_t capacity = 0;
    uint32_t value_bytes = 0, record_bytes = 0;
    uint32_t threads = 1;
    uint64_t seed = 42;              // DeFlexStoreConfig::seed (per-shard seed derived as in-process)
    ChannelKey key{};
    void put(std::string& o) const;
    static ShardSpec get(Reader& r);
};

// ORAM counters moved by one handled message (for the QP's profile).
struct Delta { uint64_t rr = 0, wr = 0, sr = 0, sw = 0, peak_stash = 0; double ms = 0; };

struct HostShard {
    std::unique_ptr<ShardORAM>       oram;
    std::unique_ptr<PathServerProxy> sp;
    std::mutex mu;                       // handler vs. write-back snapshot
    // per-shard serial queue
    std::mutex qmu;
    std::deque<std::function<void()>> q;
    bool running = false;
    HostShard();
    ~HostShard();
};

class ShardHost {
public:
    ~ShardHost();
    // Build shard `id` and bulk-load it (same code path as the in-process store).
    static void build(HostShard& s, uint32_t id, const ShardSpec& sp,
                      const std::vector<std::pair<uint32_t, std::string>>& recs);
    // (11/08/26) stop-the-world repartitioning over SP nodes (DP-ORAM baseline).
    // exportAndDrop: wait for the shard's write-back, read every slot (ShardORAM::exportAll,
    // counted as slot reads), return all records with their STORED (framed) values, then free
    // the shard's ORAM + SP (the entry stays, so LOAD_SHARD can rebuild the same id).
    struct ExportOut { uint64_t slot_reads = 0, slot_writes = 0; double ms = 0;
                       std::vector<std::pair<uint32_t, std::string>> recs; };
    static ExportOut exportAndDrop(HostShard& s);
    // buildFramed: like build(), but the values are already framed (as exportAll returns them),
    // so they go to ShardORAM::bulkLoad directly.  Returns the bulk-load slot writes.
    static uint64_t buildFramed(HostShard& s, uint32_t id, const ShardSpec& sp,
                                const std::vector<std::pair<uint32_t, std::string>>& recs);

    HostShard& get(uint32_t id);          // creates an empty entry if absent
    HostShard* find(uint32_t id);
    void post(HostShard& s, std::function<void()> f);   // serial per shard

    std::pair<ProxyOp, std::string> handle(HostShard& s, ProxyOp op, const std::string& sealed, Delta& d);

    struct FlushOut { double ms = 0; uint64_t slots = 0; uint64_t rounds = 0; };
    FlushOut flushAll(bool async);
    bool peek(uint32_t key, std::string& v);
    uint64_t peakStash();
    size_t size();
    void waitAll();                       // background write-backs done
    void clear();                         // waitAll + drop every shard

private:
    std::mutex map_mu_;
    std::map<uint32_t, std::unique_ptr<HostShard>> shards_;
    std::vector<HostShard*> list();
};

}  // namespace dxnet
