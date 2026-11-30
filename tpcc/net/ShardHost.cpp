// ShardHost.cpp — see ShardHost.h.
#include "ShardHost.h"

#include "BatchPathORAM.h"
#include "BatchRingORAM.h"
#include "DxThreadPool.h"
#include "PathServerProxy.h"

#include <malloc.h>

#include <algorithm>
#include <chrono>
#include <thread>

namespace dxnet {

void ShardSpec::put(std::string& o) const {
    putU8(o, ring); putU32(o, ring_Z); putU32(o, ring_S); putU32(o, ring_A);
    putU32(o, path_Z); putU32(o, leaves); putU32(o, cache_levels);
    putU64(o, capacity); putU32(o, value_bytes); putU32(o, record_bytes); putU32(o, threads); putU64(o, seed);
    o.append(reinterpret_cast<const char*>(key.data()), key.size());
}
ShardSpec ShardSpec::get(Reader& r) {
    ShardSpec s;
    s.ring = r.u8(); s.ring_Z = r.u32(); s.ring_S = r.u32(); s.ring_A = r.u32();
    s.path_Z = r.u32(); s.leaves = r.u32(); s.cache_levels = r.u32();
    s.capacity = r.u64(); s.value_bytes = r.u32(); s.record_bytes = r.u32(); s.threads = r.u32(); s.seed = r.u64();
    r.need(s.key.size());
    for (auto& b : s.key) b = uint8_t(r.s[r.p++]);
    return s;
}

HostShard::HostShard() = default;
HostShard::~HostShard() = default;

ShardHost::~ShardHost() { clear(); }

namespace {
// The shard ORAM exactly as DeFlexStore::Impl::init creates an in-process one.
void makeOram(HostShard& s, uint32_t id, const ShardSpec& c) {
    uint32_t L = 0; while ((1u << L) < c.leaves) ++L;
    if (c.ring) {
        RingCore::Config rc;
        rc.Z = c.ring_Z; rc.S = c.ring_S; rc.A = c.ring_A;
        rc.capacity = c.capacity; rc.value_bytes = c.value_bytes;
        rc.threads = c.threads; rc.seed = c.seed * 1000003ull + id;
        s.oram.reset(new BatchRingORAM(rc));
    } else {
        s.oram.reset(new BatchPathORAM(uint32_t(c.capacity), c.path_Z, c.value_bytes, c.leaves, 0, c.threads, nullptr,
                                       std::min(c.cache_levels, L)));
    }
}
void makeSp(HostShard& s, uint32_t id, const ShardSpec& c) {
    s.sp.reset(new PathServerProxy(id, s.oram.get()));
    s.sp->setChannelKey(c.key);
    s.sp->setFixedValueBytes(c.record_bytes);
}
}  // namespace

// Identical to DeFlexStore::Impl::init (in-process shards).
void ShardHost::build(HostShard& s, uint32_t id, const ShardSpec& c,
                      const std::vector<std::pair<uint32_t, std::string>>& recs) {
    if (s.sp) return;
    makeOram(s, id, c);
    PathServerProxy::bulkBootstrap(*s.oram, recs);
    makeSp(s, id, c);
}

uint64_t ShardHost::buildFramed(HostShard& s, uint32_t id, const ShardSpec& c,
                                const std::vector<std::pair<uint32_t, std::string>>& recs) {
    std::lock_guard<std::mutex> g(s.mu);
    if (s.sp) throw std::runtime_error("LOAD_SHARD: shard " + std::to_string(id) + " still exists (EXPORT_SHARD it first)");
    makeOram(s, id, c);
    s.oram->bulkLoad(recs);
    makeSp(s, id, c);
    return s.oram->stats().init_slot_writes;
}

ShardHost::ExportOut ShardHost::exportAndDrop(HostShard& s) {
    ExportOut o;
    std::lock_guard<std::mutex> g(s.mu);
    if (!s.sp || !s.oram) throw std::runtime_error("EXPORT_SHARD: shard does not exist");
    const auto t0 = std::chrono::steady_clock::now();
    if (auto* r = dynamic_cast<BatchRingORAM*>(s.oram.get())) r->waitFlush();
    const uint64_t sr0 = s.oram->stats().slot_reads, sw0 = s.oram->stats().slot_writes;
    o.recs = s.oram->exportAll();
    o.slot_reads = s.oram->stats().slot_reads - sr0;
    o.slot_writes = s.oram->stats().slot_writes - sw0;
    s.sp.reset();
    s.oram.reset();
    malloc_trim(0);                          // hand the freed tree back before the rebuild
    o.ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    return o;
}

HostShard& ShardHost::get(uint32_t id) {
    std::lock_guard<std::mutex> g(map_mu_);
    auto& p = shards_[id];
    if (!p) p.reset(new HostShard());
    return *p;
}
HostShard* ShardHost::find(uint32_t id) {
    std::lock_guard<std::mutex> g(map_mu_);
    auto it = shards_.find(id);
    return it == shards_.end() ? nullptr : it->second.get();
}
std::vector<HostShard*> ShardHost::list() {
    std::lock_guard<std::mutex> g(map_mu_);
    std::vector<HostShard*> v;
    for (auto& kv : shards_) v.push_back(kv.second.get());
    return v;
}
size_t ShardHost::size() { std::lock_guard<std::mutex> g(map_mu_); return shards_.size(); }

void ShardHost::post(HostShard& s, std::function<void()> f) {
    {
        std::lock_guard<std::mutex> g(s.qmu);
        s.q.push_back(std::move(f));
        if (s.running) return;
        s.running = true;
    }
    HostShard* sp = &s;
    DxThreadPool::global().submit([sp] {
        for (;;) {
            std::function<void()> job;
            {
                std::lock_guard<std::mutex> g(sp->qmu);
                if (sp->q.empty()) { sp->running = false; return; }
                job = std::move(sp->q.front());
                sp->q.pop_front();
            }
            job();
        }
    });
}

std::pair<ProxyOp, std::string> ShardHost::handle(HostShard& sh, ProxyOp op, const std::string& sealed, Delta& d) {
    std::lock_guard<std::mutex> g(sh.mu);
    if (!sh.sp) throw std::runtime_error("ShardHost: message for a shard that was never created");
    const auto& x0 = sh.oram->stats();
    const uint64_t rr = x0.read_round_trips, wr = x0.write_round_trips, sr = x0.slot_reads, sw = x0.slot_writes;
    const auto t0 = std::chrono::steady_clock::now();
    auto r = sh.sp->handleSealed(op, sealed);
    d.ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    const auto& x = sh.oram->stats();
    d.rr = x.read_round_trips - rr; d.wr = x.write_round_trips - wr;
    d.sr = x.slot_reads - sr; d.sw = x.slot_writes - sw;
    d.peak_stash = x.peak_stash;
    return r;
}

// Identical to DeFlexStore::Impl::flushAll, over this node's shards.
ShardHost::FlushOut ShardHost::flushAll(bool async) {
    FlushOut o;
    std::vector<HostShard*> v;
    for (HostShard* s : list()) if (s->oram) v.push_back(s);
    if (async) {
        std::vector<BatchRingORAM*> rings(v.size(), nullptr);
        std::vector<std::shared_ptr<RingCore::FlushJob>> jobs(v.size());
        std::vector<uint64_t> before(v.size());
        const auto t0 = std::chrono::steady_clock::now();
        DxThreadPool::global().parallelFor(v.size(), [&](size_t i) {
            std::lock_guard<std::mutex> g(v[i]->mu);
            rings[i] = dynamic_cast<BatchRingORAM*>(v[i]->oram.get());
            if (!rings[i]) return;
            before[i] = rings[i]->stats().slot_writes;
            jobs[i] = rings[i]->beginFlushAsync();
        });
        o.ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
        for (size_t i = 0; i < v.size(); ++i) if (rings[i]) o.slots += rings[i]->stats().slot_writes - before[i];
        o.rounds = 0;
        DxThreadPool::background().submit([rings, jobs] {
            DxThreadPool::background().parallelFor(jobs.size(), [&](size_t i) {
                if (jobs[i]) rings[i]->encryptJob(*jobs[i], DxThreadPool::background());
            });
        });
        return o;
    }
    std::vector<uint64_t> before(v.size()), wr0(v.size());
    for (size_t i = 0; i < v.size(); ++i) { before[i] = v[i]->oram->stats().slot_writes; wr0[i] = v[i]->oram->stats().write_round_trips; }
    const auto t0 = std::chrono::steady_clock::now();
    DxThreadPool::global().parallelFor(v.size(), [&](size_t i) {
        std::lock_guard<std::mutex> g(v[i]->mu);
        v[i]->oram->flushEpoch();
    });
    o.ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    for (size_t i = 0; i < v.size(); ++i) {
        o.slots += v[i]->oram->stats().slot_writes - before[i];
        o.rounds = std::max<uint64_t>(o.rounds, v[i]->oram->stats().write_round_trips - wr0[i]);
    }
    return o;
}

bool ShardHost::peek(uint32_t key, std::string& v) {
    for (HostShard* s : list()) {
        std::lock_guard<std::mutex> g(s->mu);
        if (s->sp && s->sp->peekValue(key, v)) return true;
    }
    return false;
}

uint64_t ShardHost::peakStash() {
    uint64_t m = 0;
    for (HostShard* s : list()) {
        std::lock_guard<std::mutex> g(s->mu);
        if (s->oram) m = std::max<uint64_t>(m, s->oram->stats().peak_stash);
    }
    return m;
}

void ShardHost::waitAll() {
    for (HostShard* s : list()) {
        // let queued handlers finish
        for (;;) {
            { std::lock_guard<std::mutex> g(s->qmu); if (!s->running && s->q.empty()) break; }
            std::this_thread::yield();
        }
        if (auto* r = dynamic_cast<BatchRingORAM*>(s->oram.get())) r->waitFlush();
    }
}

void ShardHost::clear() {
    waitAll();
    std::lock_guard<std::mutex> g(map_mu_);
    shards_.clear();
}

}  // namespace dxnet
