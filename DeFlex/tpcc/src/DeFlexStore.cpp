// DeFlexStore.cpp — see DeFlexStore.h.
#include "DxThreadPool.h"
#include "DeFlexStore.h"

#include "BatchPathORAM.h"
#include "BatchRingORAM.h"
#include "PathServerProxy.h"
#include "Query_Proxy.h"
#include "../net/NetClient.h"
#include "../net/ShardHost.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <deque>
#include <future>
#include <iostream>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <thread>

namespace {

constexpr uint32_t kDummyBase = 0xF0000000u;   // dummy READ keys: never stored

ChannelKey channelKey(uint64_t seed) {
    ChannelKey k{};
    uint64_t x = seed * 0x9E3779B97F4A7C15ull + 0x5851F42D4C957F2Dull;
    for (size_t i = 0; i < k.size(); ++i) { x ^= x >> 33; x *= 0xFF51AFD7ED558CCDull; k[i] = uint8_t(x >> 56); }
    return k;
}

uint32_t nextPow2(uint64_t x) { uint32_t p = 1; while (p < x) p <<= 1; return p; }

double envD(const char* n, double d) { const char* e = std::getenv(n); return (e && *e) ? std::atof(e) : d; }

std::string stripPad(std::string v) {
    const size_t z = v.find('\0');
    if (z != std::string::npos) v.resize(z);
    return v;
}

struct Shard {
    std::unique_ptr<ShardORAM>       oram;   // BatchPathORAM or BatchRingORAM
    std::unique_ptr<PathServerProxy> sp;
    std::mutex mu;
    bool created = false;                    // net mode: shard exists on its SP node
};

struct Snap { uint64_t rr = 0, wr = 0, sr = 0, sw = 0; };

// One communication round of a DeFlex epoch, as seen by the transport: the QP
// sends one message to some shards, then collects every reply.
struct RoundRec {
    ProxyOp op{};
    std::chrono::steady_clock::time_point first_send, last_recv;
    std::mutex mu;
    double max_handler_ms = 0, sum_handler_ms = 0;
    std::vector<Snap> deltas;      // per contacted shard: ORAM counters moved by this round
};

// In-process transport.  Each send() runs the shard's handler on its own
// thread (shards are independent machines); messages to ONE shard stay in order.
// Every round is recorded (wall time, slowest handler, ORAM counters) for profiling.
class RecTransport : public ShardTransport {
public:
    using clk = std::chrono::steady_clock;
    std::map<uint32_t, std::unique_ptr<Shard>>* sm = nullptr;
    std::deque<std::unique_ptr<RoundRec>> rounds;
    void clearRounds() { rounds.clear(); recv_seen_ = true; }
    std::vector<uint32_t> shards() const override {
        std::vector<uint32_t> o;
        for (auto& kv : *sm) o.push_back(kv.first);
        return o;
    }
protected:
    RoundRec* roundFor(ProxyOp op) {
        if (rounds.empty() || recv_seen_) {
            rounds.emplace_back(new RoundRec());
            rounds.back()->op = op;
            rounds.back()->first_send = clk::now();
            recv_seen_ = false;
        }
        return rounds.back().get();
    }
    void received() {
        if (!rounds.empty()) rounds.back()->last_recv = clk::now();
        recv_seen_ = true;
    }
    bool recv_seen_ = true;
};

class ParallelTransport : public RecTransport {
public:
    bool parallel = true;
    using Reply = std::pair<ProxyOp, std::string>;
    void send(uint32_t s, ProxyOp op, const std::string& sealed) override {
        Shard* sh = sm->at(s).get();
        RoundRec* rr = roundFor(op);
        auto& q = q_[s];
        auto run = [sh, op, sealed, rr]() -> Reply {
            std::lock_guard<std::mutex> g(sh->mu);
            Snap a, b;
            if (sh->oram) { const auto& x = sh->oram->stats(); a = Snap{x.read_round_trips, x.write_round_trips, x.slot_reads, x.slot_writes}; }
            const auto t0 = clk::now();
            Reply r = sh->sp->handleSealed(op, sealed);
            const double ms = std::chrono::duration<double, std::milli>(clk::now() - t0).count();
            if (sh->oram) { const auto& x = sh->oram->stats(); b = Snap{x.read_round_trips, x.write_round_trips, x.slot_reads, x.slot_writes}; }
            std::lock_guard<std::mutex> g2(rr->mu);
            rr->max_handler_ms = std::max(rr->max_handler_ms, ms);
            rr->sum_handler_ms += ms;
            rr->deltas.push_back(Snap{b.rr - a.rr, b.wr - a.wr, b.sr - a.sr, b.sw - a.sw});
            return r;
        };
        if (!q.empty()) q.back().wait();              // keep per-shard order
        q.push_back(parallel ? DxThreadPool::global().submit(run) : std::async(std::launch::deferred, run));
    }
    ProxyOp recv(uint32_t s, std::string& sealed) override {
        auto& q = q_[s];
        if (q.empty()) throw std::runtime_error("ParallelTransport: recv without send");
        Reply r = q.front().get();
        q.pop_front();
        received();
        sealed = std::move(r.second);
        return r.first;
    }
private:
    std::map<uint32_t, std::deque<std::future<Reply>>> q_;
};

// Multi-machine transport (10/25/26): shard s lives on SP node nodeOf(s); one
// TCP connection per node carries every shard of it.  The node's reply carries
// the handler time and the ORAM counters it moved, so the profile is the same
// as in process (wall time of a round now includes the real network).
class NetTransport : public RecTransport {
public:
    std::vector<std::unique_ptr<dxnet::NodeClient>>* nodes = nullptr;
    uint32_t per_node = 0;   // (11/08/26) 0 = round robin, k = block placement (k shards per node)
    size_t nodeOf(uint32_t s) const { return (per_node ? size_t(s - 1) / per_node : size_t(s - 1)) % nodes->size(); }
    uint64_t peak_stash = 0;
    void send(uint32_t s, ProxyOp op, const std::string& sealed) override {
        RoundRec* rr = roundFor(op);
        pend_[s].push_back(rr);
        std::string pre(1, char(uint8_t(int8_t(op))));
        (*nodes)[nodeOf(s)]->send(dxnet::MsgType::SHARD_MSG, s, pre, sealed);
    }
    ProxyOp recv(uint32_t s, std::string& sealed) override {
        auto& pq = pend_[s];
        if (pq.empty()) throw std::runtime_error("NetTransport: recv without send");
        RoundRec* rr = pq.front();
        pq.pop_front();
        dxnet::Frame f = (*nodes)[nodeOf(s)]->wait(s);
        dxnet::Reader r(f.body);
        const ProxyOp op = ProxyOp(int8_t(r.u8()));
        const double ms = r.f64();
        Snap d;
        d.rr = r.u64(); d.wr = r.u64(); d.sr = r.u64(); d.sw = r.u64();
        peak_stash = std::max<uint64_t>(peak_stash, r.u64());
        sealed = f.body.substr(r.p);
        rr->max_handler_ms = std::max(rr->max_handler_ms, ms);
        rr->sum_handler_ms += ms;
        rr->deltas.push_back(d);
        received();
        return op;
    }
private:
    std::map<uint32_t, std::deque<RoundRec*>> pend_;
};

}  // namespace

void DeFlexStoreConfig::netFromEnv() {
    rtt_ms           = envD("DEPART_NET_RTT_MS", 0.0);
    bw_mbps          = envD("DEPART_NET_BW_MBPS", 0.0);
    shared_nic       = envD("DEPART_NET_SHARED", 1.0) != 0.0;
    charge_write_rtt = envD("DEFLEX_NET_WRITE_RTT", 1.0) != 0.0;
    qp_sp_rtt_ms     = envD("DEFLEX_QP_SP_RTT_MS", 0.0);
    count_write_bytes = envD("DEFLEX_NET_COUNT_WRITES", 1.0) != 0.0;
}

struct DeFlexStore::Impl {
    DeFlexParams P;
    QueryProxy   qp;
    std::map<uint32_t, std::unique_ptr<Shard>> shards;
    ParallelTransport tr;
    // multi-machine mode (cfg.sp_nodes non-empty): shards live on SP nodes
    bool net = false;
    std::vector<std::unique_ptr<dxnet::NodeClient>> nodes;
    NetTransport ntr;
    ChannelKey key{};
    RecTransport& rec() { return net ? static_cast<RecTransport&>(ntr) : static_cast<RecTransport&>(tr); }
    dxnet::ShardSpec spec(const DeFlexStoreConfig& c) const {
        dxnet::ShardSpec s;
        s.ring = c.ring_shards ? 1 : 0; s.ring_Z = c.ring_Z; s.ring_S = c.ring_S; s.ring_A = c.ring_A;
        s.path_Z = c.Z; s.leaves = leaves; s.cache_levels = c.cache_levels;
        s.capacity = P.shard_capacity; s.value_bytes = value_bytes; s.record_bytes = P.record_bytes;
        s.threads = c.sp_threads; s.seed = c.seed; s.key = key;
        return s;
    }
    // value of each key on the SP nodes (tests / final checks)
    std::vector<std::pair<bool, std::string>> peekNet(const std::vector<uint32_t>& ids) const {
        std::vector<std::pair<bool, std::string>> out(ids.size(), {false, std::string()});
        std::string req;
        dxnet::putU32(req, uint32_t(ids.size()));
        for (uint32_t id : ids) dxnet::putU32(req, id);
        for (auto& n : nodes) {
            dxnet::Frame f = n->call(dxnet::MsgType::PEEK, req);
            dxnet::Reader r(f.body);
            const uint32_t k = r.u32();
            for (uint32_t i = 0; i < k && i < ids.size(); ++i) {
                if (r.u8()) { std::string v = r.str(); if (!out[i].first) out[i] = {true, std::move(v)}; }
            }
        }
        return out;
    }
    uint32_t value_bytes = 0, leaves = 0, C0 = 0, leaves0 = 0;
    std::mutex add_mu;
    uint64_t calls_in_epoch = 0;
    // ring shards: write back every shard's buffered buckets (end of an engine
    // epoch), all shards in parallel.  Returns (wall ms, slots written, rounds).
    struct FlushOut { double ms = 0; uint64_t slots = 0; uint64_t rounds = 0; };
    FlushOut flushAll(bool async = false) {
        FlushOut o;
        if (net) {                                       // every node writes back its shards, in parallel
            const auto t0 = std::chrono::steady_clock::now();
            const std::string body(1, async ? char(1) : char(0));
            for (auto& n : nodes) n->send(dxnet::MsgType::FLUSH, dxnet::kNode, std::string(), body);
            for (auto& n : nodes) {
                dxnet::Frame f = n->wait(dxnet::kNode);
                dxnet::Reader r(f.body);
                r.f64();
                o.slots += r.u64();
                o.rounds = std::max<uint64_t>(o.rounds, r.u64());
            }
            o.ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
            return o;
        }
        std::vector<Shard*> v;
        for (auto& kv : shards) if (kv.second->oram) v.push_back(kv.second.get());
        if (async) {
            // snapshot every shard's modified buckets (fast), then encrypt all
            // of them on the background pool while the next epoch runs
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
            o.rounds = 0;                                  // overlapped with the next epoch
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

    Shard& make(uint32_t id) {
        std::lock_guard<std::mutex> g(add_mu);
        auto& p = shards[id];
        if (!p) p.reset(new Shard());
        return *p;
    }
    void init(Shard& s, uint32_t id, const std::vector<std::pair<uint32_t, std::string>>& recs, const DeFlexStoreConfig& c) {
        if (s.sp) return;   // provisioner must be idempotent
        if (net) {          // create + bulk-load the shard on its SP node
            if (s.created) return;
            std::string body;
            spec(c).put(body);
            dxnet::putU32(body, uint32_t(recs.size()));
            for (const auto& r : recs) { dxnet::putU32(body, r.first); dxnet::putStr(body, r.second); }
            dxnet::NodeClient& n = *nodes[ntr.nodeOf(id)];
            n.send(dxnet::MsgType::CREATE_SHARD, id, std::string(), body);
            n.wait(id);
            s.created = true;
            return;
        }
        uint32_t L = 0; while ((1u << L) < leaves) ++L;
        if (c.ring_shards) {
            RingCore::Config rc;
            rc.Z = c.ring_Z; rc.S = c.ring_S; rc.A = c.ring_A;
            rc.capacity = P.shard_capacity; rc.value_bytes = value_bytes;
            rc.threads = c.sp_threads; rc.seed = c.seed * 1000003ull + id;
            s.oram.reset(new BatchRingORAM(rc));
        } else {
            s.oram.reset(new BatchPathORAM(P.shard_capacity, c.Z, value_bytes, leaves, 0, c.sp_threads, nullptr,
                                           std::min(c.cache_levels, L)));
        }
        PathServerProxy::bulkBootstrap(*s.oram, recs);
        s.sp.reset(new PathServerProxy(id, s.oram.get()));
        s.sp->setChannelKey(key);
        s.sp->setFixedValueBytes(P.record_bytes);
    }
    std::map<uint32_t, Snap> snap() const {
        std::map<uint32_t, Snap> m;
        for (auto& kv : shards) {
            if (!kv.second->oram) continue;
            const auto& s = kv.second->oram->stats();
            m[kv.first] = Snap{s.read_round_trips, s.write_round_trips, s.slot_reads, s.slot_writes};
        }
        return m;
    }
};

DeFlexStore::DeFlexStore(const DeFlexStoreConfig& cfg) : im_(new Impl()), cfg_(cfg) {
    if (cfg_.record_bytes == 0) throw std::runtime_error("DeFlexStore: record_bytes must be set");
    key_of_.push_back(ObjectKey{});   // id 0 unused
    exists_.push_back(0);
}
DeFlexStore::~DeFlexStore() {
    if (im_->net) {   // the nodes finish their write-backs, then drop the shards on disconnect
        for (auto& n : im_->nodes) { try { n->call(dxnet::MsgType::SHUTDOWN, std::string()); } catch (...) {} }
        im_->nodes.clear();
        return;
    }
    // background write-backs reference the shards: let them finish first
    for (auto& kv : im_->shards)
        if (auto* r = dynamic_cast<BatchRingORAM*>(kv.second->oram.get())) r->waitFlush();
}

uint32_t DeFlexStore::idFor(const ObjectKey& k, bool create) {
    auto it = id_of_.find(k);
    if (it != id_of_.end()) return it->second;
    if (!create) return 0;
    const uint32_t id = static_cast<uint32_t>(key_of_.size());
    if (id >= kDummyBase) throw std::runtime_error("DeFlexStore: key space exhausted");
    id_of_.emplace(k, id);
    key_of_.push_back(k);
    exists_.push_back(0);
    return id;
}

size_t   DeFlexStore::shards() const { return im_->shards.size(); }
DeFlexStore::GrowthInfo DeFlexStore::growth() const {
    const auto& q = im_->qp; const auto& c = q.costStats();
    GrowthInfo g; g.g = q.growStep(); g.growing = q.growing(); g.C = q.currentCapacity();
    g.starts = c.grow_starts; g.releases = c.grow_releases; g.catchups = c.grow_catchups; g.settle = c.settle_evictions;
    return g;
}
uint64_t DeFlexStore::deflexEpochs() const { return im_->qp.costStats().epochs; }
uint64_t DeFlexStore::merges() const { return im_->qp.costStats().merges; }
uint64_t DeFlexStore::spOps() const { return im_->qp.costStats().sp_ops; }
DeFlexEpsStats DeFlexStore::epsStats() const {
    const auto& q = im_->qp;
    const auto& c = q.costStats();
    DeFlexEpsStats e;
    e.remaps = q.remapCount(); e.remap_stay = q.remapStayCount(); e.retains = c.retains;
    e.evict_writes_real = c.evict_writes_real; e.evict_writes_dummy = c.evict_writes_dummy;
    e.evictions = c.evictions; e.sp_ops = c.sp_ops;
    e.access_ops_real = c.access_ops_real; e.access_ops_dummy = c.access_ops_dummy;
    e.sweep_slots = c.slots_sweep_record + c.slots_sweep_padding; e.sweep_records = c.slots_sweep_record;
    e.resolve_bytes = c.resolve_bytes; e.access_bytes = c.access_bytes; e.evict_bytes = c.evict_bytes;
    const auto o = q.occupancy();
    e.occ_max = o.max_used; e.occ_mean = o.mean_used; e.occ_min_remaining = o.shards ? o.min_remaining : 0;
    e.mean_vro_shards = q.meanVroShards();
    return e;
}

std::string DeFlexStore::describeNet() const {
    std::ostringstream o;
    if (!cfg_.sp_nodes.empty()) {
        o << "REAL network: " << cfg_.sp_nodes.size() << " SP nodes (";
        for (size_t i = 0; i < cfg_.sp_nodes.size(); ++i) o << (i ? " " : "") << cfg_.sp_nodes[i];
        if (cfg_.shards_per_node) o << "), BLOCK placement: shard s on node ((s-1)/" << cfg_.shards_per_node << ") mod " << cfg_.sp_nodes.size();
        else o << "), shard s on node (s-1) mod " << cfg_.sp_nodes.size();
        if (cfg_.max_shards) o << ", max " << cfg_.max_shards << " shards";
        if (cfg_.rtt_ms > 0 || cfg_.bw_mbps > 0) o << "; PLUS emulated RTT=" << cfg_.rtt_ms << " ms BW=" << cfg_.bw_mbps;
        return o.str();
    }
    if (cfg_.rtt_ms <= 0 && cfg_.bw_mbps <= 0 && cfg_.qp_sp_rtt_ms <= 0) return "off (in-process only)";
    o << "SP<->storage RTT=" << cfg_.rtt_ms << " ms, BW="
      << (cfg_.bw_mbps > 0 ? std::to_string(cfg_.bw_mbps) + " Mbit/s" : std::string("inf"))
      << (cfg_.shared_nic ? " (shared NIC)" : " (one link per shard)")
      << ", write-back round " << (cfg_.charge_write_rtt ? "charged" : "overlapped")
      << ", bytes " << (cfg_.count_write_bytes ? "read+write" : "read only")
      << ", QP<->SP RTT=" << cfg_.qp_sp_rtt_ms << " ms";
    return o.str();
}

void DeFlexStore::load(const std::vector<std::pair<ObjectKey, std::string>>& rows) {
    Impl& m = *im_;
    DeFlexParams& P = m.P;
    const uint32_t C = cfg_.C;
    if (cfg_.reserve_keys) id_of_.reserve(std::max<uint64_t>(cfg_.reserve_keys, rows.size()));   // (11/09/26) no rehash mid-run
    P.eps_root = cfg_.eps_root; P.in_place = cfg_.in_place; P.shard_capacity = C; P.alpha_load = cfg_.alpha;
    P.sweep_per_epoch = cfg_.b; P.evict_every = cfg_.evict_every; P.eta = cfg_.eta; P.kappa = cfg_.kappa;
    P.record_bytes = cfg_.record_bytes;
    P.grow_max = cfg_.grow_max; P.alpha_grow = cfg_.alpha_grow; P.settle_ex = cfg_.settle_ex;
    const uint32_t cap_ins = static_cast<uint32_t>(std::floor(cfg_.alpha * 2.0 * C));
    if (cfg_.query_slots == 0) throw std::runtime_error("DeFlexStore: query_slots must be set");
    qmax_ = cfg_.q_max ? cfg_.q_max : std::min(cfg_.query_slots, cap_ins);
    if (qmax_ > cap_ins)
        throw std::runtime_error("DeFlexStore: q_max " + std::to_string(qmax_) + " > floor(alpha*2C) = " + std::to_string(cap_ins));
    lq_ = cfg_.query_slots + cfg_.b * cfg_.max_sweeping;
    P.q_max = qmax_;
    P.resolve_list_len = lq_;
    m.value_bytes = 4 + P.record_bytes;           // framed value
    m.leaves = nextPow2(std::max<uint32_t>(2, C / std::max<uint32_t>(1, cfg_.leaves_div)));
    m.key = channelKey(cfg_.seed);
    m.C0 = C; m.leaves0 = m.leaves;
    // public leaf count of a shard at g = 0 (RingCore: pow2 >= ceil(C / Z); Path: m.leaves)
    P.shard_leaves = cfg_.ring_shards ? std::max<uint32_t>(2, nextPow2((uint64_t(C) + cfg_.ring_Z - 1) / cfg_.ring_Z)) : m.leaves;

    const double per_shard = cfg_.init_fill * cfg_.alpha * C;
    s0_ = std::max<uint32_t>(2, nextPow2(static_cast<uint64_t>(std::ceil(double(rows.size()) / per_shard))));

    m.tr.sm = &m.shards;
    m.tr.parallel = cfg_.parallel_shards;
    m.ntr.sm = &m.shards;
    m.ntr.nodes = &m.nodes;
    m.ntr.per_node = cfg_.shards_per_node;
    if (!cfg_.sp_nodes.empty()) {
        m.net = true;
        for (const auto& hp : cfg_.sp_nodes) {
            const size_t c = hp.rfind(':');
            if (c == std::string::npos) throw std::runtime_error("DeFlexStore: SP node must be host:port, got " + hp);
            m.nodes.emplace_back(new dxnet::NodeClient(hp.substr(0, c), std::atoi(hp.c_str() + c + 1)));
        }
    }
    m.qp.configure(P, cfg_.seed * 7919 + 1);
    m.qp.setChannelKey(m.key);
    m.qp.setTransport(m.net ? static_cast<ShardTransport*>(&m.ntr) : static_cast<ShardTransport*>(&m.tr));
    m.qp.setIooProvisioner([this](uint32_t a, uint32_t b) {
        Impl& mm = *im_;
        if (cfg_.max_shards && std::max(a, b) > cfg_.max_shards)   // (11/08/26) every server is full
            throw std::runtime_error("CAPACITY_REACHED: IOO (" + std::to_string(a) + "," + std::to_string(b) +
                                     ") would exceed --max-shards " + std::to_string(cfg_.max_shards));
        // (11/05/26) IOOs activated after growth steps are built at the current capacity C_t
        const uint32_t g = mm.qp.growStep();
        mm.P.shard_capacity = mm.C0 << g; mm.leaves = mm.leaves0 << g;
        for (uint32_t id : {a, b}) { Shard& s = mm.make(id); mm.init(s, id, {}, cfg_); }
    });

    std::vector<uint32_t> ids;
    for (uint32_t i = 1; i <= s0_; ++i) ids.push_back(i);
    m.qp.bootstrapShards(ids);

    std::vector<uint32_t> keys;
    keys.reserve(rows.size());
    std::vector<const std::string*> val_of(rows.size() + 1, nullptr);
    for (const auto& r : rows) {
        if (id_of_.count(r.first)) throw std::runtime_error("DeFlexStore::load: duplicate key " + r.first.str());
        const uint32_t id = idFor(r.first, true);
        exists_[id] = 1;
        keys.push_back(id);
        std::string v = stripPad(r.second);
        if (v.size() > P.record_bytes)
            throw std::runtime_error("DeFlexStore::load: row " + r.first.str() + " has " + std::to_string(v.size()) +
                                     " B > record_bytes " + std::to_string(P.record_bytes));
        val_of[id] = &r.second;
    }
    auto layout = m.qp.planInitialLayout(keys);
    std::map<uint32_t, std::vector<std::pair<uint32_t, std::string>>> per;
    for (const auto& p : layout) per[p.shard].push_back({p.key, stripPad(*val_of[p.key])});
    for (uint32_t id : ids) m.make(id);

    // bulk-load the shards in parallel
    const unsigned hw = dxAvailableCpus();
    std::vector<std::thread> pool;
    std::atomic<size_t> next{0};
    std::vector<std::string> errs(hw);
    for (unsigned t = 0; t < std::min<unsigned>(hw, s0_); ++t)
        pool.emplace_back([&, t] {
            try {
                for (size_t i; (i = next++) < ids.size();) {
                    const uint32_t id = ids[i];
                    m.init(*m.shards.at(id), id, per[id], cfg_);
                }
            } catch (const std::exception& e) { errs[t] = e.what(); }
        });
    for (auto& th : pool) th.join();
    for (auto& e : errs) if (!e.empty()) throw std::runtime_error("DeFlexStore::load: " + e);

    m.qp.installInitialLayout(layout);
    m.qp.finishBootstrap();
    m.qp.resetCostStats();
}

ExecutionResult DeFlexStore::execute(const std::vector<Operat>& ops, uint32_t batch_size, bool pad) {
    using clk = std::chrono::steady_clock;
    const auto t0 = clk::now();
    Impl& m = *im_;
    ExecutionResult er;
    er.per_slot_results.assign(ops.size(), std::string{});
    ++st_.calls;
    const bool end_of_epoch = cfg_.ring_shards &&
        (cfg_.calls_per_epoch == 0 || (++m.calls_in_epoch % cfg_.calls_per_epoch) == 0);
    auto fail = [&](const std::string& why) {
        er.success = false; er.error_message = "DeFlexStore: " + why; ++st_.failed_calls;
        return er;
    };
    if (m.qp.recoveryRequired()) return fail("query proxy needs recovery after an earlier failure");

    // ── 1. validate + translate (atomic: nothing runs if any op is invalid) ──
    struct Slot { uint32_t key; QueryOp op; std::string val; };
    std::vector<Slot> slots;
    slots.reserve(ops.size());
    std::unordered_map<uint32_t, int> written;          // key -> slot, writes this call
    uint32_t inserts = 0, real = 0;
    std::vector<std::pair<ObjectKey, uint32_t>> fresh;  // new ids created by this call
    auto undoFresh = [&] {   // ids allocated for a batch that did not run
        for (auto it = fresh.rbegin(); it != fresh.rend(); ++it) {
            id_of_.erase(it->first);
            if (it->second + 1 == key_of_.size()) { key_of_.pop_back(); exists_.pop_back(); }
        }
        fresh.clear();
    };
    auto failU = [&](const std::string& why) { undoFresh(); return fail(why); };
    for (size_t i = 0; i < ops.size(); ++i) {
        const Operat& op = ops[i];
        if (op.is_dummy) { slots.push_back({kDummyBase + uint32_t(i), QueryOp::READ, {}}); continue; }
        const ObjectKey k = objectKeyOf(op);
        ++real;
        switch (op.type) {
        case OpType::READ: {
            const uint32_t id = idFor(k, false);
            slots.push_back({(id && exists_[id]) ? id : kDummyBase + uint32_t(i), QueryOp::READ, {}});
            break;
        }
        case OpType::UPDATE:
        case OpType::INSERT: {
            uint32_t id = idFor(k, false);
            const bool ex = id && exists_[id];
            if (op.type == OpType::UPDATE && !ex) return failU("UPDATE of unknown row " + k.str());
            if (!id) { id = idFor(k, true); fresh.push_back({k, id}); }
            std::string v = stripPad(op.data_value);
            if (v.size() > cfg_.record_bytes) return failU("value of " + k.str() + " longer than record_bytes");
            if (op.data_value.size() >= cfg_.record_bytes && op.data_value.find('\0') == std::string::npos)
                ++st_.truncated_values;                  // filled the whole width: maybe cut by fit()
            if (written.count(id)) return failU("two writes of " + k.str() + " in one batch");
            written[id] = int(i);
            const QueryOp qop = ex ? QueryOp::UPDATE : QueryOp::INSERT;
            if (qop == QueryOp::INSERT) ++inserts;
            slots.push_back({id, qop, std::move(v)});
            break;
        }
        default:
            return failU("DELETE is not used by TPC-C here (tombstones are UPDATEs)");
        }
    }
    if (inserts > qmax_) { return failU(std::to_string(inserts) + " inserts > q_max " + std::to_string(qmax_)); }

    // ── 1b. merge_writes: stage a write batch, merge it into the next call ──
    bool has_read = false;
    for (const auto& sl : slots) has_read |= (sl.op == QueryOp::READ && sl.key < kDummyBase);
    for (const auto& op : ops) has_read |= (!op.is_dummy && op.type == OpType::READ);
    if (cfg_.merge_writes && !written.empty() && !has_read) {
        if (!pending_.empty()) {                      // two write batches in a row: run the older one
            ExecutionResult f = flush();
            if (!f.success) { undoFresh(); return fail("flush: " + f.error_message); }
        }
        for (const auto& sl : slots) {
            if (sl.key >= kDummyBase) continue;
            pending_idx_[sl.key] = pending_.size();
            pending_.push_back({sl.key, int(sl.op), sl.val});
            if (sl.op == QueryOp::INSERT) ++st_.inserts; else ++st_.updates;
        }
        for (auto& kv : written) exists_[kv.first] = 1;   // staged rows exist from now on
        pending_pad_ = (pad && batch_size > 0)
            ? std::max<size_t>(batch_size, (pending_.size() + batch_size - 1) / batch_size * batch_size)
            : pending_.size();
        st_.real_ops += real;
        er.success = true;
        return er;                                    // acknowledged: staged in trusted QP memory
    }
    const size_t P = pending_.size();                 // staged writes merged into THIS epoch
    if (real == 0 && P == 0 && cfg_.skip_empty) {     // idle round: nothing is sent
        ++st_.skipped_empty;
        if (end_of_epoch) {                           // the epoch's buffered write-backs still go out
            const auto fo = m.flushAll(cfg_.async_flush);
            const uint64_t b = fo.slots * BatchPathORAM::slotBytes(m.value_bytes);
            double net = double(cfg_.charge_write_rtt ? fo.rounds : 0) * cfg_.rtt_ms;
            if (cfg_.bw_mbps > 0) net += 8.0 * double(b) / (cfg_.bw_mbps * 1e6) * 1e3;
            st_.slot_writes += fo.slots; st_.bytes += b; st_.net_ms += net; st_.compute_ms += fo.ms;
            st_.storage_rounds += cfg_.charge_write_rtt ? fo.rounds : 0;
            if (net > 0) std::this_thread::sleep_for(std::chrono::microseconds(static_cast<int64_t>(std::llround(net * 1000.0))));
        }
        er.success = true;
        er.total_dummy_ops_sent = 0;
        return er;
    }

    // ── 2. pad to a public size ────────────────────────────────────────────
    size_t target = slots.size();
    if (pad && batch_size > 0) target = std::max<size_t>(batch_size, (slots.size() + batch_size - 1) / batch_size * batch_size);
    if (P + (P ? pending_pad_ - P : 0) + target > cfg_.query_slots) {
        return failU(std::to_string(P + slots.size()) + " ops (padded " + std::to_string((P ? pending_pad_ : 0) + target) +
                     ") > query_slots " + std::to_string(cfg_.query_slots));
    }
    const size_t n_ops = ops.size();
    for (size_t j = slots.size(); j < target; ++j) slots.push_back({kDummyBase + uint32_t(j), QueryOp::READ, {}});
    if (P) {   // staged writes first (earlier timestamps), padded to their own public size
        std::vector<Slot> merged;
        merged.reserve(pending_pad_ + slots.size());
        for (const auto& pw : pending_) merged.push_back({pw.id, QueryOp(pw.op), pw.val});
        for (size_t j = P; j < pending_pad_; ++j) merged.push_back({kDummyBase + 0x08000000u + uint32_t(j), QueryOp::READ, {}});
        for (auto& sl : slots) merged.push_back(std::move(sl));
        slots.swap(merged);
        target = slots.size();
    }
    const size_t off = P ? pending_pad_ : 0;          // slot index of ops[0]

    EpochNode node;
    node.epoch_id = m.qp.currentEpochNumber();
    node.txns.resize(slots.size());
    DxThreadPool::global().parallelFor(slots.size(), [&](size_t i) {   // (10/25/26) parallel, values moved
        Txn& t = node.txns[i];
        t.client_id = 1; t.txn_id = uint32_t(i + 1); t.timestamp = i + 1;
        t.queries.resize(1);
        Query& q = t.queries[0];
        q.obj_key = slots[i].key; q.op = slots[i].op; q.val = std::move(slots[i].val); q.received = true; q.last_one = true;
    });

    // ── 3. one DeFlex epoch ────────────────────────────────────────────────
    m.rec().clearRounds();
    QueryProxy::EpochOutcome out;
    const auto t_run0 = clk::now();
    try {
        out = m.qp.runEpoch(node);
    } catch (const std::exception& e) {
        return failU(std::string("DeFlex epoch failed: ") + e.what());
    }
    if (!out.dedup.aborted.empty()) return fail("DeFlex aborted a txn in validation (unexpected)");
    const auto t1 = clk::now();
    const double run_ms = std::chrono::duration<double, std::milli>(t1 - t_run0).count();

    // ── 4. results ─────────────────────────────────────────────────────────
    for (size_t i = 0; i < n_ops; ++i) {
        const Slot& sl = slots[off + i];
        if (sl.op != QueryOp::READ || sl.key >= kDummyBase) continue;
        auto pw = pending_idx_.find(sl.key);
        if (pw != pending_idx_.end()) { er.per_slot_results[i] = pending_[pw->second].val; continue; }   // staged row
        auto it = out.pre_epoch_values.find(sl.key);
        if (it == out.pre_epoch_values.end()) return fail("no value returned for " + key_of_[sl.key].str());
        er.per_slot_results[i] = it->second;
    }
    for (auto& kv : written) exists_[kv.first] = 1;
    for (size_t i = 0; i < n_ops; ++i) {
        if (ops[i].is_dummy) continue;
        if (ops[i].type == OpType::READ) ++st_.reads;
        else if (slots[off + i].op == QueryOp::INSERT) ++st_.inserts;
        else ++st_.updates;
    }
    pending_.clear(); pending_idx_.clear(); pending_pad_ = 0;

    // ── 5. per-round profile + network cost of this epoch ──────────────────
    DeFlexEpochProfile pf;
    pf.call = st_.calls; pf.write_call = !written.empty() || P > 0; pf.real = real + uint32_t(P); pf.padded = uint32_t(target);
    pf.evicted = out.evicted; pf.shards = m.shards.size();
    pf.run_ms = run_ms;
    const uint64_t slot_b = BatchPathORAM::slotBytes(m.value_bytes);
    uint64_t rounds = 0, bytes_sum = 0, batch_seen = 0;
    double rounds_ms = 0;
    for (auto& rp : m.rec().rounds) {
        RoundRec& r = *rp;
        const double wall = std::chrono::duration<double, std::milli>(r.last_recv - r.first_send).count();
        rounds_ms += wall;
        uint64_t rt = 0, bsum = 0, bmax = 0;
        for (const Snap& d : r.deltas) {
            const uint64_t moved = (d.sr + (cfg_.count_write_bytes ? d.sw : 0)) * slot_b;
            rt = std::max<uint64_t>(rt, d.rr + (cfg_.charge_write_rtt ? d.wr : 0));
            bsum += moved; bmax = std::max(bmax, moved);
            st_.slot_reads += d.sr; st_.slot_writes += d.sw;
        }
        double net = double(rt) * cfg_.rtt_ms;
        if (cfg_.bw_mbps > 0) net += 8.0 * double(cfg_.shared_nic ? bsum : bmax) / (cfg_.bw_mbps * 1e6) * 1e3;
        rounds += rt; bytes_sum += bsum;
        if (r.op == ProxyOp::PROBE_POSMAP) { pf.resolve_ms += wall; pf.resolve_sp_max_ms += r.max_handler_ms; }
        else if (r.op == ProxyOp::BATCH_EXEC && batch_seen++ == 0) {
            pf.contacted = uint32_t(r.deltas.size());
            pf.access_ms += wall; pf.access_sp_max_ms += r.max_handler_ms;
            pf.net_access_ms += net; pf.bytes_access += bsum; pf.storage_rounds_access += rt;
        } else if (r.op == ProxyOp::BATCH_EXEC) {
            pf.evict_ms += wall; pf.evict_sp_max_ms += r.max_handler_ms;
            pf.net_evict_ms += net; pf.bytes_evict += bsum; pf.storage_rounds_evict += rt;
        } else { pf.control_ms += wall; pf.net_other_ms += net; pf.bytes_other += bsum; }
    }
    for (auto& kv : m.shards)
        if (kv.second->oram) st_.peak_shard_stash = std::max<uint64_t>(st_.peak_shard_stash, kv.second->oram->stats().peak_stash);
    if (m.net) st_.peak_shard_stash = std::max<uint64_t>(st_.peak_shard_stash, m.ntr.peak_stash);
    pf.qp_plan_ms = std::max(0.0, run_ms - rounds_ms);
    {
        const auto& ph = m.qp.lastPhaseTimes();
        pf.qp_provision = ph.provision; pf.qp_resolve_build = ph.resolve_build; pf.qp_resolve_round = ph.resolve_round;
        pf.qp_dedup = ph.dedup; pf.qp_plan = ph.plan; pf.qp_access_round = ph.access_round; pf.qp_apply = ph.apply;
        pf.qp_evict_plan = ph.evict_plan; pf.qp_evict_round = ph.evict_round; pf.qp_evict_finish = ph.evict_finish;
        pf.qp_stash = ph.stash_size; pf.qp_probes = ph.probes; pf.qp_plan_ops = ph.plan_ops;
    }
    if (end_of_epoch) {                               // ring shards: the epoch's write-back
        const auto fo = m.flushAll(cfg_.async_flush);
        const uint64_t b = fo.slots * slot_b;
        double net = double(cfg_.charge_write_rtt ? fo.rounds : 0) * cfg_.rtt_ms;
        if (cfg_.bw_mbps > 0) net += 8.0 * double(b) / (cfg_.bw_mbps * 1e6) * 1e3;
        pf.evict_ms += fo.ms; pf.net_evict_ms += net; pf.bytes_evict += b;
        pf.storage_rounds_evict += cfg_.charge_write_rtt ? fo.rounds : 0;
        rounds += cfg_.charge_write_rtt ? fo.rounds : 0; bytes_sum += b;
        st_.slot_writes += fo.slots;
        st_.compute_ms += fo.ms;
    }
    const uint64_t qps_rounds = 2 + (out.evicted ? 1 : 0);
    pf.net_qpsp_ms = double(qps_rounds) * cfg_.qp_sp_rtt_ms;
    const double delay = pf.net_access_ms + pf.net_evict_ms + pf.net_other_ms + pf.net_qpsp_ms;
    if (delay > 0) std::this_thread::sleep_for(std::chrono::microseconds(static_cast<int64_t>(std::llround(delay * 1000.0))));
    pf.total_ms = std::chrono::duration<double, std::milli>(clk::now() - t0).count();
    profile_.push_back(pf);

    st_.storage_rounds += rounds;
    st_.qp_sp_rounds += qps_rounds;
    st_.bytes += bytes_sum;
    st_.net_ms += delay;
    st_.compute_ms += std::chrono::duration<double, std::milli>(t1 - t0).count();
    st_.real_ops += real;
    st_.pad_ops += target - real - P;
    st_.evictions += out.evicted ? 1 : 0;
    st_.peak_qp_stash = std::max<uint64_t>(st_.peak_qp_stash, m.qp.stash().size());

    er.success = true;
    er.total_real_ops_sent = real + P;
    er.total_dummy_ops_sent = target - real - P;
    er.total_batches_sent = 1;
    er.total_elapsed_ms = std::chrono::duration<double, std::milli>(clk::now() - t0).count();
    return er;
}

ExecutionResult DeFlexStore::flush() {
    if (pending_.empty()) { ExecutionResult er; er.success = true; return er; }
    return execute({}, 0, false);                      // the staged batch, padded to its size
}

bool DeFlexStore::peek(const ObjectKey& k, std::string& v) const {
    auto it = id_of_.find(k);
    if (it == id_of_.end() || !exists_[it->second]) return false;
    const uint32_t id = it->second;
    auto pw = pending_idx_.find(id);
    if (pw != pending_idx_.end()) { v = pending_[pw->second].val; return true; }
    auto st = im_->qp.stash().find(id);
    if (st != im_->qp.stash().end() && st->second.val_known) { v = st->second.val; return true; }
    if (im_->net) {
        auto r = im_->peekNet({id});
        if (r[0].first) { v = r[0].second; return true; }
        return false;
    }
    for (auto& kv : im_->shards)
        if (kv.second->sp && kv.second->sp->peekValue(id, v)) return true;
    return false;
}

std::vector<std::pair<ObjectKey, std::string>> DeFlexStore::dumpAll() const {
    std::vector<std::pair<ObjectKey, std::string>> out;
    if (im_->net) {   // trusted QP state first, then one batched lookup per node
        std::vector<uint32_t> remote;
        std::vector<std::pair<uint32_t, std::string>> local;
        for (uint32_t id = 1; id < key_of_.size(); ++id) {
            if (!exists_[id]) continue;
            auto pw = pending_idx_.find(id);
            if (pw != pending_idx_.end()) { local.push_back({id, pending_[pw->second].val}); continue; }
            auto st = im_->qp.stash().find(id);
            if (st != im_->qp.stash().end() && st->second.val_known) { local.push_back({id, st->second.val}); continue; }
            remote.push_back(id);
        }
        std::vector<std::pair<uint32_t, std::string>> all = local;
        const size_t chunk = 200000;
        for (size_t i = 0; i < remote.size(); i += chunk) {
            std::vector<uint32_t> part(remote.begin() + i, remote.begin() + std::min(remote.size(), i + chunk));
            auto r = im_->peekNet(part);
            for (size_t j = 0; j < part.size(); ++j) if (r[j].first) all.push_back({part[j], std::move(r[j].second)});
        }
        std::sort(all.begin(), all.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
        for (auto& kv : all) out.push_back({key_of_[kv.first], std::move(kv.second)});
        return out;
    }
    for (uint32_t id = 1; id < key_of_.size(); ++id) {
        if (!exists_[id]) continue;
        std::string v;
        if (peek(key_of_[id], v)) out.push_back({key_of_[id], v});
    }
    return out;
}
