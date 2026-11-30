#include <malloc.h>
// DpOramStore.cpp — see DpOramStore.h.
#include "DpOramStore.h"
#include "DxThreadPool.h"

#include "BatchPathORAM.h"
#include "BatchRingORAM.h"
#include "PathServerProxy.h"
#include "Proxy_Protocol.h"
#include "NetClient.h"
#include "ShardHost.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <deque>
#include <future>
#include <iostream>
#include <mutex>
#include <random>
#include <sstream>
#include <stdexcept>
#include <thread>

namespace {

using clk = std::chrono::steady_clock;
double msSince(clk::time_point t) { return std::chrono::duration<double, std::milli>(clk::now() - t).count(); }

ChannelKey channelKey(uint64_t seed) {   // same derivation as DeFlexStore (shared key with the SP nodes)
    ChannelKey k{};
    uint64_t x = seed * 0x9E3779B97F4A7C15ull + 0x5851F42D4C957F2Dull;
    for (size_t i = 0; i < k.size(); ++i) { x ^= x >> 33; x *= 0xFF51AFD7ED558CCDull; k[i] = uint8_t(x >> 56); }
    return k;
}
uint32_t nextPow2(uint64_t x) { uint32_t p = 1; while (p < x) p <<= 1; return p; }
std::string stripPad(std::string v) { const size_t z = v.find('\0'); if (z != std::string::npos) v.resize(z); return v; }

struct Delta { uint64_t rr = 0, wr = 0, sr = 0, sw = 0; };

}  // namespace

struct DpOramStore::Impl {
    // ── shards ──────────────────────────────────────────────────────────
    struct Shard {
        std::unique_ptr<ShardORAM>       oram;
        std::unique_ptr<PathServerProxy> sp;
        std::mutex mu;
    };
    std::vector<std::unique_ptr<Shard>> shards;          // index = shard id (0 unused)
    bool net = false;
    std::vector<std::unique_ptr<dxnet::NodeClient>> nodes;
    uint32_t per_node = 0;            // (11/08/26) 0 = round robin, k = block placement (k shards per node)
    size_t nodeOf(uint32_t s) const { return (per_node ? size_t(s - 1) / per_node : size_t(s - 1)) % nodes.size(); }
    ChannelKey key{};
    uint32_t value_bytes = 0, leaves = 0, slot = 0;     // slot = record_bytes (wire value slot)
    uint64_t peak_shard_stash = 0;

    // ── Root ORAM client state (QP, trusted) ───────────────────────────
    std::vector<uint32_t> pos;        // id -> assigned subtree / shard (Root ORAM position map)
    std::vector<uint8_t>  in_stash;   // id -> waiting in the QP stash for pos[id]
    std::vector<std::string> stash_val;
    std::vector<std::deque<uint32_t>> pending;   // shard -> ids waiting for it (lazy: re-check pos / in_stash)
    std::vector<uint32_t> occ;        // records stored on each shard
    size_t stash_n = 0;
    std::mt19937_64 rng;
    std::uniform_real_distribution<double> u01{0.0, 1.0};
    // counters (cumulative)
    uint64_t remaps = 0, stays = 0, retains = 0, wb_real = 0, wb_dummy = 0, acc_real = 0, acc_dummy = 0, sp_ops = 0;
    uint64_t access_bytes = 0;
    uint64_t epoch = 0;
    // (11/05/26) growth
    uint32_t Ct = 0, C0 = 0, leaves0 = 0, g = 0;
    uint64_t grows = 0, reparts = 0;
    double   stall_ms = 0;

    // one round: send a sealed message to each listed shard, collect replies
    struct Round { double wall_ms = 0, max_handler_ms = 0; std::vector<Delta> deltas; };
    Round round(ProxyOp op, const std::vector<std::pair<uint32_t, std::string>>& msgs,
                std::vector<std::string>& replies, ProxyOp want) {
        Round R;
        replies.assign(msgs.size(), std::string());
        const auto t0 = clk::now();
        if (net) {
            for (const auto& m : msgs)
                nodes[nodeOf(m.first)]->send(dxnet::MsgType::SHARD_MSG, m.first, std::string(1, char(uint8_t(int8_t(op)))), m.second);
            for (size_t i = 0; i < msgs.size(); ++i) {
                dxnet::Frame f = nodes[nodeOf(msgs[i].first)]->wait(msgs[i].first);
                dxnet::Reader r(f.body);
                const ProxyOp rop = ProxyOp(int8_t(r.u8()));
                const double ms = r.f64();
                Delta d; d.rr = r.u64(); d.wr = r.u64(); d.sr = r.u64(); d.sw = r.u64();
                peak_shard_stash = std::max<uint64_t>(peak_shard_stash, r.u64());
                if (rop != want) throw std::runtime_error("DpOramStore: unexpected reply opcode");
                replies[i] = decryptBuffer(f.body.substr(r.p), key, want);
                R.max_handler_ms = std::max(R.max_handler_ms, ms);
                R.deltas.push_back(d);
            }
        } else {
            std::vector<double> ms(msgs.size());
            std::vector<Delta> ds(msgs.size());
            std::vector<std::string> err(msgs.size());
            DxThreadPool::global().parallelFor(msgs.size(), [&](size_t i) {
                try {
                    Shard& sh = *shards.at(msgs[i].first);
                    std::lock_guard<std::mutex> g(sh.mu);
                    const auto& a = sh.oram->stats();
                    const Delta before{a.read_round_trips, a.write_round_trips, a.slot_reads, a.slot_writes};
                    const auto t = clk::now();
                    auto rep = sh.sp->handleSealed(op, msgs[i].second);
                    ms[i] = msSince(t);
                    const auto& b = sh.oram->stats();
                    ds[i] = Delta{b.read_round_trips - before.rr, b.write_round_trips - before.wr,
                                  b.slot_reads - before.sr, b.slot_writes - before.sw};
                    if (rep.first != want) throw std::runtime_error("unexpected reply opcode");
                    replies[i] = decryptBuffer(rep.second, key, want);
                } catch (const std::exception& e) { err[i] = e.what(); }
            });
            for (auto& e : err) if (!e.empty()) throw std::runtime_error("DpOramStore: shard: " + e);
            for (size_t i = 0; i < msgs.size(); ++i) { R.max_handler_ms = std::max(R.max_handler_ms, ms[i]); R.deltas.push_back(ds[i]); }
            for (auto& sp : shards) if (sp && sp->oram) peak_shard_stash = std::max<uint64_t>(peak_shard_stash, sp->oram->stats().peak_stash);
        }
        R.wall_ms = msSince(t0);
        return R;
    }

    // ring shards: write back every shard's buffered buckets (DeFlexStore::Impl::flushAll, same cadence)
    struct FlushOut { double ms = 0; uint64_t slots = 0, rounds = 0; };
    FlushOut flushAll(bool async) {
        FlushOut o;
        const auto t0 = clk::now();
        if (net) {
            const std::string body(1, async ? char(1) : char(0));
            for (auto& n : nodes) n->send(dxnet::MsgType::FLUSH, dxnet::kNode, std::string(), body);
            for (auto& n : nodes) {
                dxnet::Frame f = n->wait(dxnet::kNode);
                dxnet::Reader r(f.body);
                r.f64(); o.slots += r.u64(); o.rounds = std::max<uint64_t>(o.rounds, r.u64());
            }
            o.ms = msSince(t0);
            return o;
        }
        std::vector<Shard*> v;
        for (auto& s : shards) if (s && s->oram) v.push_back(s.get());
        std::vector<uint64_t> sw0(v.size()), wr0(v.size());
        for (size_t i = 0; i < v.size(); ++i) { sw0[i] = v[i]->oram->stats().slot_writes; wr0[i] = v[i]->oram->stats().write_round_trips; }
        if (async) {
            std::vector<BatchRingORAM*> rings(v.size(), nullptr);
            std::vector<std::shared_ptr<RingCore::FlushJob>> jobs(v.size());
            DxThreadPool::global().parallelFor(v.size(), [&](size_t i) {
                std::lock_guard<std::mutex> g(v[i]->mu);
                rings[i] = dynamic_cast<BatchRingORAM*>(v[i]->oram.get());
                if (rings[i]) jobs[i] = rings[i]->beginFlushAsync();
            });
            for (size_t i = 0; i < v.size(); ++i) if (rings[i]) o.slots += rings[i]->stats().slot_writes - sw0[i];
            DxThreadPool::background().submit([rings, jobs] {
                DxThreadPool::background().parallelFor(jobs.size(), [&](size_t i) {
                    if (jobs[i]) rings[i]->encryptJob(*jobs[i], DxThreadPool::background());
                });
            });
            o.ms = msSince(t0);
            return o;
        }
        DxThreadPool::global().parallelFor(v.size(), [&](size_t i) {
            std::lock_guard<std::mutex> g(v[i]->mu);
            v[i]->oram->flushEpoch();
        });
        for (size_t i = 0; i < v.size(); ++i) {
            o.slots += v[i]->oram->stats().slot_writes - sw0[i];
            o.rounds = std::max<uint64_t>(o.rounds, v[i]->oram->stats().write_round_trips - wr0[i]);
        }
        o.ms = msSince(t0);
        return o;
    }

    dxnet::ShardSpec spec(const DeFlexStoreConfig& c) const {
        dxnet::ShardSpec s;
        s.ring = c.ring_shards ? 1 : 0; s.ring_Z = c.ring_Z; s.ring_S = c.ring_S; s.ring_A = c.ring_A;
        s.path_Z = c.Z; s.leaves = leaves; s.cache_levels = c.cache_levels;
        s.capacity = Ct; s.value_bytes = value_bytes; s.record_bytes = c.record_bytes;
        s.threads = c.sp_threads; s.seed = c.seed; s.key = key;
        return s;
    }
    void initShard(uint32_t id, const std::vector<std::pair<uint32_t, std::string>>& recs, const DeFlexStoreConfig& c) {
        if (net) {
            std::string body;
            spec(c).put(body);
            dxnet::putU32(body, uint32_t(recs.size()));
            for (const auto& r : recs) { dxnet::putU32(body, r.first); dxnet::putStr(body, r.second); }
            dxnet::NodeClient& n = *nodes[nodeOf(id)];
            n.send(dxnet::MsgType::CREATE_SHARD, id, std::string(), body);
            n.wait(id);
            return;
        }
        Shard& s = *shards.at(id);
        uint32_t L = 0; while ((1u << L) < leaves) ++L;
        if (c.ring_shards) {
            RingCore::Config rc;
            rc.Z = c.ring_Z; rc.S = c.ring_S; rc.A = c.ring_A;
            rc.capacity = Ct; rc.value_bytes = value_bytes;
            rc.threads = c.sp_threads; rc.seed = c.seed * 1000003ull + id;
            s.oram.reset(new BatchRingORAM(rc));
        } else {
            s.oram.reset(new BatchPathORAM(Ct, c.Z, value_bytes, leaves, 0, c.sp_threads, nullptr, std::min(c.cache_levels, L)));
        }
        PathServerProxy::bulkBootstrap(*s.oram, recs);
        s.sp.reset(new PathServerProxy(id, s.oram.get()));
        s.sp->setChannelKey(key);
        s.sp->setFixedValueBytes(c.record_bytes);
    }
    bool peekShard(uint32_t s, uint32_t id, std::string& v) const {
        if (net) {
            std::string req;
            dxnet::putU32(req, 1); dxnet::putU32(req, id);
            dxnet::Frame f = nodes[nodeOf(s)]->call(dxnet::MsgType::PEEK, req);
            dxnet::Reader r(f.body);
            if (r.u32() < 1 || !r.u8()) return false;
            v = r.str();
            return true;
        }
        return shards.at(s)->sp->peekValue(id, v);
    }
};

DpOramStore::DpOramStore(const DpOramConfig& cfg) : im_(new Impl()), cfg_(cfg) {
    if (cfg_.base.record_bytes == 0) throw std::runtime_error("DpOramStore: record_bytes must be set");
}
DpOramStore::~DpOramStore() {
    if (im_->net) {
        for (auto& n : im_->nodes) { try { n->call(dxnet::MsgType::SHUTDOWN, std::string()); } catch (...) {} }
        im_->nodes.clear();
        return;
    }
    for (auto& s : im_->shards)
        if (s) if (auto* r = dynamic_cast<BatchRingORAM*>(s->oram.get())) r->waitFlush();
}

size_t DpOramStore::stashSize() const { return im_->stash_n; }

std::string DpOramStore::describeNet() const {
    const auto& c = cfg_.base;
    std::ostringstream o;
    if (!c.sp_nodes.empty()) {
        o << "REAL network: " << c.sp_nodes.size() << " SP nodes (";
        for (size_t i = 0; i < c.sp_nodes.size(); ++i) o << (i ? " " : "") << c.sp_nodes[i];
        if (c.shards_per_node) o << "), BLOCK placement: shard s on node ((s-1)/" << c.shards_per_node << ") mod " << c.sp_nodes.size();
        else o << "), shard s on node (s-1) mod " << c.sp_nodes.size();
        if (c.max_shards) o << ", max " << c.max_shards << " shards";
        o << ", repartition step " << (cfg_.repart_add ? "S+" + std::to_string(cfg_.repart_add) : std::string("2S"));
        return o.str();
    }
    return "off (in-process only)";
}

void DpOramStore::load(const std::vector<std::pair<ObjectKey, std::string>>& rows) {
    Impl& m = *im_;
    const DeFlexStoreConfig& c = cfg_.base;
    if (c.reserve_keys) id_of_.reserve(std::max<uint64_t>(c.reserve_keys, rows.size()));   // (11/09/26) no rehash mid-run
    // S = 2^I chosen exactly like DeFlexStore::load picks S0, so --shards E gives S = E with the same C
    const double per_shard = c.init_fill * c.alpha * c.C;
    S_ = std::max<uint32_t>(2, nextPow2(uint64_t(std::ceil(double(rows.size()) / per_shard))));
    if (cfg_.init_shards) S_ = std::max<uint32_t>(2, cfg_.init_shards);   // (11/08/26)
    const double r = std::exp(c.eps_root / 2.0);
    p_move_ = double(S_) / (double(S_) - 1.0 + r);       // Root ORAM pValue at subtree granularity
    m.value_bytes = 4 + c.record_bytes;
    m.slot = c.record_bytes;
    m.leaves = nextPow2(std::max<uint32_t>(2, c.C / std::max<uint32_t>(1, c.leaves_div)));
    m.Ct = m.C0 = c.C; m.leaves0 = m.leaves;
    m.key = channelKey(c.seed);
    m.rng.seed(c.seed * 104729 + 17);
    m.per_node = c.shards_per_node;
    if (!c.sp_nodes.empty()) {
        m.net = true;
        for (const auto& hp : c.sp_nodes) {
            const size_t k = hp.rfind(':');
            if (k == std::string::npos) throw std::runtime_error("DpOramStore: SP node must be host:port, got " + hp);
            m.nodes.emplace_back(new dxnet::NodeClient(hp.substr(0, k), std::atoi(hp.c_str() + k + 1)));
        }
    }
    m.shards.resize(S_ + 1);
    for (uint32_t s = 1; s <= S_; ++s) m.shards[s].reset(new Impl::Shard());
    m.pending.resize(S_ + 1);
    m.occ.assign(S_ + 1, 0);

    // initial layout: every record on a uniform subtree (Root ORAM: uniform initial leaves)
    const size_t n = rows.size();
    m.pos.assign(n + 1, 0); m.in_stash.assign(n + 1, 0); m.stash_val.assign(n + 1, std::string());
    std::vector<std::vector<std::pair<uint32_t, std::string>>> per(S_ + 1);
    std::uniform_int_distribution<uint32_t> pick(1, S_);
    for (size_t i = 0; i < n; ++i) {
        if (id_of_.count(rows[i].first)) throw std::runtime_error("DpOramStore::load: duplicate key");
        const uint32_t id = uint32_t(i + 1);
        id_of_.emplace(rows[i].first, id);
        const uint32_t s = pick(m.rng);
        m.pos[id] = s;
        std::string v = stripPad(rows[i].second);
        if (v.size() > c.record_bytes) throw std::runtime_error("DpOramStore::load: value longer than record_bytes");
        per[s].push_back({id, std::move(v)});
    }
    for (uint32_t s = 1; s <= S_; ++s) {
        m.occ[s] = uint32_t(per[s].size());
        if (per[s].size() > c.C) throw std::runtime_error("DpOramStore::load: shard over capacity");
    }
    const unsigned hw = std::max(1u, dxAvailableCpus());
    std::vector<std::thread> pool;
    std::atomic<uint32_t> next{1};
    std::vector<std::string> errs(hw);
    for (unsigned t = 0; t < std::min<unsigned>(hw, S_); ++t)
        pool.emplace_back([&, t] {
            try { for (uint32_t s; (s = next++) <= S_;) m.initShard(s, per[s], c); }
            catch (const std::exception& e) { errs[t] = e.what(); }
        });
    for (auto& th : pool) th.join();
    for (auto& e : errs) if (!e.empty()) throw std::runtime_error("DpOramStore::load: " + e);
    std::cout << "[dporam] Root ORAM over S=" << S_ << " subtrees (shards), C=" << c.C << ", eps=" << c.eps_root
              << ": pValue=" << p_move_ << " (stay prob " << r / (r + S_ - 1.0) << "), write-back " << cfg_.writeback
              << " per access, pad " << cfg_.pad << ", " << (c.ring_shards ? "Ring" : "Path") << " ORAM shards\n";
}

ExecutionResult DpOramStore::execute(const std::vector<Operat>& ops, uint32_t batch_size, bool pad) {
    const auto t0 = clk::now();
    Impl& m = *im_;
    const DeFlexStoreConfig& c = cfg_.base;
    ExecutionResult er;
    er.per_slot_results.assign(ops.size(), std::string());
    ++st_.calls;
    {   // (11/05/26) counter-driven growth before planning (N = records incl. this call's new inserts)
        uint64_t q = 0;
        for (const Operat& op : ops)
            if (!op.is_dummy && op.type == OpType::INSERT) { ObjectKey k; k.table_id = op.table_id; k.logical_id = op.logical_id; if (!id_of_.count(k)) ++q; }
        try { growIfNeeded(id_of_.size() + q); }
        catch (const std::exception& e) {
            er.success = false;
            er.error_message = std::string(e.what()).rfind("CAPACITY_REACHED", 0) == 0 ? std::string(e.what()) : std::string("DpOramStore growth: ") + e.what();
            ++st_.failed_calls; return er;
        }
    }
    const uint64_t E = ++m.epoch;
    std::uniform_int_distribution<uint32_t> pick(1, S_);

    // ── 1. plan the accesses (Root ORAM access + update_pos per op) ─────────
    struct Acc { uint32_t shard = 0, idx = 0; uint32_t id = 0; size_t op = 0; uint8_t kind = 0; };   // kind 0 dummy,1 retain,2 extract,3 stash
    std::vector<std::vector<WireOp>> batch(S_ + 1);
    std::vector<uint32_t> n_access(S_ + 1, 0);
    std::vector<Acc> acc;
    acc.reserve(ops.size());
    uint32_t real = 0;
    for (size_t i = 0; i < ops.size(); ++i) {
        const Operat& op = ops[i];
        if (op.is_dummy) continue;
        if (op.type == OpType::DELETE)
            { er.success = false; er.error_message = "DpOramStore: DELETE not supported"; return er; }
        ObjectKey k; k.table_id = op.table_id; k.logical_id = op.logical_id;
        auto it = id_of_.find(k);
        if (it == id_of_.end() && op.type == OpType::INSERT) {
            // (11/05/26) INSERT of a new key: uniform subtree s0, one dummy access slot on s0 (hides the
            // operation type), Root ORAM update_pos from s0, then the record waits in the QP stash and is
            // written back by the write-back ops of a later access to its target subtree.
            const uint32_t id = uint32_t(m.pos.size());
            id_of_.emplace(k, id);
            m.pos.push_back(0); m.in_stash.push_back(0); m.stash_val.emplace_back();
            ++real; ++st_.inserts;
            const uint32_t s0 = pick(m.rng);
            const uint32_t nw = (m.u01(m.rng) < p_move_) ? pick(m.rng) : s0;
            ++m.remaps; if (nw == s0) ++m.stays;
            m.pos[id] = nw; m.in_stash[id] = 1; ++m.stash_n;
            m.stash_val[id] = stripPad(op.data_value);
            m.pending[nw].push_back(id);
            WireOp w; w.op = uint8_t(WireOpCode::EXTRACT); w.is_dummy = true; w.key = 0;
            Acc a; a.shard = s0; a.id = id; a.op = i; a.kind = 3; ++m.acc_dummy;
            a.idx = uint32_t(batch[s0].size());
            batch[s0].push_back(std::move(w));
            ++n_access[s0];
            acc.push_back(a);
            continue;
        }
        if (it == id_of_.end()) {
            if (op.type == OpType::READ) {                     // READ of an unknown key returns "": one dummy access slot
                ++real; const uint32_t sd = pick(m.rng);
                WireOp w; w.op = uint8_t(WireOpCode::EXTRACT); w.is_dummy = true;
                batch[sd].push_back(std::move(w)); ++n_access[sd]; ++m.acc_dummy;
                continue;
            }
            er.success = false; er.error_message = "DpOramStore: unknown key"; return er;
        }
        const uint32_t id = it->second;
        ++real;
        const uint32_t s = m.pos[id];
        const uint32_t nw = (m.u01(m.rng) < p_move_) ? pick(m.rng) : s;   // update_pos
        ++m.remaps; if (nw == s) ++m.stays;
        const bool upd = op.type != OpType::READ;   // UPDATE, or INSERT of an existing key
        const std::string val = upd ? stripPad(op.data_value) : std::string();
        WireOp w; w.key = id;
        Acc a; a.shard = s; a.id = id; a.op = i;
        if (!m.in_stash[id]) {
            if (nw == s) {                                         // stays in its subtree: read / write in place
                w.op = uint8_t(upd ? WireOpCode::RETAIN_WRITE : WireOpCode::RETAIN_READ);
                if (upd) w.val = val;
                a.kind = 1; ++m.retains; ++m.acc_real;
            } else {                                               // leaves the subtree: into the QP stash
                w.op = uint8_t(WireOpCode::EXTRACT);
                a.kind = 2; ++m.acc_real;
                m.pos[id] = nw;
                if (upd) m.stash_val[id] = val;
            }
        } else {                                                   // already in the stash: read its assigned path
            w.op = uint8_t(WireOpCode::EXTRACT); w.is_dummy = true; w.key = 0;
            a.kind = 3; ++m.acc_dummy;
            if (!upd) er.per_slot_results[i] = m.stash_val[id];
            else m.stash_val[id] = val;
            if (nw != s) { m.pos[id] = nw; m.pending[nw].push_back(id); }
        }
        a.idx = uint32_t(batch[s].size());
        batch[s].push_back(std::move(w));
        ++n_access[s];
        acc.push_back(a);
    }
    // pad to the public epoch size with dummy accesses on uniform subtrees
    size_t target = real;
    if (pad && cfg_.pad && batch_size > 0) target = std::max<size_t>(batch_size, (real + batch_size - 1) / batch_size * batch_size);
    for (size_t j = real; j < target; ++j) {
        const uint32_t s = pick(m.rng);
        WireOp w; w.op = uint8_t(WireOpCode::EXTRACT); w.is_dummy = true;
        batch[s].push_back(std::move(w));
        ++n_access[s]; ++m.acc_dummy;
    }
    // ── 2. path write-back: W WRITE ops per access op (stash records waiting for that shard) ──
    std::vector<std::vector<uint32_t>> written(S_ + 1);
    for (uint32_t s = 1; s <= S_; ++s) {
        const uint32_t slots = n_access[s] * cfg_.writeback;
        auto& q = m.pending[s];
        for (uint32_t j = 0; j < slots; ++j) {
            uint32_t id = 0;
            while (!q.empty()) {                                   // lazy queue: skip stale entries
                const uint32_t x = q.front(); q.pop_front();
                if (m.in_stash[x] == 1 && m.pos[x] == s) { id = x; break; }   // 2 = already written this epoch
            }
            WireOp w; w.op = uint8_t(WireOpCode::WRITE);
            if (id) {
                if (m.occ[s] >= m.Ct) { q.push_front(id); id = 0; }  // shard full: keep it in the stash
            }
            if (id) { w.key = id; w.val = m.stash_val[id]; written[s].push_back(id); ++m.wb_real; ++m.occ[s]; m.in_stash[id] = 2; }
            else { w.is_dummy = true; ++m.wb_dummy; }
            batch[s].push_back(std::move(w));
        }
    }
    // ── 3. one access round (all contacted shards in parallel) ──────────────
    std::vector<std::pair<uint32_t, std::string>> msgs;
    std::vector<uint32_t> contacted;
    const auto t_seal = clk::now();
    for (uint32_t s = 1; s <= S_; ++s) {
        if (batch[s].empty()) continue;
        m.sp_ops += batch[s].size();
        std::string plain = encodeEpoch(E) + serializeBatch(batch[s], m.slot);
        std::string sealed = encryptBuffer(plain, m.key, ProxyOp::BATCH_EXEC);
        m.access_bytes += sealed.size();
        msgs.push_back({s, std::move(sealed)});
        contacted.push_back(s);
    }
    const double plan_ms = std::chrono::duration<double, std::milli>(t_seal - t0).count();
    std::vector<std::string> replies;
    Impl::Round R;
    try { R = m.round(ProxyOp::BATCH_EXEC, msgs, replies, ProxyOp::BATCH_REPLY); }
    catch (const std::exception& e) { er.success = false; er.error_message = e.what(); ++st_.failed_calls; return er; }
    // ── 4. apply replies ───────────────────────────────────────────────────
    std::vector<std::vector<WireResult>> res(S_ + 1);
    for (size_t i = 0; i < contacted.size(); ++i) res[contacted[i]] = deserializeBatchReply(replies[i], m.slot);
    for (const Acc& a : acc) {
        if (a.kind == 3 || a.kind == 0) continue;
        const auto& rv = res[a.shard];
        if (a.idx >= rv.size()) { er.success = false; er.error_message = "DpOramStore: short reply"; return er; }
        const Operat& op = ops[a.op];
        if (op.type == OpType::READ) er.per_slot_results[a.op] = rv[a.idx].val;
        if (a.kind == 2) {                                         // extracted: now in the stash, waiting for pos[id]
            if (op.type == OpType::READ) m.stash_val[a.id] = rv[a.idx].val;
            m.in_stash[a.id] = 1; ++m.stash_n; --m.occ[a.shard];
            m.pending[m.pos[a.id]].push_back(a.id);
        }
    }
    for (uint32_t s = 1; s <= S_; ++s)
        for (uint32_t id : written[s]) { m.in_stash[id] = 0; m.stash_val[id].clear(); m.stash_val[id].shrink_to_fit(); --m.stash_n; }
    // ── 5. commit (trims the SP undo logs) + ring write-back ───────────────
    double ctl_ms = 0;
    {
        std::vector<std::pair<uint32_t, std::string>> cm;
        for (uint32_t s : contacted) cm.push_back({s, encryptBuffer(encodeEpoch(E), m.key, ProxyOp::EPOCH_COMMIT)});
        std::vector<std::string> rr;
        ctl_ms = m.round(ProxyOp::EPOCH_COMMIT, cm, rr, ProxyOp::EPOCH_COMMIT_ACK).wall_ms;
    }
    DeFlexEpochProfile pf;
    pf.call = st_.calls; pf.real = real; pf.padded = uint32_t(target);
    pf.shards = S_; pf.contacted = uint32_t(contacted.size());
    pf.access_ms = R.wall_ms; pf.access_sp_max_ms = R.max_handler_ms; pf.control_ms = ctl_ms;
    pf.qp_plan_ms = plan_ms; pf.qp_plan = plan_ms;
    const uint64_t slot_b = BatchPathORAM::slotBytes(m.value_bytes);
    for (const Delta& d : R.deltas) {
        st_.slot_reads += d.sr; st_.slot_writes += d.sw;
        pf.bytes_access += (d.sr + d.sw) * slot_b;
        pf.storage_rounds_access = std::max<uint64_t>(pf.storage_rounds_access, d.rr + d.wr);
    }
    st_.bytes += pf.bytes_access;
    const bool end_of_epoch = c.ring_shards && (c.calls_per_epoch == 0 || (st_.calls % c.calls_per_epoch) == 0);
    if (end_of_epoch) {
        const auto fo = m.flushAll(c.async_flush);
        pf.evict_ms += fo.ms; pf.bytes_evict += fo.slots * slot_b;
        st_.slot_writes += fo.slots; st_.bytes += fo.slots * slot_b;
    }
    pf.qp_stash = m.stash_n;
    pf.total_ms = msSince(t0);
    profile_.push_back(pf);
    st_.real_ops += real; st_.pad_ops += target - real;
    for (const Acc& a : acc) { const Operat& op = ops[a.op]; if (op.type == OpType::READ) ++st_.reads; else ++st_.updates; }
    st_.peak_qp_stash = std::max<uint64_t>(st_.peak_qp_stash, m.stash_n);
    st_.peak_shard_stash = std::max<uint64_t>(st_.peak_shard_stash, m.peak_shard_stash);
    st_.compute_ms += pf.total_ms;
    er.success = true;
    er.total_real_ops_sent = real; er.total_dummy_ops_sent = uint32_t(target - real); er.total_batches_sent = 1;
    er.total_elapsed_ms = pf.total_ms;
    return er;
}

bool DpOramStore::peek(const ObjectKey& k, std::string& v) const {
    auto it = id_of_.find(k);
    if (it == id_of_.end()) return false;
    const uint32_t id = it->second;
    if (im_->in_stash[id]) { v = im_->stash_val[id]; return true; }
    return im_->peekShard(im_->pos[id], id, v);
}

DeFlexEpsStats DpOramStore::epsStats() const {
    const Impl& m = *im_;
    DeFlexEpsStats e;
    e.remaps = m.remaps; e.remap_stay = m.stays; e.retains = m.retains;
    e.evict_writes_real = m.wb_real; e.evict_writes_dummy = m.wb_dummy; e.sp_ops = m.sp_ops;
    e.access_ops_real = m.acc_real; e.access_ops_dummy = m.acc_dummy;
    e.access_bytes = m.access_bytes;
    uint64_t sum = 0; uint32_t mx = 0, mn = UINT32_MAX;
    for (uint32_t s = 1; s < m.occ.size(); ++s) { sum += m.occ[s]; mx = std::max(mx, m.occ[s]); mn = std::min(mn, m.occ[s]); }
    e.occ_max = mx; e.occ_mean = S_ ? double(sum) / S_ : 0; e.occ_min_remaining = S_ ? cfg_.base.C - mx : 0;
    (void)mn;
    e.mean_vro_shards = S_;   // Root transition over all S subtrees
    return e;
}

// ── (11/05/26) growing database ─────────────────────────────────────────────
void DpOramStore::growIfNeeded(uint64_t n) {
    Impl& m = *im_;
    const DeFlexStoreConfig& c = cfg_.base;
    for (;;) {
        const double cap = double(S_) * double(m.Ct);
        if (m.g < c.grow_max && double(n) >= c.alpha_grow * cap) { verticalGrow(); continue; }
        if (m.g >= c.grow_max && double(n) >= c.alpha * cap) {
            if (c.stop_at_max) throw std::runtime_error("CAPACITY_REACHED: N=" + std::to_string(n) + " >= alpha*S*C_max (S=" +
                                                        std::to_string(S_) + ", C=" + std::to_string(m.Ct) + ")");
            if (c.max_shards && S_ >= c.max_shards)   // (11/08/26) every server is in use and full
                throw std::runtime_error("CAPACITY_REACHED: N=" + std::to_string(n) + " >= alpha*S*C at S = --max-shards " +
                                         std::to_string(c.max_shards));
            repartition(); continue;
        }
        return;
    }
}

void DpOramStore::verticalGrow() {
    Impl& m = *im_;
    const auto t0 = clk::now();
    std::vector<std::pair<uint32_t, std::string>> msgs;
    for (uint32_t s = 1; s <= S_; ++s) msgs.push_back({s, encryptBuffer(encodeEpoch(m.epoch), m.key, ProxyOp::GROW)});
    std::vector<std::string> rr;
    const auto R = m.round(ProxyOp::GROW, msgs, rr, ProxyOp::GROW_ACK);
    const uint64_t slot_b = BatchPathORAM::slotBytes(m.value_bytes);
    for (const Delta& d : R.deltas) { st_.slot_reads += d.sr; st_.slot_writes += d.sw; st_.bytes += (d.sr + d.sw) * slot_b; }
    m.Ct *= 2; m.leaves *= 2; ++m.g; ++m.grows;
    const double ms = msSince(t0);
    m.stall_ms += ms;
    std::cout << "[dporam] vertical growth g=" << m.g << ": C=" << m.Ct << " per shard, S=" << S_ << ", " << ms << " ms\n";
}

void DpOramStore::repartition() {
    Impl& m = *im_;
    const DeFlexStoreConfig& c = cfg_.base;
    // (11/08/26) new subtree count: S -> 2S, or S -> S + repart_add (one more server), capped at max_shards
    uint32_t S2 = cfg_.repart_add ? S_ + cfg_.repart_add : 2 * S_;
    if (c.max_shards) S2 = std::min<uint32_t>(S2, c.max_shards);
    if (S2 <= S_) throw std::runtime_error("CAPACITY_REACHED: no more shards (S=" + std::to_string(S_) + ")");
    const auto t0 = clk::now();
    const uint64_t slot_b = BatchPathORAM::slotBytes(m.value_bytes);
    std::uniform_int_distribution<uint32_t> pick(1, S2);

    if (m.net) {
        // ── (11/08/26) over the SP nodes.  Stop the world: every shard reads ALL its slots and
        // sends every record back to the QP (EXPORT_SHARD; the node then frees the shard).  The QP
        // re-assigns every record to a uniform subtree of the NEW S2 and streams each new shard's
        // records to its node (LOAD_SHARD, bulk load: every bucket written once).  All records pass
        // through the QP, as in Root ORAM (the client holds the position map and re-randomizes).
        dxnet::ShardSpec sp = m.spec(c);                   // same capacity C_t / leaves as now
        sp.seed = c.seed + 7919ull * (m.reparts + 1);
        std::string hdr; sp.put(hdr);
        const size_t hdr_len = hdr.size();
        const uint64_t stored = uint64_t(id_of_.size()) - m.stash_n;
        const size_t reserve_per = size_t(double(stored) / S2 * 1.05 + 1024) * (8 + m.value_bytes);
        std::vector<std::string> body(S2 + 1);
        std::vector<uint32_t> cnt(S2 + 1, 0);
        for (uint32_t s = 1; s <= S2; ++s) { body[s].reserve(hdr_len + 4 + reserve_per); body[s] = hdr; dxnet::putU32(body[s], 0); }
        for (uint32_t s = 1; s <= S_; ++s) m.nodes[m.nodeOf(s)]->send(dxnet::MsgType::EXPORT_SHARD, s, std::string(), std::string());
        uint64_t sr = 0, sw = 0, bytes_in = 0, moved = 0;
        double export_ms = 0;
        for (uint32_t s = 1; s <= S_; ++s) {
            dxnet::Frame f = m.nodes[m.nodeOf(s)]->wait(s);
            bytes_in += f.body.size();
            dxnet::Reader r(f.body);
            export_ms = std::max(export_ms, r.f64());
            sr += r.u64(); sw += r.u64();
            const uint32_t n = r.u32();
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t id = r.u32();
                const uint32_t len = r.u32();
                r.need(len);
                if (id == 0 || id >= m.pos.size()) throw std::runtime_error("repartition: unknown record id from shard " + std::to_string(s));
                const uint32_t ns = pick(m.rng);
                m.pos[id] = ns;
                std::string& o = body[ns];
                dxnet::putU32(o, id); dxnet::putU32(o, len);
                o.append(f.body.data() + r.p, len);
                r.p += len;
                ++cnt[ns]; ++moved;
            }
        }
        const double t_scan = msSince(t0);
        m.pending.assign(S2 + 1, std::deque<uint32_t>());
        for (uint32_t id = 1; id < m.pos.size(); ++id)
            if (m.in_stash[id]) { const uint32_t ns = pick(m.rng); m.pos[id] = ns; m.pending[ns].push_back(id); }
        m.occ.assign(S2 + 1, 0);
        uint64_t bytes_out = 0;
        for (uint32_t s = 1; s <= S2; ++s) {
            m.occ[s] = cnt[s];
            if (cnt[s] > m.Ct) throw std::runtime_error("repartition: a new shard is over capacity");
            for (int i = 0; i < 4; ++i) body[s][hdr_len + i] = char((cnt[s] >> (8 * i)) & 0xFF);
            bytes_out += body[s].size();
        }
        // rebuild: one sender thread per node (the QP NIC is the bottleneck), then collect the acks
        std::vector<std::vector<uint32_t>> of_node(m.nodes.size());
        for (uint32_t s = 1; s <= S2; ++s) of_node[m.nodeOf(s)].push_back(s);
        std::vector<std::string> errs(m.nodes.size());
        std::vector<std::thread> senders;
        for (size_t k = 0; k < m.nodes.size(); ++k)
            senders.emplace_back([&, k] {
                try {
                    for (uint32_t s : of_node[k]) {
                        m.nodes[k]->send(dxnet::MsgType::LOAD_SHARD, s, std::string(), body[s]);
                        std::string().swap(body[s]);
                    }
                } catch (const std::exception& e) { errs[k] = e.what(); }
            });
        for (auto& t : senders) t.join();
        for (auto& e : errs) if (!e.empty()) throw std::runtime_error("repartition: LOAD_SHARD send: " + e);
        uint64_t init_w = 0;
        for (uint32_t s = 1; s <= S2; ++s) {
            dxnet::Frame f = m.nodes[m.nodeOf(s)]->wait(s);
            dxnet::Reader r(f.body);
            init_w += r.u64();
        }
        const uint32_t S_old = S_;
        S_ = S2;
        const double rr = std::exp(c.eps_root / 2.0);
        p_move_ = double(S_) / (double(S_) - 1.0 + rr);
        st_.slot_reads += sr; st_.slot_writes += sw + init_w; st_.bytes += (sr + sw + init_w) * slot_b;
        ++m.reparts;
        const double ms = msSince(t0);
        m.stall_ms += ms;
        std::cout << "[dporam] repartition #" << m.reparts << " over " << m.nodes.size() << " SP nodes: S " << S_old << " -> " << S_
                  << " (C=" << m.Ct << "), " << moved << " records (+" << m.stash_n << " in the QP stash), " << ms << " ms (collect "
                  << t_scan << " ms, slowest shard export " << export_ms << " ms; " << (bytes_in >> 20) << " MiB in, "
                  << (bytes_out >> 20) << " MiB out; " << sr << " slot reads, " << init_w << " slot writes)\n";
        return;
    }

    // ── in process ──────────────────────────────────────────────────────────
    // 1. stop the world: read every slot of every shard (drains write-backs), decrypt
    std::vector<std::vector<std::pair<uint32_t, std::string>>> got(S_ + 1);
    uint64_t sr = 0, sw = 0;
    std::vector<uint64_t> sr0(S_ + 1), sw0(S_ + 1);
    for (uint32_t s = 1; s <= S_; ++s) { sr0[s] = m.shards[s]->oram->stats().slot_reads; sw0[s] = m.shards[s]->oram->stats().slot_writes; }
    DxThreadPool::global().parallelFor(S_, [&](size_t i) {
        Impl::Shard& sh = *m.shards[i + 1];
        std::lock_guard<std::mutex> g(sh.mu);
        if (auto* r = dynamic_cast<BatchRingORAM*>(sh.oram.get())) r->waitFlush();
        got[i + 1] = sh.oram->exportAll();
    });
    for (uint32_t s = 1; s <= S_; ++s) { sr += m.shards[s]->oram->stats().slot_reads - sr0[s]; sw += m.shards[s]->oram->stats().slot_writes - sw0[s]; }
    const double t_scan = msSince(t0);
    // 2. S -> S2, every record (stored or in the QP stash) re-assigned to a uniform subtree
    std::vector<std::vector<std::pair<uint32_t, std::string>>> per(S2 + 1);
    for (uint32_t s = 1; s <= S_; ++s)
        for (auto& r : got[s]) { const uint32_t ns = pick(m.rng); m.pos[r.first] = ns; per[ns].push_back(std::move(r)); }
    got.clear();
    m.pending.assign(S2 + 1, std::deque<uint32_t>());
    for (uint32_t id = 1; id < m.pos.size(); ++id)
        if (m.in_stash[id]) { const uint32_t ns = pick(m.rng); m.pos[id] = ns; m.pending[ns].push_back(id); }
    m.occ.assign(S2 + 1, 0);
    for (uint32_t s = 1; s <= S2; ++s) {
        m.occ[s] = uint32_t(per[s].size());
        if (per[s].size() > m.Ct) throw std::runtime_error("repartition: a new shard is over capacity");
    }
    // 3. rebuild: S2 fresh shard ORAMs, each bulk-loaded (every bucket written once).
    //    The old shard ORAMs are released first (their records are in `per`), so the peak
    //    memory is the new tree set plus one copy of the records, not old + new trees.
    for (auto& sh : m.shards) if (sh) if (auto* r = dynamic_cast<BatchRingORAM*>(sh->oram.get())) r->waitFlush();
    for (auto& sh : m.shards) sh.reset();
    m.shards.clear();
    malloc_trim(0);                                   // hand the freed trees back before rebuilding
    m.shards.resize(S2 + 1);
    for (uint32_t s = 1; s <= S2; ++s) m.shards[s].reset(new Impl::Shard());
    DxThreadPool::global().parallelFor(S2, [&](size_t i) {
        const uint32_t s = uint32_t(i + 1);
        Impl::Shard& sh = *m.shards[s];
        uint32_t L = 0; while ((1u << L) < m.leaves) ++L;
        if (c.ring_shards) {
            RingCore::Config rc;
            rc.Z = c.ring_Z; rc.S = c.ring_S; rc.A = c.ring_A;
            rc.capacity = m.Ct; rc.value_bytes = m.value_bytes;
            rc.threads = c.sp_threads; rc.seed = c.seed * 1000003ull + s + 7919ull * (m.reparts + 1);
            sh.oram.reset(new BatchRingORAM(rc));
        } else {
            sh.oram.reset(new BatchPathORAM(m.Ct, c.Z, m.value_bytes, m.leaves, 0, c.sp_threads, nullptr, std::min(c.cache_levels, L)));
        }
        sh.oram->bulkLoad(per[s]);                       // values are already framed (exported as stored)
        sh.sp.reset(new PathServerProxy(s, sh.oram.get()));
        sh.sp->setChannelKey(m.key);
        sh.sp->setFixedValueBytes(c.record_bytes);
    });
    uint64_t init_w = 0;
    for (uint32_t s = 1; s <= S2; ++s) init_w += m.shards[s]->oram->stats().init_slot_writes;
    S_ = S2;
    const double r = std::exp(c.eps_root / 2.0);
    p_move_ = double(S_) / (double(S_) - 1.0 + r);
    st_.slot_reads += sr; st_.slot_writes += sw + init_w; st_.bytes += (sr + sw + init_w) * slot_b;
    ++m.reparts;
    const double ms = msSince(t0);
    m.stall_ms += ms;
    std::cout << "[dporam] repartition #" << m.reparts << ": S -> " << S_ << " (C=" << m.Ct << "), " << ms << " ms (scan "
              << t_scan << " ms, " << sr << " slot reads, " << init_w << " slot writes)\n";
}

DpOramStore::GrowthInfo DpOramStore::growth() const {
    GrowthInfo gi; gi.g = im_->g; gi.growing = false; gi.C = im_->Ct;
    gi.starts = im_->grows; gi.releases = im_->grows; gi.catchups = im_->reparts;
    return gi;
}
double DpOramStore::stallMs() const { return im_->stall_ms; }
