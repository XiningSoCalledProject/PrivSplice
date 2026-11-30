// ObladiStore.cpp — see ObladiStore.h.  The ORAM is pathoram/RingCore.
#include "ObladiStore.h"

#include "DxThreadPool.h"
#include "RingCore.h"
#include "RingRemoteTcp.h"
#include "Util.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <sstream>
#include <stdexcept>
#include <thread>

namespace {
double envD(const char* n, double d) { const char* e = std::getenv(n); return (e && *e) ? std::atof(e) : d; }
std::string stripPad(std::string v) {
    const size_t z = v.find('\0');
    if (z != std::string::npos) v.resize(z);
    return v;
}
}  // namespace

void ObladiStoreConfig::netFromEnv() {
    rtt_ms = envD("DEPART_NET_RTT_MS", 0);
    bw_mbps = envD("DEPART_NET_BW_MBPS", 0);
    charge_write_rtt = envD("DEFLEX_NET_WRITE_RTT", 1) != 0;
    count_write_bytes = envD("DEFLEX_NET_COUNT_WRITES", 1) != 0;
}

struct ObladiStore::Impl {
    std::unique_ptr<dxnet::RingRemoteTcp> remote;   // destroyed after core
    std::unique_ptr<RingCore> core;
    uint64_t calls_in_epoch = 0;
};

ObladiStore::ObladiStore(const ObladiStoreConfig& cfg) : im_(new Impl), cfg_(cfg) {
    if (cfg_.record_bytes == 0) throw std::runtime_error("ObladiStore: record_bytes required");
    key_of_.push_back(ObjectKey{});
    exists_.push_back(0);
}
ObladiStore::~ObladiStore() { if (im_->core) im_->core->waitFlush(); }

uint32_t ObladiStore::leaves() const { return im_->core ? im_->core->leaves() : 0; }
uint32_t ObladiStore::levels() const { return im_->core ? im_->core->levels() : 0; }
uint64_t ObladiStore::capacity() const { return im_->core ? im_->core->config().capacity : 0; }
uint64_t ObladiStore::slotBytes() const { return uint64_t(Util::aes_block_size) + 12 + cfg_.record_bytes; }

std::string ObladiStore::describe() const {
    std::ostringstream o;
    o << "Ring ORAM (RingCore) Z=" << cfg_.Z << " S=" << cfg_.S << " A=" << cfg_.A << ", capacity " << capacity() << ", "
      << leaves() << " leaves, " << levels() << " levels, slot " << slotBytes() << " B, write-back once per "
      << (cfg_.calls_per_epoch ? std::to_string(cfg_.calls_per_epoch) + " calls (engine epoch)" : std::string("call"))
      << (cfg_.storage.empty() ? std::string("; slots in process") : "; slots on REMOTE storage server " + cfg_.storage)
      << "; emulated network RTT " << cfg_.rtt_ms << " ms BW " << cfg_.bw_mbps << " Mbit/s";
    return o.str();
}

uint32_t ObladiStore::idFor(const ObjectKey& k, bool create) {
    auto it = id_of_.find(k);
    if (it != id_of_.end()) return it->second;
    if (!create) return 0;
    const uint32_t id = uint32_t(key_of_.size());
    id_of_.emplace(k, id);
    key_of_.push_back(k);
    exists_.push_back(0);
    return id;
}

void ObladiStore::load(const std::vector<std::pair<ObjectKey, std::string>>& rows) {
    RingCore::Config c;
    c.Z = cfg_.Z; c.S = cfg_.S; c.A = cfg_.A;
    c.capacity = cfg_.max_blocks ? cfg_.max_blocks : rows.size() + cfg_.extra_blocks;
    c.value_bytes = cfg_.record_bytes; c.threads = cfg_.threads; c.seed = cfg_.seed * 31 + 7;
    if (!cfg_.storage.empty()) {
        const size_t p = cfg_.storage.rfind(':');
        if (p == std::string::npos) throw std::runtime_error("ObladiStore: storage must be host:port, got " + cfg_.storage);
        im_->remote.reset(new dxnet::RingRemoteTcp(cfg_.storage.substr(0, p), std::atoi(cfg_.storage.c_str() + p + 1)));
        c.remote = im_->remote.get();
    }
    im_->core.reset(new RingCore(c));
    std::vector<std::pair<uint32_t, std::string>> recs;
    recs.reserve(rows.size());
    for (const auto& r : rows) {
        const uint32_t id = idFor(r.first, true);
        std::string v = stripPad(r.second);
        if (v.size() > cfg_.record_bytes) throw std::runtime_error("ObladiStore: row longer than record_bytes");
        exists_[id] = 1;
        recs.push_back({id, std::move(v)});
    }
    im_->core->bulkLoad(recs);
    st_.peak_stash = im_->core->counters().peak_stash;
}

void ObladiStore::flush() { if (im_->core) im_->core->flush(); }

ExecutionResult ObladiStore::execute(const std::vector<Operat>& ops, uint32_t batch_size, bool pad) {
    using clk = std::chrono::steady_clock;
    const auto t0 = clk::now();
    RingCore& core = *im_->core;
    ExecutionResult er;
    er.per_slot_results.assign(ops.size(), std::string{});
    ++st_.calls;
    const bool end_of_epoch = cfg_.calls_per_epoch == 0 || (++im_->calls_in_epoch % cfg_.calls_per_epoch) == 0;
    auto fail = [&](const std::string& why) {
        er.success = false; er.error_message = "ObladiStore: " + why; ++st_.failed_calls;
        return er;
    };

    // ── 1. validate + translate (atomic) ──────────────────────────────────
    std::vector<RingCore::Req> rq;
    rq.reserve(ops.size());
    std::vector<int> kind(ops.size(), 3);                 // 0 read, 1 update, 2 insert, 3 dummy
    std::unordered_map<uint32_t, int> written;
    std::vector<std::pair<ObjectKey, uint32_t>> fresh;
    auto undoFresh = [&] {
        for (auto it = fresh.rbegin(); it != fresh.rend(); ++it) {
            id_of_.erase(it->first);
            if (it->second + 1 == key_of_.size()) { key_of_.pop_back(); exists_.pop_back(); }
        }
    };
    uint32_t real = 0;
    for (size_t i = 0; i < ops.size(); ++i) {
        const Operat& op = ops[i];
        RingCore::Req r;
        if (op.is_dummy) { rq.push_back(r); continue; }
        const ObjectKey k = objectKeyOf(op);
        ++real;
        if (op.type == OpType::READ) {
            const uint32_t id = idFor(k, false);
            if (id && exists_[id]) { r.op = RingCore::Op::READ; r.key = id; kind[i] = 0; }
            rq.push_back(r);
            continue;
        }
        if (op.type != OpType::UPDATE && op.type != OpType::INSERT) { undoFresh(); return fail("DELETE not used"); }
        uint32_t id = idFor(k, false);
        const bool ex = id && exists_[id];
        if (op.type == OpType::UPDATE && !ex) { undoFresh(); return fail("UPDATE of unknown row " + k.str()); }
        if (!id) { id = idFor(k, true); fresh.push_back({k, id}); }
        std::string v = stripPad(op.data_value);
        if (v.size() > cfg_.record_bytes) { undoFresh(); return fail("value of " + k.str() + " longer than record_bytes"); }
        if (written.count(id)) { undoFresh(); return fail("two writes of " + k.str() + " in one batch"); }
        written[id] = int(i);
        r.op = RingCore::Op::WRITE; r.key = id; r.val = std::move(v);
        kind[i] = ex ? 1 : 2;
        rq.push_back(std::move(r));
    }
    if (real == 0 && cfg_.skip_empty) {
        ++st_.skipped_empty;
        if (end_of_epoch) {                      // the epoch's buffered write-backs still go out
            if (cfg_.async_flush) {
                if (auto j = core.beginFlush()) {
                    RingCore* c = &core;
                    DxThreadPool::background().submit([c, j] { c->encryptJob(*j, DxThreadPool::background()); });
                }
            } else core.flush();
        }
        er.success = true;
        return er;
    }

    // ── 2. pad to a public size ────────────────────────────────────────────
    size_t target = rq.size();
    if (pad && batch_size > 0) target = std::max<size_t>(batch_size, (rq.size() + batch_size - 1) / batch_size * batch_size);
    st_.pad_ops += target - real;
    st_.real_ops += real;
    rq.resize(target);                                    // dummies

    // ── 3. one batch, then the epoch's write-back if this call ends it ─────
    const auto c0 = core.counters();
    std::vector<RingCore::Res> res;
    try { res = core.access(rq); }
    catch (const std::exception& e) { undoFresh(); return fail(std::string("access failed: ") + e.what()); }
    const auto t1 = clk::now();
    if (end_of_epoch) {
        try {
            if (cfg_.async_flush) {                         // snapshot now, encrypt in the background
                if (auto j = core.beginFlush()) {
                    RingCore* c = &core;
                    DxThreadPool::background().submit([c, j] { c->encryptJob(*j, DxThreadPool::background()); });
                }
            } else core.flush();
        } catch (const std::exception& e) { return fail(std::string("write-back failed: ") + e.what()); }
    }
    const auto t2 = clk::now();
    const auto& c1 = core.counters();

    for (size_t i = 0; i < ops.size(); ++i) {
        switch (kind[i]) {
        case 0: er.per_slot_results[i] = res[i].val; ++st_.reads; break;
        case 1: exists_[rq[i].key] = 1; ++st_.updates; break;
        case 2: exists_[rq[i].key] = 1; ++st_.inserts; break;
        default: break;
        }
    }

    // ── 4. stats, profile, network ─────────────────────────────────────────
    ObladiCallProfile pf;
    pf.call = st_.calls; pf.write_call = !written.empty(); pf.real = real; pf.padded = uint32_t(target);
    pf.evictions = uint32_t(c1.evictions - c0.evictions); pf.reshuffles = uint32_t(c1.reshuffles - c0.reshuffles);
    pf.read_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    pf.evict_ms = std::chrono::duration<double, std::milli>(t2 - t1).count();
    const uint64_t sr = c1.slot_reads - c0.slot_reads, sw = c1.slot_writes - c0.slot_writes;
    const uint64_t sb = slotBytes();
    pf.bytes = (sr + (cfg_.count_write_bytes ? sw : 0)) * sb;
    pf.rounds = (c1.read_rounds - c0.read_rounds) +
                ((cfg_.charge_write_rtt && !cfg_.async_flush) ? (c1.write_rounds - c0.write_rounds) : 0);   // async: overlapped
    pf.net_ms = double(pf.rounds) * cfg_.rtt_ms + (cfg_.bw_mbps > 0 ? 8.0 * double(pf.bytes) / (cfg_.bw_mbps * 1e6) * 1e3 : 0.0);
    pf.stash = core.stashSize();
    st_.accesses += target; st_.evictions += pf.evictions; st_.reshuffles += pf.reshuffles;
    st_.slot_reads += sr; st_.slot_writes += sw;
    st_.decrypts += c1.decrypts - c0.decrypts; st_.encrypts += c1.encrypts - c0.encrypts;
    st_.storage_rounds += pf.rounds; st_.bytes += pf.bytes;
    st_.read_ms += pf.read_ms; st_.evict_ms += pf.evict_ms;
    st_.compute_ms += pf.read_ms + pf.evict_ms;
    st_.net_ms += pf.net_ms;
    st_.peak_stash = std::max<uint64_t>(st_.peak_stash, c1.peak_stash);
    if (pf.net_ms > 0) std::this_thread::sleep_for(std::chrono::microseconds(int64_t(pf.net_ms * 1000.0)));
    pf.total_ms = std::chrono::duration<double, std::milli>(clk::now() - t0).count();
    profile_.push_back(pf);
    er.success = true;
    er.total_dummy_ops_sent = uint32_t(target - real);
    return er;
}

bool ObladiStore::peek(const ObjectKey& k, std::string& v) const {
    auto it = id_of_.find(k);
    if (it == id_of_.end() || !exists_[it->second] || !im_->core) return false;
    return im_->core->peek(it->second, v);
}

std::vector<std::pair<ObjectKey, std::string>> ObladiStore::dumpAll() const {
    std::vector<std::pair<ObjectKey, std::string>> out;
    for (uint32_t id = 1; id < key_of_.size(); ++id) {
        std::string v;
        if (exists_[id] && peek(key_of_[id], v)) out.push_back({key_of_[id], v});
    }
    return out;
}
