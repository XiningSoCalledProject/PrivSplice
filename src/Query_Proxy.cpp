//
// Query_Proxy.cpp
//
// DeFlex query proxy.  See Query_Proxy.h for the per-epoch pipeline, the
// atomic-epoch / recovery design and the formal scope.
//
// Unchanged from the original version: framing and the version-chain dedup
// (value semantics; its status filter now reads RECEIVED).
//

#include "DxThreadPool.h"
#include "Query_Proxy.h"
#include <unordered_set>

#include <emp-tool/emp-tool.h>
#include <algorithm>
#include <chrono>
#include <cmath>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <iterator>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <atomic>
#include <cstdlib>
#include <functional>
#include <mutex>
#include <unistd.h>

// ============================================================================
// Small framing helpers.  Wire format: [opcode:1][length:4 net][payload:len].
// ============================================================================
namespace {

void sendFramed(emp::NetIO* io, ProxyOp op, const std::string& payload) {
    int8_t code = static_cast<int8_t>(op);
    io->send_data(&code, 1);
    uint32_t len_net = htonl(static_cast<uint32_t>(payload.size()));
    io->send_data(&len_net, sizeof(len_net));
    if (!payload.empty())
        io->send_data(payload.data(), payload.size());
    io->flush();
}

ProxyOp recvFramed(emp::NetIO* io, std::string& payload) {
    int8_t code = 0;
    io->recv_data(&code, 1);
    uint32_t len_net = 0;
    io->recv_data(&len_net, sizeof(len_net));
    uint32_t len = ntohl(len_net);
    payload.resize(len);
    if (len > 0)
        io->recv_data(&payload[0], len);
    return static_cast<ProxyOp>(code);
}

// Data-parallel helper for the QP's per-shard sealing / opening (10/24/26).
// Pure per-item work (AES-GCM with a fresh random nonce per message, and
// (de)serialisation); no QP state or RNG is touched inside, so the messages,
// the RNG stream and the recovery replay are unchanged.  DEFLEX_QP_THREADS
// caps the threads (default: hardware concurrency; 1 = sequential).
void qpParallelFor(size_t n, const std::function<void(size_t)>& f) {
    static const unsigned cap = [] {
        const char* e = std::getenv("DEFLEX_QP_THREADS");
        const unsigned hw = dxAvailableCpus();
        return (e && *e) ? std::max(1, std::atoi(e)) : int(hw);
    }();
    if (cap <= 1 || n <= 1) { for (size_t i = 0; i < n; ++i) f(i); return; }
    DxThreadPool::global().parallelFor(n, f, cap);   // persistent workers (10/25/26)
}

} // namespace

// ============================================================================
// Step 1 - admission + per-client status + epoch FIFO
// ============================================================================

bool QueryProxy::isComplete(const Txn& t) {
    // (1) the tail arrived (some query has last_one) and (2) no gaps.
    if (t.queries.empty()) return false;
    bool saw_last = false;
    for (const auto& q : t.queries) {
        if (!q.received) return false;
        if (q.last_one)  saw_last = true;
    }
    return saw_last;
}

TxnStatus QueryProxy::admissionStatus(const Txn& t) const {
    if (!isComplete(t)) return TxnStatus::ABORTED;
    for (const auto& q : t.queries) {
        if (q.obj_key == kReservedDummyKey) return TxnStatus::ABORTED;
        if (q.op == QueryOp::DELETE && !params_.allow_delete) return TxnStatus::ABORTED;  // A5
    }
    return TxnStatus::RECEIVED;
}

void QueryProxy::submitTxn(const Txn& t) {
    std::lock_guard<std::mutex> lk(queue_mu_);
    client_status_[t.client_id][t.txn_id] = admissionStatus(t);
    // A non-admitted txn is still staged: its received queries consume
    // touch-only access slots (see planEpoch).
    staging_.push_back(t);
}

TxnStatus QueryProxy::statusOf(uint32_t client_id, uint32_t txn_id) const {
    std::lock_guard<std::mutex> lk(queue_mu_);
    auto cit = client_status_.find(client_id);
    if (cit == client_status_.end()) return TxnStatus::UNKNOWN;
    auto tit = cit->second.find(txn_id);
    if (tit == cit->second.end()) return TxnStatus::UNKNOWN;
    return tit->second;
}

void QueryProxy::setStatus(const Txn& t, TxnStatus from, TxnStatus to) {
    std::lock_guard<std::mutex> lk(queue_mu_);
    auto& st = client_status_[t.client_id][t.txn_id];
    if (st == from) st = to;
}

// The same transitions for a whole epoch under ONE lock (10/25/26: the
// per-txn lock + two hash lookups cost ~10 ms per engine epoch at 11k slots).
// f(i) -> pair(from-filter or UNKNOWN for "any", to).
template <class F>
static void forEachStatus(std::mutex& mu,
                          std::unordered_map<uint32_t, std::unordered_map<uint32_t, TxnStatus>>& cs,
                          const std::vector<Txn>& txns, F f) {
    std::lock_guard<std::mutex> lk(mu);
    uint32_t last_c = 0;
    std::unordered_map<uint32_t, TxnStatus>* inner = nullptr;
    for (size_t i = 0; i < txns.size(); ++i) {
        const Txn& t = txns[i];
        if (!inner || t.client_id != last_c) { inner = &cs[t.client_id]; last_c = t.client_id; }
        f(i, (*inner)[t.txn_id]);
    }
}

uint64_t QueryProxy::sealEpoch() {
    std::lock_guard<std::mutex> lk(queue_mu_);
    EpochNode node;
    node.epoch_id = next_epoch_id_++;
    node.txns     = std::move(staging_);
    staging_.clear();
    for (uint64_t i = 0; i < node.txns.size(); ++i)
        node.txns[i].timestamp = i;
    uint64_t id = node.epoch_id;
    fifo_.push(std::move(node));
    return id;
}

bool QueryProxy::popEpoch(EpochNode& out) {
    std::lock_guard<std::mutex> lk(queue_mu_);
    if (fifo_.empty()) return false;
    out = std::move(fifo_.front());
    fifo_.pop();
    return true;
}

uint64_t QueryProxy::runOneInterval(uint64_t interval_ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
    return sealEpoch();
}

// ============================================================================
// Server-proxy links + transports
// ============================================================================
void QueryProxy::addServerProxy(uint32_t server_id, const std::string& host, int port) {
    ServerProxyLink link;
    link.server_id = server_id;
    link.host      = host;
    link.port      = port;
    link.netio     = nullptr;
    links_[server_id] = link;
}

void QueryProxy::connectToServerProxies() {
    for (auto& kv : links_) {
        ServerProxyLink& link = kv.second;
        if (link.netio) continue;
        link.netio = new emp::NetIO(link.host.c_str(), link.port);
        std::cout << "[QueryProxy] connected to server proxy " << kv.first
                  << " at " << link.host << ":" << link.port << std::endl;
    }
}

ServerProxyLink* QueryProxy::linkFor(uint32_t server_id) {
    auto it = links_.find(server_id);
    return (it == links_.end()) ? nullptr : &it->second;
}

namespace {
class NetIoTransport : public ShardTransport {
public:
    explicit NetIoTransport(std::unordered_map<uint32_t, ServerProxyLink>& links) : links_(links) {}
    void send(uint32_t shard, ProxyOp op, const std::string& sealed) override {
        sendFramed(io(shard), op, sealed);
    }
    ProxyOp recv(uint32_t shard, std::string& sealed) override {
        return recvFramed(io(shard), sealed);
    }
    std::vector<uint32_t> shards() const override {
        std::vector<uint32_t> out;
        for (const auto& kv : links_) out.push_back(kv.first);
        return out;
    }
private:
    emp::NetIO* io(uint32_t shard) {
        auto it = links_.find(shard);
        if (it == links_.end() || !it->second.netio)
            throw std::runtime_error("NetIoTransport: shard " + std::to_string(shard) + " not connected");
        return it->second.netio;
    }
    std::unordered_map<uint32_t, ServerProxyLink>& links_;
};

// ---- little-endian state encoding for checkpoint / intent ----
void putU8(std::string& o, uint8_t v)   { o.push_back(static_cast<char>(v)); }
void putU32(std::string& o, uint32_t v) { for (int i = 0; i < 4; ++i) o.push_back(static_cast<char>(v >> (8 * i))); }
void putU64(std::string& o, uint64_t v) { for (int i = 0; i < 8; ++i) o.push_back(static_cast<char>(v >> (8 * i))); }
void putStr(std::string& o, const std::string& s) { putU32(o, static_cast<uint32_t>(s.size())); o += s; }
struct Rd {
    const std::string& s; size_t p = 0;
    explicit Rd(const std::string& x) : s(x) {}
    void need(size_t n) { if (p + n > s.size()) throw std::runtime_error("state file truncated"); }
    uint8_t  u8()  { need(1); return static_cast<uint8_t>(s[p++]); }
    uint32_t u32() { need(4); uint32_t v = 0; for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<uint8_t>(s[p++])) << (8 * i); return v; }
    uint64_t u64() { need(8); uint64_t v = 0; for (int i = 0; i < 8; ++i) v |= static_cast<uint64_t>(static_cast<uint8_t>(s[p++])) << (8 * i); return v; }
    std::string str() { uint32_t n = u32(); need(n); std::string r = s.substr(p, n); p += n; return r; }
};

void writeFileDurably(const std::string& path, const std::string& data) {
    const std::string tmp = path + ".tmp";
    int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) throw std::runtime_error("cannot open " + tmp);
    size_t off = 0;
    while (off < data.size()) {
        ssize_t w = ::write(fd, data.data() + off, data.size() - off);
        if (w <= 0) { ::close(fd); throw std::runtime_error("write failed: " + tmp); }
        off += static_cast<size_t>(w);
    }
    if (::fsync(fd) != 0) { ::close(fd); throw std::runtime_error("fsync failed: " + tmp); }
    ::close(fd);
    if (::rename(tmp.c_str(), path.c_str()) != 0) throw std::runtime_error("rename failed: " + path);
    std::string dir = ".";
    size_t slash = path.find_last_of('/');
    if (slash != std::string::npos) dir = path.substr(0, slash == 0 ? 1 : slash);
    int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
    if (dfd >= 0) { (void)::fsync(dfd); ::close(dfd); }
}

bool readFile(const std::string& path, std::string& data) {
    std::ifstream in(path, std::ios::binary);
    if (!in) return false;
    data.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    return true;
}
} // namespace

ShardTransport& QueryProxy::transport() {
    if (custom_transport_) return *custom_transport_;
    if (!net_transport_) net_transport_.reset(new NetIoTransport(links_));
    return *net_transport_;
}

QueryProxy::~QueryProxy() {
    for (auto& kv : links_) {
        ServerProxyLink& link = kv.second;
        if (link.netio) {
            try { sendFramed(link.netio, ProxyOp::CLOSE, ""); } catch (...) {}
            delete link.netio;
            link.netio = nullptr;
        }
    }
}

// ============================================================================
// Configuration / bootstrap
// ============================================================================
void QueryProxy::configure(const DeFlexParams& p, uint64_t seed) {
    if (p.shard_capacity == 0)
        throw std::runtime_error("configure: shard_capacity (C) must be > 0");
    if (!(p.alpha_load > 0.0 && p.alpha_load < 1.0))
        throw std::runtime_error("configure: alpha_load must be in (0,1)");
    // (10/28/26) eps_root = 0 (r = 1, uniform remap) is allowed: A6 is 1 <= r < 5.
    if (!(p.eps_root >= 0.0) || rootR(p.eps_root) >= 5.0)
        throw std::runtime_error("configure: need eps_root >= 0 and r = exp(eps_root/2) < 5 (A6)");
    if (p.evict_every == 0 || !(p.eta > 0.0) || p.kappa < 1)
        throw std::runtime_error("configure: need evict_every >= 1, eta > 0, kappa >= 1");
    if (p.resolve_list_len == 0)
        throw std::runtime_error("configure: resolve_list_len (L_q) must be > 0 (A8 R2)");
    if (p.sweep_per_epoch == 0)
        throw std::runtime_error("configure: sweep_per_epoch (b) must be > 0");
    if (p.record_bytes == 0)
        throw std::runtime_error("configure: record_bytes (fixed value slot) must be > 0 (A2)");
    if (p.grow_max > 0) {
        if (!(p.alpha_grow > 0.0 && p.alpha_grow < p.alpha_load))
            throw std::runtime_error("configure: growth needs 0 < alpha_grow < alpha_load");
        if (p.settle_ex == 0 || p.shard_leaves == 0)
            throw std::runtime_error("configure: growth needs settle_ex >= 1 and shard_leaves >= 1");
        if (uint64_t(p.shard_capacity) << p.grow_max > 0xFFFFFFFFull)
            throw std::runtime_error("configure: C_0 * 2^G exceeds 32 bits");
    }
    params_ = p;
    vros_.configure(p);
    rng_.seed(seed);
    pi_rng_.seed(seed ^ 0xA5A5A5A55A5A5A5AULL);
    configured_ = true;
}

void QueryProxy::requireKey() const {
    if (!has_key_) throw std::runtime_error("QueryProxy: call setChannelKey() before network use");
}

bool QueryProxy::touchOnly(const Txn& txn,
                           const std::set<std::pair<uint32_t, uint32_t>>& vaborted) const {
    return statusOf(txn.client_id, txn.txn_id) != TxnStatus::VALIDATED ||
           vaborted.count({txn.client_id, txn.txn_id}) != 0;
}

void QueryProxy::bootstrapShards(const std::vector<uint32_t>& shard_ids) {
    if (!configured_) throw std::runtime_error("bootstrapShards: call configure() first");
    vros_.bootstrap(shard_ids, 0);
    for (uint32_t s : shard_ids) remaining_[s] = params_.shard_capacity;      // C = C_usable (dummy block excluded)
}

std::vector<InitialPlacement> QueryProxy::planInitialLayout(const std::vector<uint32_t>& keys) {
    std::vector<InitialPlacement> out;
    out.reserve(keys.size());
    for (uint32_t k : keys) {
        if (k == kReservedDummyKey) throw std::runtime_error("planInitialLayout: reserved key");
        PlacementResult pr = vros_.placeInsert(pi_rng_, rng_);
        out.push_back({k, pr.shard, pr.tag});
        auto it = remaining_.find(pr.shard);
        if (it != remaining_.end() && it->second > 0) it->second -= 1;
    }
    return out;
}

// Size-oblivious tag installation (trace-refinement condition M7): EVERY
// shard of the system receives exactly one TAG_ASSIGN message padded to C
// entries (padding = the reserved key, which no SP indexes), so neither the
// set of contacted shards nor the message lengths reveal how many bootstrap
// records each shard holds.
void QueryProxy::sendTagAssignPadded(
    const std::unordered_map<uint32_t, std::vector<std::pair<uint32_t, uint64_t>>>& per_shard) {
    for (uint32_t s : vros_.allShards()) {
        std::vector<std::pair<uint32_t, uint64_t>> kt;
        auto it = per_shard.find(s);
        if (it != per_shard.end()) kt = it->second;
        if (kt.size() > params_.shard_capacity)
            throw std::runtime_error("TAG_ASSIGN: more than C bootstrap records on shard " + std::to_string(s));
        kt.resize(params_.shard_capacity, {kReservedDummyKey, 0});
        transport().send(s, ProxyOp::TAG_ASSIGN,
                         encryptBuffer(serializeTagAssign(kt), key_, ProxyOp::TAG_ASSIGN));
    }
    for (uint32_t s : vros_.allShards()) {
        std::string ack;
        if (transport().recv(s, ack) != ProxyOp::TAG_ASSIGN_ACK)
            throw std::runtime_error("TAG_ASSIGN: bad ack");
        (void)decryptBuffer(ack, key_, ProxyOp::TAG_ASSIGN_ACK);
    }
}

void QueryProxy::installInitialLayout(const std::vector<InitialPlacement>& layout) {
    requireKey();
    std::unordered_map<uint32_t, std::vector<std::pair<uint32_t, uint64_t>>> per_shard;
    for (const auto& p : layout) per_shard[p.shard].push_back({p.key, p.tag});
    sendTagAssignPadded(per_shard);
}

bool QueryProxy::uniformLooking(const VroManager& vros,
                                const std::vector<std::pair<uint32_t, uint32_t>>& key_shard) {
    std::unordered_map<uint32_t, uint64_t> per_shard, per_vro;
    for (const auto& ks : key_shard) {
        per_shard[ks.second] += 1;
        per_vro[vros.vroIdOfShard(ks.second)] += 1;
    }
    bool ok = true;
    for (uint32_t vid : vros.aliveIds()) {
        const Vro& v = vros.vro(vid);
        const double n = static_cast<double>(per_vro[vid]);
        const double p = 1.0 / static_cast<double>(v.shards.size());
        const double band = 6.0 * std::sqrt(n * p * (1 - p)) + 3.0;
        for (uint32_t s : v.shards)
            if (std::fabs(static_cast<double>(per_shard[s]) - n * p) > band) ok = false;
    }
    return ok;
}

std::unordered_map<uint32_t, std::vector<std::pair<uint32_t, uint64_t>>>
QueryProxy::assignBootstrapTags(const std::vector<std::pair<uint32_t, uint32_t>>& key_shard) {
    if (!uniformLooking(vros_, key_shard))
        std::cerr << "[QueryProxy] WARNING: pre-loaded data does not look uniform within its "
                     "VROs; the 'no initial sweep' precondition may be violated "
                     "(prefer planInitialLayout)\n";
    std::unordered_map<uint32_t, std::vector<std::pair<uint32_t, uint64_t>>> per_shard;
    for (const auto& ks : key_shard) {
        if (ks.first == kReservedDummyKey)
            throw std::runtime_error("bootstrapRecords: kReservedDummyKey is reserved");
        uint64_t tag = vros_.registerBootstrapRecord(ks.second);
        per_shard[ks.second].push_back({ks.first, tag});
        auto it = remaining_.find(ks.second);
        if (it != remaining_.end() && it->second > 0) it->second -= 1;
    }
    return per_shard;
}

void QueryProxy::bootstrapRecords(const std::vector<std::pair<uint32_t, uint32_t>>& key_shard) {
    requireKey();
    sendTagAssignPadded(assignBootstrapTags(key_shard));
}

void QueryProxy::finishBootstrap() {
    ensureProvisioned();
    if (!checkpoint_path_.empty()) saveCheckpoint();
}

// ============================================================================
// Resolve (A8): fixed-length probe list
// ============================================================================
std::vector<ObjectProbe> QueryProxy::buildResolveList(const EpochNode& node,
                                                      const std::vector<SweepItem>& sweep) {
    std::vector<ObjectProbe> probes;
    probes.reserve(params_.resolve_list_len);
    std::unordered_set<uint32_t> keys;
    std::unordered_set<uint64_t> tags;
    keys.reserve(params_.resolve_list_len * 2);
    for (const auto& txn : node.txns) {
        for (const auto& q : txn.queries) {
            if (!q.received || q.obj_key == kReservedDummyKey) continue;
            if (stash_.count(q.obj_key)) continue;
            if (!keys.insert(q.obj_key).second) continue;
            ObjectProbe p;
            p.kind = ProbeKind::KEY;
            p.key  = q.obj_key;
            probes.push_back(p);
        }
    }
    for (const auto& it : sweep) {
        if (it.padding || stash_tag_.count(it.tag)) continue;
        if (!tags.insert(it.tag).second) continue;
        ObjectProbe p;
        p.kind = ProbeKind::TAG;
        p.tag  = it.tag;
        probes.push_back(p);
    }
    // (R2) The overflow test uses a PUBLIC upper bound (received queries +
    // sweep items), never the number of real probes: the latter depends on
    // private state (stash membership, duplicates), so an abort triggered by
    // it would itself leak.  With L_q >= max public bound it never fires.
    uint64_t public_bound = sweep.size();
    for (const auto& txn : node.txns)
        for (const auto& q : txn.queries) public_bound += q.received ? 1 : 0;
    if (public_bound > params_.resolve_list_len)
        throw std::runtime_error("buildResolveList: received queries + sweep items = " +
                                 std::to_string(public_bound) + " exceed L_q = " +
                                 std::to_string(params_.resolve_list_len) +
                                 " (choose L_q >= max batch size + concurrent sweep items)");
    if (probes.size() > params_.resolve_list_len)   // cannot happen: probes <= public_bound
        throw std::runtime_error("buildResolveList: internal error (probes > L_q)");
    while (probes.size() < params_.resolve_list_len) {
        ObjectProbe d;
        d.kind = ProbeKind::DUMMY;
        d.key  = static_cast<uint32_t>(rng_());
        d.tag  = rng_();
        probes.push_back(d);
    }
    std::shuffle(probes.begin(), probes.end(), rng_);
    return probes;
}

QueryProxy::MergedProbeResult QueryProxy::mergeProbeReplies(
    const std::vector<ObjectProbe>& probes,
    const std::vector<std::pair<ProbeReplyHeader, std::vector<ObjectProbe>>>& replies) {
    MergedProbeResult result;
    result.resolved = probes;
    std::unordered_map<uint32_t, size_t> by_key;
    std::unordered_map<uint64_t, size_t> by_tag;
    by_key.reserve(probes.size() * 2);
    for (size_t i = 0; i < probes.size(); ++i) {
        if (probes[i].kind == ProbeKind::KEY) by_key[probes[i].key] = i;
        if (probes[i].kind == ProbeKind::TAG) by_tag[probes[i].tag] = i;
    }
    // (10/25/26) look up every reply's found entries in parallel (read-only
    // maps), then claim them sequentially in the original reply order.
    std::vector<std::vector<std::pair<size_t, const ObjectProbe*>>> hits(replies.size());
    qpParallelFor(replies.size(), [&](size_t ri) {
        for (const auto& rp : replies[ri].second) {
            if (!rp.found) continue;
            if (rp.kind == ProbeKind::KEY) {
                auto it = by_key.find(rp.key);
                if (it != by_key.end()) hits[ri].push_back({it->second, &rp});
            } else if (rp.kind == ProbeKind::TAG) {
                auto it = by_tag.find(rp.tag);
                if (it != by_tag.end()) hits[ri].push_back({it->second, &rp});
            }
        }
    });
    for (size_t ri = 0; ri < replies.size(); ++ri) {
        const ProbeReplyHeader& h = replies[ri].first;
        result.shard_capacity[h.server_id]    = h.capacity;
        result.shard_is_ringoram[h.server_id] = h.is_ringoram;
        for (const auto& hp : hits[ri]) {
            const size_t idx = hp.first;
            const ObjectProbe& rp = *hp.second;
            ObjectProbe& slot = result.resolved[idx];
            if (slot.found) {
                std::cerr << "[QueryProxy] WARNING: probe claimed by shard " << slot.server_id
                          << " AND shard " << h.server_id << "; keeping first\n";
                continue;
            }
            slot.found     = true;
            slot.server_id = h.server_id;
            slot.key       = rp.key;
            slot.tag       = rp.tag;
        }
    }
    return result;
}

QueryProxy::MergedProbeResult
QueryProxy::probePositions(const std::vector<ObjectProbe>& probes, int pace_round) {
    requireKey();
    const std::vector<uint32_t> shards = vros_.allShards();
    const std::string plain = serializeProbes(probes);
    // Seal every message first, then (M6) wait for the round's deadline, then
    // only send: nothing data-dependent runs between the deadline and the sends.
    std::vector<std::string> sealed(shards.size());
    qpParallelFor(shards.size(), [&](size_t i) { sealed[i] = encryptBuffer(plain, key_, ProxyOp::PROBE_POSMAP); });
    for (const auto& x : sealed) last_bytes_ += x.size();
    if (pace_round >= 0) paceRound(pace_round);
    for (size_t i = 0; i < shards.size(); ++i)    // same message to EVERY shard; send all first
        transport().send(shards[i], ProxyOp::PROBE_POSMAP, sealed[i]);
    std::vector<std::string> ciphers(shards.size());
    for (size_t i = 0; i < shards.size(); ++i)                  // collect in shard order
        if (transport().recv(shards[i], ciphers[i]) != ProxyOp::PROBE_REPLY)
            throw std::runtime_error("probePositions: unexpected reply opcode");
    std::vector<std::pair<ProbeReplyHeader, std::vector<ObjectProbe>>> replies(shards.size());
    qpParallelFor(shards.size(), [&](size_t i) {                 // open in parallel, same order
        if (!deserializeReply(decryptBuffer(ciphers[i], key_, ProxyOp::PROBE_REPLY), replies[i].first, replies[i].second))
            throw std::runtime_error("probePositions: reply too short");
    });
    MergedProbeResult merged = mergeProbeReplies(probes, replies);
    noteShardRemaining(merged);
    return merged;
}

void QueryProxy::noteShardRemaining(const MergedProbeResult& merged) {
    for (const auto& kv : merged.shard_capacity) {
        // Every SP reports remaining USABLE slots (C_physical - 1 - real records);
        // a value above C means the SP and the QP disagree on C_usable.
        if (kv.second > physicalCapacity())
            throw std::runtime_error("shard " + std::to_string(kv.first) + " reports " +
                                     std::to_string(kv.second) + " free slots > C_usable = " +
                                     std::to_string(physicalCapacity()) +
                                     " (construct the SP with C_physical = C_usable + 1)");
        remaining_[kv.first] = kv.second;
    }
}

std::unordered_map<uint32_t, bool>
QueryProxy::initialExists(const EpochNode& node, const MergedProbeResult& merged) const {
    std::unordered_map<uint32_t, bool> found;
    for (const auto& p : merged.resolved)
        if (p.kind == ProbeKind::KEY && p.found) found[p.key] = true;
    std::unordered_map<uint32_t, bool> out;
    for (const auto& txn : node.txns)
        for (const auto& q : txn.queries)
            out[q.obj_key] = stash_.count(q.obj_key) != 0 || found.count(q.obj_key) != 0;
    return out;
}

void QueryProxy::markValidation(const EpochNode& node, const DedupResult& dedup) {
    std::set<std::pair<uint32_t, uint32_t>> ab(dedup.aborted.begin(), dedup.aborted.end());
    forEachStatus(queue_mu_, client_status_, node.txns, [&](size_t i, TxnStatus& st) {
        const Txn& t = node.txns[i];
        if (st == TxnStatus::RECEIVED)
            st = (!ab.empty() && ab.count({t.client_id, t.txn_id})) ? TxnStatus::ABORTED : TxnStatus::VALIDATED;
    });
}

// ============================================================================
// Access planning (Defs 3.1, 3.2, 3.4, 3.7)
// ----------------------------------------------------------------------------
// One access slot = one sibling-cover pair in the record's VRO + a Root
// transition of its logical position.  INSERT = (P1)+(P2) placement, then one
// covered access of the (Type V) new record.  Non-existent keys and
// touch-only slots that would create a record become dummy accesses in a VRO
// drawn from the placement distribution with the pi stream.
// ============================================================================
QueryProxy::EpochPlan QueryProxy::planEpoch(const EpochNode& node,
                                            const MergedProbeResult& merged,
                                            const DedupResult& dedup,
                                            const std::vector<SweepItem>& sweep) {
    if (!configured_) throw std::runtime_error("planEpoch: call configure() first");
    EpochPlan plan;
    plan.epoch_id = node.epoch_id;

    std::unordered_map<uint32_t, std::pair<uint32_t, uint64_t>> key_loc;
    std::unordered_map<uint64_t, std::pair<uint32_t, uint32_t>> tag_loc;
    for (const auto& p : merged.resolved) {
        if (!p.found) continue;
        key_loc[p.key] = {p.server_id, p.tag};
        if (p.kind == ProbeKind::TAG) tag_loc[p.tag] = {p.server_id, p.key};
    }
    // pre-epoch values of the stash keys accessed this epoch (recorded on first
    // access in accessKey; was: a copy of the whole stash every epoch)
    std::set<std::pair<uint32_t, uint32_t>> vaborted(dedup.aborted.begin(), dedup.aborted.end());

    auto emit = [&](uint32_t shard, bool dummy, uint32_t key, uint64_t tag) {
        BatchedQuery q;
        q.op       = WireOpCode::EXTRACT;
        q.is_dummy = dummy;
        q.obj_key  = dummy ? 0u : key;
        q.tag      = dummy ? 0u : tag;
        plan.ops.push_back({shard, q});
    };
    auto countSlot = [&](uint32_t vid, bool insert_slot = false) {
        vros_.noteSlot(vid, insert_slot);
        plan.slots_per_vro[vid] += 1;
        plan.num_access_slots += 1;
    };
    auto dummyAccess = [&](uint32_t vid) {
        auto pr = vros_.dummyPair(vid, rng_);
        emit(pr.first, true, 0, 0);
        emit(pr.second, true, 0, 0);
        countSlot(vid);
    };
    // (v8.9 Def 3.17) records taken off their shard by this epoch's FIRST access:
    // key -> (index of that real op in plan.ops, shard it was stored on).  After
    // all slots are planned, a record whose logical position after the epoch's
    // last access equals that shard is served IN PLACE (RETAIN) instead.
    std::unordered_map<uint32_t, std::pair<size_t, uint32_t>> fresh;
    auto accessKey = [&](uint32_t key, bool insert_slot = false) -> uint32_t {
        auto sit = stash_.find(key);
        const bool on_shard = (sit == stash_.end());
        uint32_t logical;
        uint64_t tag;
        if (on_shard) {
            const auto& kl = key_loc.at(key);
            logical = kl.first;
            tag     = kl.second;
            if (tag == 0)
                std::cerr << "[QueryProxy] WARNING: key " << key << " has no handle tag\n";
        } else {
            logical = sit->second.logical_shard;
            tag     = sit->second.tag;
            // only records that were in the stash before this epoch (an EXTRACT
            // of this epoch has val_known = false; its value arrives in the reply)
            if (sit->second.val_known) plan.pre_stash_values.emplace(key, sit->second.val);
        }
        const uint32_t vid   = vros_.vroIdOfShard(logical);
        const uint32_t cover = vros_.coverShard(vid, logical, rng_);
        if (on_shard) {
            fresh[key] = {plan.ops.size(), logical};
            emit(logical, false, key, tag);
            StashEntry e;
            e.key = key;
            e.tag = tag;
            e.logical_shard = logical;
            e.val_known = false;
            sit = stash_.emplace(key, e).first;
            if (tag) stash_tag_[tag] = key;
        } else {
            emit(logical, true, 0, 0);
        }
        emit(cover, true, 0, 0);
        sit->second.logical_shard = vros_.rootTransition(vid, logical, rng_);
        remap_n_ += 1;                                   // (10/28/26) eps sensitivity: empirical stay rate
        if (sit->second.logical_shard == logical) remap_stay_ += 1;
        countSlot(vid, insert_slot);
        plan.accessed_keys.insert(key);
        return vid;
    };
    auto exists = [&](uint32_t key) { return stash_.count(key) != 0 || key_loc.count(key) != 0; };

    for (const auto& txn : node.txns) {
        const bool touch_only = touchOnly(txn, vaborted);
        for (const auto& q : txn.queries) {
            if (!q.received) continue;
            if (q.obj_key != kReservedDummyKey && exists(q.obj_key)) {
                accessKey(q.obj_key);
                ++plan.slots_workload_real;
            } else if (!touch_only && (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE)) {
                PlacementResult pr = vros_.placeInsert(pi_rng_, rng_);
                StashEntry e;
                e.key = q.obj_key;
                e.tag = pr.tag;
                e.logical_shard = pr.shard;
                e.val_known = true;
                stash_.emplace(q.obj_key, e);
                stash_tag_[pr.tag] = q.obj_key;
                plan.created_keys.insert(q.obj_key);
                accessKey(q.obj_key, /*insert_slot=*/true);
                ++plan.slots_insert;
            } else {
                dummyAccess(vros_.sampleVroForDummy(pi_rng_));
                ++plan.slots_workload_dummy;
            }
        }
    }

    for (const auto& it : sweep) {
        if (it.padding) { dummyAccess(it.vro_id); ++plan.slots_sweep_padding; continue; }
        uint32_t key = 0;
        bool found = false;
        auto st = stash_tag_.find(it.tag);
        if (st != stash_tag_.end()) {
            key = st->second;
            found = true;
        } else {
            auto tl = tag_loc.find(it.tag);
            if (tl != tag_loc.end()) {
                key = tl->second.second;
                found = true;
                if (!key_loc.count(key)) key_loc[key] = {tl->second.first, it.tag};
            }
        }
        if (!found) { dummyAccess(it.vro_id); ++plan.slots_sweep_padding; continue; }
        ++plan.slots_sweep_record;
        if (accessKey(key) != it.vro_id)
            std::cerr << "[QueryProxy] WARNING: swept handle resolved outside its VRO\n";
    }

    // (v8.9 Def 3.17) in-place retention.  Only the op TYPE on the real shard
    // changes (EXTRACT -> RETAIN_READ / RETAIN_WRITE); every contact pair and
    // every logical position is exactly as planned above.
    if (params_.in_place && !fresh.empty()) {
        std::unordered_map<uint32_t, const std::string*> final_val;
        for (const auto& txn : dedup.oram_ops.txns)
            for (const auto& q : txn.queries)
                if (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE) final_val[q.obj_key] = &q.val;
        for (const auto& kv : fresh) {
            const uint32_t key = kv.first;
            auto sit = stash_.find(key);
            if (sit == stash_.end() || sit->second.logical_shard != kv.second.second || sit->second.tag == 0) continue;
            auto fs = dedup.final_state.find(key);
            if (fs != dedup.final_state.end() && fs->second != ObjFinalState::EXISTS) continue;   // delete / recreate: extract
            BatchedQuery& q = plan.ops.at(kv.second.first).second;
            auto fv = final_val.find(key);
            if (fv != final_val.end() && fs != dedup.final_state.end()) {
                q.op = WireOpCode::RETAIN_WRITE;                 // C1: the validated final version only
                q.val = *fv->second;
            } else {
                q.op = WireOpCode::RETAIN_READ;
            }
            plan.retained[sit->second.tag] = key;
            if (sit->second.tag) stash_tag_.erase(sit->second.tag);
            stash_.erase(sit);
        }
    }
    return plan;
}

std::vector<ShardBatch> QueryProxy::buildAccessBatches(const EpochPlan& plan) {
    // (10/25/26) index first, copy the ops in parallel, then shuffle shard by
    // shard in ascending shard order exactly as before (same rng_ draws).
    std::map<uint32_t, std::vector<uint32_t>> idx;
    for (uint32_t i = 0; i < plan.ops.size(); ++i) idx[plan.ops[i].first].push_back(i);
    std::vector<ShardBatch> out(idx.size());
    std::vector<const std::vector<uint32_t>*> lists;
    lists.reserve(idx.size());
    for (auto& kv : idx) { out[lists.size()].shard_id = kv.first; lists.push_back(&kv.second); }
    qpParallelFor(out.size(), [&](size_t b) {
        out[b].queries.reserve(lists[b]->size());
        for (uint32_t i : *lists[b]) out[b].queries.push_back(plan.ops[i].second);
    });
    for (auto& b : out) std::shuffle(b.queries.begin(), b.queries.end(), rng_);
    return out;
}

std::unordered_map<uint32_t, std::vector<WireResult>>
QueryProxy::dispatchBatches(const std::vector<ShardBatch>& batches, uint64_t epoch, int pace_round) {
    requireKey();
    std::unordered_map<uint32_t, std::vector<WireResult>> all_results;
    std::vector<std::string> sealed_all(batches.size());
    qpParallelFor(batches.size(), [&](size_t bi) {   // phase 0: seal every batch (parallel)
        const ShardBatch& b = batches[bi];
        std::vector<WireOp> ops;
        ops.reserve(b.queries.size());
        for (const auto& q : b.queries) {
            WireOp w;
            w.op       = static_cast<uint8_t>(q.op);
            w.is_dummy = q.is_dummy;
            w.key      = q.obj_key;
            w.tag      = q.tag;
            w.val      = q.val;
            ops.push_back(std::move(w));
        }
        sealed_all[bi] = encryptBuffer(encodeEpoch(epoch) + serializeBatch(ops, params_.record_bytes),
                                       key_, ProxyOp::BATCH_EXEC);
    });
    for (const auto& x : sealed_all) last_bytes_ += x.size();
    if (pace_round >= 0) paceRound(pace_round);   // M6 deadline, then only sends
    for (size_t i = 0; i < batches.size(); ++i)   // phase 1: send every batch
        transport().send(batches[i].shard_id, ProxyOp::BATCH_EXEC, sealed_all[i]);
    std::vector<std::string> replies(batches.size());
    for (size_t i = 0; i < batches.size(); ++i)    // phase 2: collect every reply
        if (transport().recv(batches[i].shard_id, replies[i]) != ProxyOp::BATCH_REPLY)
            throw std::runtime_error("dispatchBatches: unexpected reply opcode");
    std::vector<std::vector<WireResult>> opened(batches.size());
    qpParallelFor(batches.size(), [&](size_t i) {  // open in parallel
        opened[i] = deserializeBatchReply(decryptBuffer(replies[i], key_, ProxyOp::BATCH_REPLY), params_.record_bytes);
        if (opened[i].size() != batches[i].queries.size())
            throw std::runtime_error("dispatchBatches: short reply from shard " + std::to_string(batches[i].shard_id));
    });
    for (size_t i = 0; i < batches.size(); ++i) all_results[batches[i].shard_id] = std::move(opened[i]);
    return all_results;
}

void QueryProxy::eraseStash(uint32_t key) {
    auto it = stash_.find(key);
    if (it == stash_.end()) return;
    if (it->second.tag) stash_tag_.erase(it->second.tag);
    stash_.erase(it);
}

std::unordered_map<uint32_t, std::string> QueryProxy::applyEpochResults(
    const EpochPlan& plan, const DedupResult& dedup,
    const std::unordered_map<uint32_t, std::vector<WireResult>>& results) {
    std::unordered_map<uint32_t, std::string> pre;
    for (uint32_t key : plan.accessed_keys) {
        if (plan.created_keys.count(key)) continue;
        auto it = plan.pre_stash_values.find(key);
        if (it != plan.pre_stash_values.end()) pre[key] = it->second;
    }
    for (const auto& kv : results) {
        for (const auto& r : kv.second) {
            if (r.tag == 0) continue;
            auto rt = plan.retained.find(r.tag);               // v8.9 RETAIN: value before this epoch
            if (rt != plan.retained.end()) { pre[rt->second] = r.val; continue; }
            auto t = stash_tag_.find(r.tag);
            if (t == stash_tag_.end()) continue;
            StashEntry& e = stash_.at(t->second);
            if (e.val_known) continue;
            e.val = r.val;
            e.val_known = true;
            pre[e.key] = r.val;
        }
    }
    std::unordered_set<uint32_t> retained_keys;                   // v8.9 RETAIN: stay on their shard
    for (const auto& rk : plan.retained) retained_keys.insert(rk.second);
    std::unordered_map<uint32_t, const std::string*> final_val;   // no value copies
    final_val.reserve(dedup.final_state.size());
    for (const auto& txn : dedup.oram_ops.txns)
        for (const auto& q : txn.queries)
            if (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE) final_val[q.obj_key] = &q.val;
    for (const auto& kv : dedup.final_state) {
        const uint32_t key = kv.first;
        switch (kv.second) {
        case ObjFinalState::TERMINAL_DELETE:
        case ObjFinalState::ABSENT:
            eraseStash(key);
            break;
        case ObjFinalState::EXISTS:
        case ObjFinalState::RECREATED: {
            auto it = stash_.find(key);
            if (it == stash_.end()) {
                if (!retained_keys.count(key)) std::cerr << "[QueryProxy] WARNING: live key " << key << " not in stash\n";
                break;
            }
            auto fv = final_val.find(key);
            if (fv != final_val.end()) {
                it->second.val = *fv->second;
                it->second.val_known = true;
            }
            break;
        }
        }
    }
    for (const auto& kv : stash_)
        if (!kv.second.val_known)
            throw std::runtime_error("applyEpochResults: stash key " + std::to_string(kv.first) +
                                     " has no value (EXTRACT reply missing)");
    if (params_.stash_limit && stash_.size() > params_.stash_limit)
        throw std::runtime_error("QP stash exceeds stash_limit (E_stash) - abort");
    ++epochs_done_;
    eviction_pending_ = (epochs_done_ % params_.evict_every == 0);
    return pre;
}

// ============================================================================
// VRO-local eviction (Def 3.9)
// ============================================================================
std::vector<ShardBatch> QueryProxy::planEviction() {
    std::vector<ShardBatch> out;
    if (!eviction_pending_) return out;
    if (!evict_keys_.empty())
        throw std::runtime_error("planEviction: previous eviction neither committed nor aborted");
    std::unordered_map<uint32_t, std::vector<uint32_t>> by_shard;
    for (const auto& kv : stash_) by_shard[kv.second.logical_shard].push_back(kv.first);
    for (auto& kv : by_shard) std::sort(kv.second.begin(), kv.second.end());

    // (10/25/26) capacity checks and bookkeeping in the original order, the
    // value copies in parallel, then the shuffles in the original order.
    struct Job { uint32_t shard, B; size_t take; const std::vector<uint32_t>* keys; };
    std::vector<Job> jobs;
    for (uint32_t vid : vros_.aliveIds()) {
        const uint32_t B = vros_.evictionSlotsPerShard(vid);
        for (uint32_t shard : vros_.vro(vid).shards) {
            auto& keys = by_shard[shard];
            const size_t take = std::min<size_t>(B, keys.size());
            auto rem = remaining_.find(shard);
            uint32_t remaining = (rem != remaining_.end()) ? rem->second : params_.shard_capacity;
            if (take > remaining) {
                abortEviction();
                throw std::runtime_error("planEviction: shard " + std::to_string(shard) +
                                         " would exceed capacity (E_cap) - abort");
            }
            for (size_t i = 0; i < take; ++i) {
                stash_.at(keys[i]).in_flight = true;
                evict_keys_.push_back(keys[i]);
            }
            evict_real_[shard] += static_cast<uint32_t>(take);
            last_evict_real_ += take;
            last_evict_dummy_ += B - take;
            jobs.push_back({shard, B, take, &keys});
        }
    }
    out.resize(jobs.size());
    qpParallelFor(jobs.size(), [&](size_t j) {
        const Job& jb = jobs[j];
        ShardBatch& sb = out[j];
        sb.shard_id = jb.shard;
        sb.queries.reserve(jb.B);
        for (size_t i = 0; i < jb.take; ++i) {
            const StashEntry& e = stash_.at((*jb.keys)[i]);
            BatchedQuery w;
            w.op = WireOpCode::WRITE;
            w.obj_key = e.key;
            w.tag = e.tag;
            w.val = e.val;
            sb.queries.push_back(std::move(w));
        }
        while (sb.queries.size() < jb.B) {
            BatchedQuery d;
            d.op = WireOpCode::WRITE;
            d.is_dummy = true;
            d.val.assign(params_.record_bytes, '\0');
            sb.queries.push_back(std::move(d));
        }
    });
    for (auto& sb : out) std::shuffle(sb.queries.begin(), sb.queries.end(), rng_);
    return out;
}

void QueryProxy::commitEviction() {
    for (uint32_t key : evict_keys_) eraseStash(key);
    for (const auto& kv : evict_real_) {
        auto rem = remaining_.find(kv.first);
        uint32_t remaining = (rem != remaining_.end()) ? rem->second : params_.shard_capacity;
        remaining_[kv.first] = remaining >= kv.second ? remaining - kv.second : 0;
    }
    evict_keys_.clear();
    evict_real_.clear();
}

void QueryProxy::abortEviction() {
    for (uint32_t key : evict_keys_) {
        auto it = stash_.find(key);
        if (it != stash_.end()) it->second.in_flight = false;
    }
    evict_keys_.clear();
    evict_real_.clear();
}

std::vector<uint32_t> QueryProxy::finishEviction() {
    if (!evict_keys_.empty())
        throw std::runtime_error("finishEviction: commitEviction() or abortEviction() first");
    eviction_pending_ = false;
    return vros_.finishEvictionWindow(epochs_done_);
}

// ============================================================================
// IOO activation (D1)
// ============================================================================
IooProvisionDecision QueryProxy::planIooForNextEpoch() const {
    uint32_t min_new_id = 0;
    for (const auto& kv : links_) min_new_id = std::max(min_new_id, kv.first + 1);
    return vros_.planProvision(min_new_id);
}

void QueryProxy::activateIoo(uint32_t a, uint32_t b) {
    vros_.activateIoo(a, b, epochs_done_);
    remaining_[a] = params_.shard_capacity;          // C_usable
    remaining_[b] = params_.shard_capacity;
}

// (11/05/26) Two-phase growth.  Every decision reads only the QP's lineage counters,
// C_t, g_t and whether a step is settling - all functions of the insertion stream and
// pi - never shard occupancy.  Start: one fixed-length GROW round to every SP.
void QueryProxy::startGrowth() {
    broadcastControl(ProxyOp::GROW, ProxyOp::GROW_ACK, epochs_done_, /*must_reach_all=*/true);
    growing_ = true;
    settle_left_ = uint64_t(params_.shard_leaves) << (grow_g_ + 1);   // L_new: every leaf path once
    cost_.grow_starts += 1;
}

void QueryProxy::settleRound(uint32_t n) {
    if (n == 0) return;
    std::string extra;
    for (int i = 3; i >= 0; --i) extra.push_back(static_cast<char>(n >> (8 * i)));
    broadcastControl(ProxyOp::SETTLE, ProxyOp::SETTLE_ACK, epochs_done_, /*must_reach_all=*/true, -1, extra);
    settle_left_ -= std::min<uint64_t>(settle_left_, n);
    cost_.settle_evictions += n;
}

void QueryProxy::releaseGrowth() {
    growing_ = false;
    settle_left_ = 0;
    grow_g_ += 1;
    params_.shard_capacity *= 2;                      // C_t doubles: caps alpha|V|C_t, thresholds, s_V
    vros_.setShardCapacity(params_.shard_capacity);
    cost_.grow_releases += 1;
}

uint32_t QueryProxy::ensureProvisioned() {
    uint32_t activated = 0;
    if (params_.grow_max > 0) {
        for (;;) {
            const bool need = vros_.headroom() < params_.q_max;   // next epoch's inserts might not fit
            if (growing_) {
                if (!need) break;
                // Insertions would have to wait for the release (proof (P1)).  Instead the
                // remaining settling evictions run now and the step is released at once
                // (a counter-determined, public event; counted as grow_catchups).
                settleRound(static_cast<uint32_t>(settle_left_));
                releaseGrowth();
                cost_.grow_catchups += 1;
                continue;
            }
            if (grow_g_ >= params_.grow_max) break;               // C_t = C_max: (D1) from now on
            if (need || vros_.allAtGrowthThreshold(params_.alpha_grow)) { startGrowth(); continue; }
            break;
        }
        if (growing_ || grow_g_ < params_.grow_max) return activated;
    }
    for (;;) {
        IooProvisionDecision d = planIooForNextEpoch();
        if (!d.create_new_ioo) return activated;
        if (!provisioner_)
            throw std::runtime_error("ensureProvisioned: headroom < q_max but no IOO provisioner "
                                     "registered (setIooProvisioner); refusing to continue");
        provisioner_(d.new_shard_ids[0], d.new_shard_ids[1]);   // idempotent; builds + connects
        activateIoo(d.new_shard_ids[0], d.new_shard_ids[1]);
        ++activated;
    }
}

// ============================================================================
// Durability: checkpoint + intent
// ============================================================================
void QueryProxy::saveCheckpoint() const {
    if (checkpoint_path_.empty()) throw std::runtime_error("saveCheckpoint: no checkpoint path");
    requireKey();
    std::string s;
    putU32(s, 0x44464C58u);        // "DFLX"
    putU32(s, 2);                  // format version (2: + growth state)
    putU64(s, epochs_done_);
    std::string vb;
    vros_.serialize(vb);
    putStr(s, vb);
    putU32(s, static_cast<uint32_t>(stash_.size()));
    for (const auto& kv : stash_) {
        const StashEntry& e = kv.second;
        putU32(s, e.key); putU64(s, e.tag); putStr(s, e.val);
        putU32(s, e.logical_shard); putU8(s, e.val_known);
    }
    putU32(s, static_cast<uint32_t>(remaining_.size()));
    for (const auto& kv : remaining_) { putU32(s, kv.first); putU32(s, kv.second); }
    std::ostringstream r1, r2;
    r1 << rng_;
    r2 << pi_rng_;
    putStr(s, r1.str());
    putStr(s, r2.str());
    putU32(s, grow_g_); putU8(s, growing_); putU64(s, settle_left_); putU32(s, params_.shard_capacity);
    writeFileDurably(checkpoint_path_, encryptBuffer(s, key_, ProxyOp::CHECKPOINT_BLOB));
}

void QueryProxy::loadCheckpoint() {
    requireKey();
    std::string sealed;
    if (!readFile(checkpoint_path_, sealed))
        throw std::runtime_error("loadCheckpoint: no checkpoint at " + checkpoint_path_);
    const std::string s = decryptBuffer(sealed, key_, ProxyOp::CHECKPOINT_BLOB);
    Rd r(s);
    if (r.u32() != 0x44464C58u || r.u32() != 2) throw std::runtime_error("loadCheckpoint: bad format");
    epochs_done_ = r.u64();
    vros_.deserialize(r.str());
    stash_.clear();
    stash_tag_.clear();
    const uint32_t ns = r.u32();
    for (uint32_t i = 0; i < ns; ++i) {
        StashEntry e;
        e.key = r.u32(); e.tag = r.u64(); e.val = r.str();
        e.logical_shard = r.u32(); e.val_known = r.u8() != 0;
        stash_[e.key] = e;
        if (e.tag) stash_tag_[e.tag] = e.key;
    }
    remaining_.clear();
    const uint32_t nr = r.u32();
    for (uint32_t i = 0; i < nr; ++i) { uint32_t a = r.u32(); remaining_[a] = r.u32(); }
    std::istringstream r1(r.str()), r2(r.str());
    r1 >> rng_;
    r2 >> pi_rng_;
    grow_g_ = r.u32(); growing_ = r.u8() != 0; settle_left_ = r.u64(); params_.shard_capacity = r.u32();
    vros_.setShardCapacity(params_.shard_capacity);
    eviction_pending_ = false;
    evict_keys_.clear();
    evict_real_.clear();
}

void QueryProxy::writeIntent(const EpochNode& node) const {
    if (checkpoint_path_.empty()) return;
    std::string s;
    putU64(s, epochs_done_ + 1);
    putU64(s, node.epoch_id);
    putU32(s, static_cast<uint32_t>(node.txns.size()));
    for (const auto& t : node.txns) {
        putU32(s, t.client_id); putU32(s, t.txn_id); putU64(s, t.timestamp);
        putU32(s, static_cast<uint32_t>(t.queries.size()));
        for (const auto& q : t.queries) {
            putU32(s, q.obj_key); putU8(s, static_cast<uint8_t>(q.op));
            putU8(s, q.received); putU8(s, q.last_one); putStr(s, q.val);
        }
    }
    writeFileDurably(checkpoint_path_ + ".intent", encryptBuffer(s, key_, ProxyOp::INTENT_BLOB));
}

bool QueryProxy::readIntent(EpochNode& node) const {
    std::string sealed;
    if (checkpoint_path_.empty() || !readFile(checkpoint_path_ + ".intent", sealed)) return false;
    const std::string s = decryptBuffer(sealed, key_, ProxyOp::INTENT_BLOB);
    Rd r(s);
    const uint64_t epoch_number = r.u64();
    if (epoch_number != epochs_done_ + 1) return false;     // stale intent (already durable)
    node = EpochNode();
    node.epoch_id = r.u64();
    const uint32_t nt = r.u32();
    for (uint32_t i = 0; i < nt; ++i) {
        Txn t;
        t.client_id = r.u32(); t.txn_id = r.u32(); t.timestamp = r.u64();
        const uint32_t nq = r.u32();
        for (uint32_t j = 0; j < nq; ++j) {
            Query q;
            q.obj_key = r.u32(); q.op = static_cast<QueryOp>(r.u8());
            q.received = r.u8() != 0; q.last_one = r.u8() != 0; q.val = r.str();
            t.queries.push_back(std::move(q));
        }
        node.txns.push_back(std::move(t));
    }
    return true;
}

void QueryProxy::removeIntent() const {
    if (!checkpoint_path_.empty()) (void)::unlink((checkpoint_path_ + ".intent").c_str());
}

void QueryProxy::broadcastControl(ProxyOp op, ProxyOp expect, uint64_t epoch, bool must_reach_all,
                                  int pace_round, const std::string& extra) {
    std::vector<uint32_t> shards = transport().shards();
    std::vector<uint32_t> sent;
    std::vector<std::string> sealed;
    for (size_t i = 0; i < shards.size(); ++i) sealed.push_back(encryptBuffer(encodeEpoch(epoch) + extra, key_, op));
    if (pace_round >= 0) paceRound(pace_round);
    for (size_t i = 0; i < shards.size(); ++i) {
        const uint32_t s = shards[i];
        try {
            transport().send(s, op, sealed[i]);
            sent.push_back(s);
        } catch (const std::exception& ex) {
            if (must_reach_all) throw;
            std::cerr << "[QueryProxy] control message to shard " << s << " failed: " << ex.what() << "\n";
        }
    }
    for (uint32_t s : sent) {
        try {
            std::string reply;
            if (transport().recv(s, reply) != expect)
                throw std::runtime_error("unexpected control reply");
            if (decodeEpoch(decryptBuffer(reply, key_, expect)) != epoch)
                throw std::runtime_error("control reply for the wrong epoch");
        } catch (const std::exception& ex) {
            if (must_reach_all) throw;
            std::cerr << "[QueryProxy] control ack from shard " << s << " failed: " << ex.what() << "\n";
        }
    }
}

// ============================================================================
// One full, atomic epoch
// ============================================================================
// M6: release send round k of the current epoch at pace_start_ + (k+1)*pace.
void QueryProxy::paceRound(int k) {
    if (params_.pace_round_us == 0) return;
    const auto deadline = pace_start_ + std::chrono::microseconds(
        static_cast<int64_t>(k + 1) * params_.pace_round_us);
    if (std::chrono::steady_clock::now() > deadline) { ++pace_misses_; return; }
    // Sleep until shortly before the deadline, then spin.  A plain
    // sleep_until wakes up with a latency that depends on how long the thread
    // slept (timer slack, CPU idle states), i.e. on how long the QP computed;
    // measured: a ~20 us shift between light and heavy workloads.  Spinning
    // over the last stretch removes that dependence.
    const auto spin_from = deadline - std::chrono::microseconds(500);
    if (std::chrono::steady_clock::now() < spin_from) std::this_thread::sleep_until(spin_from);
    while (std::chrono::steady_clock::now() < deadline) { /* spin */ }
}

QueryProxy::EpochOutcome QueryProxy::runEpoch(const EpochNode& node) {
    if (recovery_required_)
        throw std::runtime_error("runEpoch: recovery required (call recover())");
    pace_start_ = std::chrono::steady_clock::now();
    EpochOutcome out;
    out.epoch_number = epochs_done_ + 1;
    // (Re)derive admission status (idempotent; needed when replaying).
    forEachStatus(queue_mu_, client_status_, node.txns,
                  [&](size_t i, TxnStatus& st) { st = admissionStatus(node.txns[i]); });
    using pclk = std::chrono::steady_clock;
    auto ms = [](pclk::time_point a, pclk::time_point b) { return std::chrono::duration<double, std::milli>(b - a).count(); };
    phase_ = PhaseTimes();
    const auto p0 = pclk::now();
    try {
        writeIntent(node);
        out.iooActivated += ensureProvisioned();
        const auto p1 = pclk::now(); phase_.provision = ms(p0, p1);
        std::vector<SweepItem> sweep = nextSweepItems();
        std::vector<ObjectProbe> probes = buildResolveList(node, sweep);
        const auto p2 = pclk::now(); phase_.resolve_build = ms(p1, p2); phase_.probes = probes.size();
        last_bytes_ = 0;
        MergedProbeResult merged = probePositions(probes, /*pace_round=*/0);
        const auto p3 = pclk::now(); phase_.resolve_round = ms(p2, p3);   // seal + round + merge
        const uint64_t resolve_bytes = last_bytes_;
        out.dedup = dedupVersionChains(node, initialExists(node, merged));
        markValidation(node, out.dedup);
        const auto p4 = pclk::now(); phase_.dedup = ms(p3, p4);
        EpochPlan plan = planEpoch(node, merged, out.dedup, sweep);
        const auto p5 = pclk::now(); phase_.plan = ms(p4, p5); phase_.plan_ops = plan.ops.size();
        last_bytes_ = 0;
        std::vector<ShardBatch> access_batches = buildAccessBatches(plan);
        auto results = dispatchBatches(access_batches, out.epoch_number, /*pace_round=*/1);
        const auto p6 = pclk::now(); phase_.access_round = ms(p5, p6);    // build + seal + round + open
        const uint64_t access_bytes = last_bytes_;
        out.pre_epoch_values = applyEpochResults(plan, out.dedup, results);
        const auto p7 = pclk::now(); phase_.apply = ms(p6, p7);
        uint64_t evict_bytes = 0;
        last_evict_real_ = last_evict_dummy_ = 0;
        if (evictionPending()) {
            last_bytes_ = 0;
            std::vector<ShardBatch> ev = planEviction();
            const auto e1 = pclk::now(); phase_.evict_plan = ms(p7, e1);
            dispatchBatches(ev, out.epoch_number, /*pace_round=*/2);
            const auto e2 = pclk::now(); phase_.evict_round = ms(e1, e2);
            evict_bytes = last_bytes_;
            commitEviction();
            out.merged_vros = finishEviction();
            out.evicted = true;
            if (growing_) {                               // (11/05/26) settling: e_x per eviction window
                settleRound(static_cast<uint32_t>(std::min<uint64_t>(params_.settle_ex, settle_left_)));
                if (settle_left_ == 0) releaseGrowth();
            }
            phase_.evict_finish = ms(e2, pclk::now());
        }
        out.iooActivated += ensureProvisioned();
        forEachStatus(queue_mu_, client_status_, node.txns, [](size_t, TxnStatus& st) {
            if (st == TxnStatus::VALIDATED) st = TxnStatus::EXECUTED;
        });
        CostStats& cs = cost_;
        cs.epochs += 1;
        cs.slots_workload_real += plan.slots_workload_real;
        cs.slots_insert += plan.slots_insert;
        cs.slots_workload_dummy += plan.slots_workload_dummy;
        cs.slots_sweep_record += plan.slots_sweep_record;
        cs.slots_sweep_padding += plan.slots_sweep_padding;
        cs.evict_writes_real += last_evict_real_;
        cs.evict_writes_dummy += last_evict_dummy_;
        cs.evictions += out.evicted ? 1 : 0;
        cs.retains += plan.retained.size();
        cs.sp_ops += plan.ops.size() + last_evict_real_ + last_evict_dummy_;
        for (const auto& op : plan.ops) (op.second.is_dummy ? cs.access_ops_dummy : cs.access_ops_real) += 1;
        cs.resolve_bytes += resolve_bytes;
        cs.access_bytes += access_bytes;
        cs.evict_bytes += evict_bytes;
        cs.merges += out.merged_vros.size();
        cs.ioo_activations += out.iooActivated;
        if (!checkpoint_path_.empty()) {
            saveCheckpoint();                      // DURABILITY POINT
            removeIntent();
            out.durable = true;
        }
    } catch (...) {
        recovery_required_ = true;
        throw;
    }
    phase_.total = ms(p0, pclk::now());
    phase_.stash_size = stash_.size();
    if (out.durable) {
        forEachStatus(queue_mu_, client_status_, node.txns, [](size_t, TxnStatus& st) {
            if (st == TxnStatus::EXECUTED) st = TxnStatus::COMMITTED;
        });
        broadcastControl(ProxyOp::EPOCH_COMMIT, ProxyOp::EPOCH_COMMIT_ACK, out.epoch_number,
                         /*must_reach_all=*/false, /*pace_round=*/3);   // GC only; a miss is harmless
    }
    return out;
}

bool QueryProxy::recover(EpochOutcome* replayed) {
    if (checkpoint_path_.empty())
        throw std::runtime_error("recover: no checkpoint path configured");
    loadCheckpoint();
    // Every reachable shard must undo all mutations after the checkpoint.
    broadcastControl(ProxyOp::ROLLBACK, ProxyOp::ROLLBACK_ACK, epochs_done_, /*must_reach_all=*/true);
    recovery_required_ = false;
    EpochNode node;
    if (!readIntent(node)) return false;
    EpochOutcome o = runEpoch(node);               // deterministic replay (restored RNGs)
    if (replayed) *replayed = std::move(o);
    return true;
}


// ============================================================================
// Step 8 - version-chain dedup (epoch-local deterministic serial semantics,
//          DELETE state machine)
// ----------------------------------------------------------------------------
// See Query_Proxy.h for the rule set.  Key points fixed here:
//   * ABORTED/incomplete txns are skipped — their ops never enter a chain.
//   * Surviving ops go back into COPIES of their ORIGINAL txns (keeping
//     client_id/txn_id/timestamp), so statusOf() + result routing still work.
//   * DELETE is a real segment boundary with a state machine:
//       EXISTS --DELETE--> DELETED --INSERT--> RECREATED(=EXISTS for a new life)
//     DELETE resets the in-epoch "latest write" so a later read cannot see a
//     pre-delete value.  A READ of a DELETED object depends on WHO deleted it:
//     the same txn (read-your-own-delete) -> NOT_FOUND; an earlier txn -> the
//     reading txn ABORTS (handled in the validation pass).
//   * served reads carry a stable (client_id, txn_id, query_idx) identity.
// ============================================================================
QueryProxy::DedupResult QueryProxy::dedupVersionChains(
    const EpochNode& node,
    const std::unordered_map<uint32_t,bool>& initial_exists) const {
    DedupResult out;
    out.oram_ops.epoch_id = node.epoch_id;

    // ── TRANSACTION VALIDATION PASS (atomicity) ─────────────────────────────
    // Before any per-object dedup, scan txns in TIMESTAMP order and simulate a
    // temporary logical "deleted?" state per object.  A txn ABORTS iff one of
    // its READs hits an object currently DELETED by a DIFFERENT (earlier) txn
    // (cross-txn read-after-delete).  Reading an object THIS txn itself deleted
    // is read-your-own-delete -> NOT_FOUND, not an abort.
    //
    // An aborted txn's writes are NOT applied to the temporary state, so its
    // effects never influence later txns OR the per-object chains (we skip
    // aborted txns when grouping below).  This gives transaction atomicity:
    // an abort discards the txn on ALL keys at once.
    //
    // Only COMMITTED txns (passed the completeness check) are considered; the
    // rest are already excluded from execution.
    std::set<std::pair<uint32_t,uint32_t>> validation_aborted;
    // RECEIVED status of every txn, looked up ONCE (statusOf takes a lock).
    std::vector<char> eligible(node.txns.size(), 0);
    {
        std::lock_guard<std::mutex> lk(queue_mu_);
        uint32_t last_c = 0;
        const std::unordered_map<uint32_t, TxnStatus>* inner = nullptr;
        bool have = false;
        for (size_t ti = 0; ti < node.txns.size(); ++ti) {
            const Txn& t = node.txns[ti];
            if (!have || t.client_id != last_c) {
                auto cit = client_status_.find(t.client_id);
                inner = cit == client_status_.end() ? nullptr : &cit->second;
                last_c = t.client_id; have = true;
            }
            if (!inner) continue;
            auto tit = inner->find(t.txn_id);
            eligible[ti] = tit != inner->end() && tit->second == TxnStatus::RECEIVED;
        }
    }
    bool any_delete = false;
    for (const auto& txn : node.txns)
        for (const auto& q : txn.queries) any_delete |= (q.op == QueryOp::DELETE);
    // Without any DELETE in the epoch no READ can hit a deleted object, so the
    // validation pass below cannot abort anything: skip it.
    if (any_delete) {
        // order txns by timestamp.
        std::vector<const Txn*> ordered;
        for (size_t ti = 0; ti < node.txns.size(); ++ti) {
            if (!eligible[ti]) continue;
            ordered.push_back(&node.txns[ti]);
        }
        std::sort(ordered.begin(), ordered.end(),
            [](const Txn* a, const Txn* b){ return a->timestamp < b->timestamp; });

        // temporary state: obj_key -> deleted-by (client,txn) if currently deleted.
        std::map<uint32_t, std::pair<uint32_t,uint32_t>> deleted_by;

        for (const Txn* tp : ordered) {
            const Txn& t = *tp;
            auto self = std::make_pair(t.client_id, t.txn_id);
            bool txn_abort = false;
            // Local overlay of THIS txn's own effects so far (read-your-own-
            // effects).  Three states per object:
            //   (absent)  = UNTOUCHED : this txn hasn't touched it yet
            //   DELETED   = this txn deleted it (and hasn't recreated it)
            //   EXISTS    = this txn wrote/recreated it (insert or update)
            // READ resolution:
            //   local EXISTS  -> read the txn's own value (normal, no abort)
            //   local DELETED -> the txn deleted it itself -> NOT_FOUND, no abort
            //   local UNTOUCHED -> consult epoch-global deleted_by: if an EARLIER
            //                      txn deleted it -> ABORT; else normal read.
            enum class Local { EXISTS, DELETED };
            std::map<uint32_t, Local> local;

            for (const auto& q : t.queries) {
                if (q.op == QueryOp::READ) {
                    auto lit = local.find(q.obj_key);
                    if (lit != local.end()) {
                        // touched by this txn: read-your-own-effects, never abort.
                        // (DELETED -> NOT_FOUND, EXISTS -> own value; both fine
                        //  here in validation.)
                    } else {
                        // untouched locally: check epoch-global deletion.
                        if (deleted_by.find(q.obj_key) != deleted_by.end()) {
                            txn_abort = true;   // earlier txn deleted it
                            break;
                        }
                    }
                } else if (q.op == QueryOp::DELETE) {
                    local[q.obj_key] = Local::DELETED;
                } else if (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE) {
                    local[q.obj_key] = Local::EXISTS;   // wrote/recreated
                }
            }

            if (txn_abort) {
                validation_aborted.insert(self);
                continue;   // do NOT apply this txn's writes/deletes to state.
            }
            // txn valid: apply its net delete/insert effects to global state.
            for (const auto& q : t.queries) {
                if (q.op == QueryOp::DELETE) {
                    deleted_by[q.obj_key] = self;
                } else if (q.op == QueryOp::INSERT || q.op == QueryOp::UPDATE) {
                    deleted_by.erase(q.obj_key);   // object exists again
                }
            }
        }
    }
    // Record validation aborts so the caller marks them ABORTED.
    for (const auto& a : validation_aborted)
        out.aborted.push_back(a);

    struct OpRec {
        uint64_t ts;
        uint32_t in_txn;      // index within its txn (tie-break at same ts) +
                              // stable identity for served reads
        QueryOp  op;
        const std::string* val;   // points into node (no copy)
        uint32_t client_id;
        uint32_t txn_id;
    };

    // Group ops by object, SKIPPING non-COMMITTED txns AND validation-aborted
    // txns (their effects must not enter any version chain — atomicity).
    std::unordered_map<uint32_t, std::vector<OpRec>> by_obj;
    by_obj.reserve(node.txns.size() * 2);
    for (size_t ti = 0; ti < node.txns.size(); ++ti) {
        const Txn& txn = node.txns[ti];
        if (!eligible[ti]) continue;
        if (!validation_aborted.empty() && validation_aborted.count({txn.client_id, txn.txn_id})) continue;
        for (uint32_t i = 0; i < txn.queries.size(); ++i) {
            const Query& q = txn.queries[i];
            by_obj[q.obj_key].push_back(
                OpRec{ txn.timestamp, i, q.op, &q.val, txn.client_id, txn.txn_id });
        }
    }

    // Surviving ORAM ops keyed by ORIGINAL (client_id, txn_id).  We keep each
    // op's query_idx so we can restore program order when rebuilding the txn.
    struct Survivor { uint64_t ts = 0; std::vector<std::pair<uint32_t, Query>> ops; };
    std::unordered_map<uint64_t, Survivor> survivor_ops;  // (client_id << 32 | txn_id) -> ops
    survivor_ops.reserve(node.txns.size());

    auto add_survivor = [&](const OpRec& src, QueryOp op,
                            const std::string& val, uint32_t key) -> void {
        Survivor& sv = survivor_ops[(uint64_t(src.client_id) << 32) | src.txn_id];
        sv.ts = src.ts;
        Query q; q.obj_key = key; q.op = op; q.val = val; q.received = true;
        sv.ops.push_back({ src.in_txn, std::move(q) });
    };

    for (auto& kv : by_obj) {
        uint32_t key = kv.first;
        std::vector<OpRec>& chain = kv.second;
        std::sort(chain.begin(), chain.end(),
            [](const OpRec& a, const OpRec& b){
                if (a.ts != b.ts) return a.ts < b.ts;
                return a.in_txn < b.in_txn;
            });

        // ── per-segment state (reset by DELETE) ──
        // A "segment" is one incarnation of the object.  We DEFER materializing
        // its write: subsequent UPDATEs just update `latest_val`, and at the
        // segment boundary we emit ONE physical write with the FINAL value —
        // an INSERT if the segment was (re)created this epoch, else an UPDATE.
        // This folds e.g. INSERT(v1)->UPDATE(v2) into a single INSERT(v2), and
        // unifies the two recreate paths (DELETE->INSERT->UPDATE and
        // DELETE->UPDATE both become DELETE + INSERT(final)).
        // Logical state through the chain (three states):
        //   EXISTS             : object currently exists (from epoch start or a
        //                        write this epoch)
        //   ABSENT             : did NOT exist at epoch start and hasn't been
        //                        (re)created yet this epoch
        //   DELETED_BY_CURRENT : this epoch's ops deleted it (was EXISTS, then
        //                        DELETE, no re-create yet)
        // READ resolves to NOT_FOUND in ABSENT and DELETED_BY_CURRENT (both are
        // logically absent); the distinction is kept only for clarity / final
        // state.  Initial state comes from initial_exists (the probe's `found`).
        enum LState { EXISTS, ABSENT, DELETED_BY_CURRENT };
        bool initial = false;
        { auto iit = initial_exists.find(key);
          initial = (iit != initial_exists.end()) ? iit->second : false; }
        LState state = initial ? EXISTS : ABSENT;
        bool     have_write     = false;   // an in-epoch write in THIS segment
        static const std::string kNoVal;
        const std::string* latest_val = &kNoVal;   // FINAL in-epoch write value (segment)
        bool     first_read_kept = false;  // first pre-epoch READ kept this segment
        bool     seg_is_insert   = false;  // segment (re)created this epoch ->
                                           // its physical write is an INSERT
        int      last_write_op   = -1;     // OpRec index of the latest write (for
                                           // origin/ts of the materialized op)
        // whole-chain logical tracking (for the physical-effect decision):
        int      last_delete_op  = -1;     // OpRec index of the LAST delete (for
                                           // origin/ts of a materialized DELETE)

        // NOTE: DELETE is DEFERRED like writes.  We do not emit any physical op
        // during the walk; at chain end we look at (initial, final logical
        // state) and decide the physical effect via the table below.

        for (size_t i = 0; i < chain.size(); ++i) {
            const OpRec& r = chain[i];

            if (r.op == QueryOp::DELETE) {
                // Logical delete: close the current segment.  A pending write
                // BEFORE the delete never materializes (object removed).  We do
                // NOT emit a physical DELETE here — deferred to chain end.
                state = DELETED_BY_CURRENT;
                have_write = false;
                latest_val = &kNoVal;
                first_read_kept = false;
                seg_is_insert   = false;
                last_write_op   = -1;
                last_delete_op  = static_cast<int>(i);

            } else if (r.op == QueryOp::INSERT) {
                // (Re)create the object: opens a new segment.  DEFER the write.
                state = EXISTS;
                have_write = true;
                latest_val = r.val;
                seg_is_insert = true;
                last_write_op = static_cast<int>(i);

            } else if (r.op == QueryOp::UPDATE) {
                if (state == DELETED_BY_CURRENT || state == ABSENT) {
                    // update on a logically-absent object = (re)create.  If it
                    // existed at epoch start this is a recreate; if it never
                    // existed this is a fresh create.  Either way, deferred and
                    // the physical write is decided at chain end.
                    state = EXISTS;
                    have_write = true;
                    latest_val = r.val;
                    seg_is_insert = true;
                    last_write_op = static_cast<int>(i);
                    continue;
                }
                have_write = true;
                latest_val = r.val;
                last_write_op = static_cast<int>(i);

            } else { // READ
                if (state == ABSENT || state == DELETED_BY_CURRENT) {
                    // Logically absent -> NOT_FOUND.  Two reasons, same result:
                    //   ABSENT             : didn't exist at epoch start (the
                    //                        probe said not-found) and no write yet
                    //   DELETED_BY_CURRENT : this epoch deleted it (read-your-own-
                    //                        delete; cross-txn read-after-delete
                    //                        was already aborted in validation)
                    // No physical READ is emitted for an absent object (fixes the
                    // "initially-absent READ becomes a bogus placement" bug).
                    ReadResultRef rr;
                    rr.client_id=r.client_id; rr.txn_id=r.txn_id;
                    rr.query_idx=r.in_txn; rr.obj_key=key;
                    rr.not_found = true;
                    out.served_reads.push_back(rr);
                    continue;
                }
                if (!have_write) {
                    // pre-epoch value.
                    if (!first_read_kept) {
                        add_survivor(r, QueryOp::READ, "", key);
                        first_read_kept = true;
                    } else {
                        ReadResultRef rr;
                        rr.client_id=r.client_id; rr.txn_id=r.txn_id;
                        rr.query_idx=r.in_txn; rr.obj_key=key;
                        rr.use_first_oram_read = true;    // use first read's result
                        out.served_reads.push_back(rr);
                    }
                } else {
                    // snapshot read of an in-epoch write value.
                    ReadResultRef rr;
                    rr.client_id=r.client_id; rr.txn_id=r.txn_id;
                    rr.query_idx=r.in_txn; rr.obj_key=key;
                    rr.val = *latest_val; rr.use_first_oram_read = false;
                    out.served_reads.push_back(rr);
                }
            }
        }

        // ── End of chain: decide PHYSICAL effect from (initial, final) ──────
        // ── End of chain: decide PHYSICAL effect from (initial, final) ──────
        // `initial` was computed at chain start from initial_exists.
        // final logical state exists iff state == EXISTS.
        bool final_exists = (state == EXISTS);

        // Physical-effect table:
        //   initial | final   | physical
        //   EXISTS  | EXISTS   | UPDATE(final)  (or DELETE(old)+INSERT if a
        //                                        delete happened first)
        //   EXISTS  | absent   | DELETE         (remove the old copy)
        //   ABSENT  | EXISTS   | INSERT(final)
        //   ABSENT  | absent   | nothing        (no-op)
        if (final_exists) {
            if (initial) {
                if (last_delete_op >= 0) {
                    // existed, was deleted, then recreated -> DELETE old copy +
                    // INSERT the new incarnation.
                    add_survivor(chain[last_delete_op], QueryOp::DELETE, "", key);
                    if (have_write && last_write_op >= 0)
                        add_survivor(chain[last_write_op], QueryOp::INSERT,
                                     *latest_val, key);
                    out.final_state[key] = ObjFinalState::RECREATED;
                } else {
                    // existed, updated in place (or read-only).
                    if (have_write && last_write_op >= 0)
                        add_survivor(chain[last_write_op], QueryOp::UPDATE,
                                     *latest_val, key);
                    out.final_state[key] = ObjFinalState::EXISTS;
                }
            } else {
                // did not exist -> now exists: pure INSERT of the final value.
                if (have_write && last_write_op >= 0)
                    add_survivor(chain[last_write_op], QueryOp::INSERT,
                                 *latest_val, key);
                out.final_state[key] = ObjFinalState::RECREATED;  // new object
            }
        } else {
            // final logically absent.
            if (initial) {
                // existed, now deleted -> one physical DELETE.
                if (last_delete_op >= 0)
                    add_survivor(chain[last_delete_op], QueryOp::DELETE, "", key);
                out.final_state[key] = ObjFinalState::TERMINAL_DELETE;
            } else {
                // never existed and ends absent -> NO physical op (no-op).
                // (e.g. INSERT-then-DELETE, or DELETE of an absent object.)
                out.final_state[key] = ObjFinalState::ABSENT;
            }
        }
    }

    // Rebuild real txns from surviving ops, restoring PROGRAM ORDER (by
    // query_idx) within each txn.
    out.oram_ops.txns.reserve(survivor_ops.size());
    for (auto& kv : survivor_ops) {
        auto& vec = kv.second.ops;                 // [(query_idx, Query)]
        std::sort(vec.begin(), vec.end(),
            [](const std::pair<uint32_t,Query>& a,
               const std::pair<uint32_t,Query>& b){ return a.first < b.first; });
        Txn t;
        t.client_id = static_cast<uint32_t>(kv.first >> 32);
        t.txn_id    = static_cast<uint32_t>(kv.first);
        t.timestamp = kv.second.ts;
        t.queries.reserve(vec.size());
        for (auto& pr : vec) t.queries.push_back(std::move(pr.second));
        if (!t.queries.empty())
            out.oram_ops.txns.push_back(std::move(t));
    }

    // Restore INTER-txn order: TIMESTAMP order (epoch serialization order),
    // ties by (client_id, txn_id) as the former ordered map gave.
    std::sort(out.oram_ops.txns.begin(), out.oram_ops.txns.end(),
        [](const Txn& a, const Txn& b){
            if (a.timestamp != b.timestamp) return a.timestamp < b.timestamp;
            if (a.client_id != b.client_id) return a.client_id < b.client_id;
            return a.txn_id < b.txn_id; });

    // out.aborted was already filled from the validation pass above.
    return out;
}

// (10/28/26) eps sensitivity instrumentation
QueryProxy::Occupancy QueryProxy::occupancy() const {
    Occupancy o;
    const uint32_t C = physicalCapacity();
    double sum = 0;
    for (uint32_t s : vros_.allShards()) {
        auto it = remaining_.find(s);
        const uint32_t rem = it != remaining_.end() ? it->second : C;
        const uint32_t used = C >= rem ? C - rem : 0;
        o.max_used = std::max(o.max_used, used);
        o.min_remaining = std::min(o.min_remaining, rem);
        sum += used; o.shards += 1;
    }
    o.mean_used = o.shards ? sum / double(o.shards) : 0;
    return o;
}

double QueryProxy::meanVroShards() const {
    double sum = 0; size_t n = 0;
    for (uint32_t id : vros_.aliveIds()) { sum += vros_.vro(id).shards.size(); ++n; }
    return n ? sum / double(n) : 0;
}
