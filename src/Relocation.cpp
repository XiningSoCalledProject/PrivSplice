//
// Relocation.cpp
//
// DeFlex placement / relocation / VRO lifecycle.  See Relocation.h.
//

#include "Relocation.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <cstring>
#include <map>
#include <stdexcept>
#include <string>
#include <openssl/evp.h>

namespace {

template <class T>
const T& uniformPick(const std::vector<T>& v, std::mt19937_64& rng) {
    std::uniform_int_distribution<size_t> d(0, v.size() - 1);
    return v[d(rng)];
}

} // namespace

// ============================================================================
// Root-transition helpers
// ============================================================================
double rootR(double eps_root) { return std::exp(eps_root / 2.0); }

double rootStayProb(double eps_root, uint32_t m) {
    if (m == 0) return 0.0;
    double r = rootR(eps_root);
    return (r - 1.0) / (r + static_cast<double>(m) - 1.0);
}

double rootRowMax(double eps_root, uint32_t m) {
    if (m == 0) return 1.0;
    double r = rootR(eps_root);
    return r / (r + static_cast<double>(m) - 1.0);
}

double rootOffDiag(double eps_root, uint32_t m) {
    if (m == 0) return 1.0;
    return 1.0 / (rootR(eps_root) + static_cast<double>(m) - 1.0);
}

uint32_t evictionSlotsPerShard(double eta, uint32_t kappa, double p_v, uint64_t n) {
    // B >= (1+eta) p_V n + kappa is what Lemma 6.2 needs; ceil keeps it exact.
    double x = (1.0 + eta) * p_v * static_cast<double>(n);
    return static_cast<uint32_t>(std::ceil(x)) + kappa;
}

// ============================================================================
// KeyedPermutation (AES-128 Feistel + cycle walking)
// ============================================================================
KeyedPermutation::KeyedPermutation(const std::array<uint8_t, 16>& key, uint64_t tweak, uint64_t n)
    : key_(key), tweak_(tweak), n_(n) {
    unsigned bits = 2;
    while (bits < 62 && (1ULL << bits) < n) ++bits;
    if (bits % 2) ++bits;
    half_bits_ = bits / 2;
    half_mask_ = (1ULL << half_bits_) - 1ULL;
}

uint64_t KeyedPermutation::roundF(unsigned round, uint64_t x) const {
    // F_k(round, x) = first 8 bytes of AES_k(tweak[0..6] || round || x)
    unsigned char in[16], out[32];
    uint64_t t = (tweak_ << 8) | (round & 0xFFu);
    std::memcpy(in, &t, 8);
    std::memcpy(in + 8, &x, 8);
    EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
    int len = 0;
    bool ok = ctx && EVP_EncryptInit_ex(ctx, EVP_aes_128_ecb(), nullptr, key_.data(), nullptr) == 1 &&
              EVP_CIPHER_CTX_set_padding(ctx, 0) == 1 &&
              EVP_EncryptUpdate(ctx, out, &len, in, 16) == 1;
    if (ctx) EVP_CIPHER_CTX_free(ctx);
    if (!ok) throw std::runtime_error("KeyedPermutation: AES failure");
    uint64_t f;
    std::memcpy(&f, out, 8);
    return f & half_mask_;
}

uint64_t KeyedPermutation::encryptOnce(uint64_t x) const {
    uint64_t L = (x >> half_bits_) & half_mask_;
    uint64_t R = x & half_mask_;
    for (unsigned round = 0; round < 6; ++round) {
        uint64_t nl = R;
        R = L ^ roundF(round, R);
        L = nl;
    }
    return (L << half_bits_) | R;
}

uint64_t KeyedPermutation::at(uint64_t i) const {
    if (i >= n_) throw std::out_of_range("KeyedPermutation::at");
    uint64_t x = i;
    do { x = encryptOnce(x); } while (x >= n_);   // cycle walking
    return x;
}

// ============================================================================
// VroManager: construction / lookup
// ============================================================================
uint32_t VroManager::addVro(Vro v) {
    v.id = static_cast<uint32_t>(vros_.size());
    for (uint32_t s : v.shards) shard_vro_[s] = v.id;
    vros_.push_back(std::move(v));
    return vros_.back().id;
}

void VroManager::bootstrap(const std::vector<uint32_t>& shard_ids, uint64_t epoch) {
    if (!vros_.empty())
        throw std::runtime_error("VroManager::bootstrap: already initialised");
    if (shard_ids.empty() || shard_ids.size() % 2 != 0)
        throw std::runtime_error("VroManager::bootstrap: need a positive EVEN number "
                                 "of shards (IOOs come in pairs)");
    std::vector<uint32_t> ids = shard_ids;
    std::sort(ids.begin(), ids.end());
    const uint32_t pairs = static_cast<uint32_t>(ids.size() / 2);
    size_t off = 0;
    for (int k = 31; k >= 0; --k) {
        if (!(pairs & (1u << k))) continue;
        Vro v;
        v.level = static_cast<uint32_t>(k);
        const size_t count = static_cast<size_t>(2u) << k;
        v.shards.assign(ids.begin() + off, ids.begin() + off + count);
        off += count;
        v.is_ioo = false;
        v.sweep_done = true;      // initial data assumed uniform within each VRO
        v.formed_epoch = epoch;
        addVro(std::move(v));
    }
}

uint64_t VroManager::registerBootstrapRecord(uint32_t shard) {
    Vro& v = vros_.at(vroIdOfShard(shard));
    v.lineage += 1;
    return makeHandleTag(v.id, v.ins_count++);
}

uint32_t VroManager::activateIoo(uint32_t a, uint32_t b, uint64_t epoch) {
    if (a == b || hasShard(a) || hasShard(b))
        throw std::runtime_error("VroManager::activateIoo: shard ids must be new and distinct");
    Vro v;
    v.level = 0;
    v.shards = {std::min(a, b), std::max(a, b)};
    v.is_ioo = true;
    v.sweep_done = true;          // inserts into it are uniform -> Type V
    v.formed_epoch = epoch;
    return addVro(std::move(v));
}

bool VroManager::hasShard(uint32_t s) const { return shard_vro_.count(s) != 0; }

uint32_t VroManager::vroIdOfShard(uint32_t s) const {
    auto it = shard_vro_.find(s);
    if (it == shard_vro_.end())
        throw std::runtime_error("VroManager: shard " + std::to_string(s) + " is in no VRO");
    return it->second;
}

std::vector<uint32_t> VroManager::aliveIds() const {
    std::vector<uint32_t> out;
    for (const auto& v : vros_) if (v.alive) out.push_back(v.id);
    return out;
}

std::vector<uint32_t> VroManager::allShards() const {
    std::vector<uint32_t> out;
    for (const auto& v : vros_) if (v.alive) out.insert(out.end(), v.shards.begin(), v.shards.end());
    std::sort(out.begin(), out.end());
    return out;
}

uint64_t VroManager::loadCap(const Vro& v) const {
    return static_cast<uint64_t>(std::floor(p_.alpha_load * static_cast<double>(v.shards.size())
                                            * static_cast<double>(p_.shard_capacity)));
}

uint64_t VroManager::headroom() const {
    uint64_t h = 0;
    for (const auto& v : vros_) {
        if (!v.alive) continue;
        uint64_t cap = loadCap(v);
        if (cap > v.lineage) h += cap - v.lineage;
    }
    return h;
}

bool VroManager::allAtGrowthThreshold(double alpha_g) const {
    bool any = false;
    for (const auto& v : vros_) {
        if (!v.alive) continue;
        any = true;
        const double thr = alpha_g * static_cast<double>(v.shards.size()) * static_cast<double>(p_.shard_capacity);
        if (static_cast<double>(v.lineage) < thr) return false;
    }
    return any;
}

// ============================================================================
// Two-stage placement (Def 3.4)
// ============================================================================
std::vector<uint32_t> VroManager::placementCandidates() const {
    std::vector<uint32_t> c;
    for (const auto& v : vros_)
        if (v.alive && v.lineage < loadCap(v)) c.push_back(v.id);
    return c;
}

uint32_t VroManager::emPick(const std::vector<uint32_t>& cands, std::mt19937_64& rng) const {
    // u_V = lambda_s * s_V + lambda_r * r_V,
    // s_V = clip((|V|C - N_V) / (|V|C), 0, 1), r_V = 0 for an IOO pair.
    std::vector<double> ex(cands.size());
    double mx = -std::numeric_limits<double>::infinity();
    const double coeff = p_.eps_ins / (2.0 * (p_.du > 0 ? p_.du : 1.0));
    for (size_t i = 0; i < cands.size(); ++i) {
        const Vro& v = vros_[cands[i]];
        double total = static_cast<double>(v.shards.size()) * p_.shard_capacity;
        double s = total > 0 ? (total - static_cast<double>(v.lineage)) / total : 0.0;
        s = std::min(1.0, std::max(0.0, s));
        double u = p_.lambda_s * s + p_.lambda_r * (v.is_ioo ? 0.0 : 1.0);
        ex[i] = coeff * u;
        mx = std::max(mx, ex[i]);
    }
    double sum = 0.0;
    for (double& e : ex) { e = std::exp(e - mx); sum += e; }
    std::uniform_real_distribution<double> unif(0.0, sum);
    double x = unif(rng), acc = 0.0;
    for (size_t i = 0; i < cands.size(); ++i) {
        acc += ex[i];
        if (x <= acc) return cands[i];
    }
    return cands.back();
}

PlacementResult VroManager::placeInsert(std::mt19937_64& pi_rng, std::mt19937_64& pos_rng) {
    std::vector<uint32_t> cands = placementCandidates();
    if (cands.empty())
        throw std::runtime_error("placeInsert: no VRO below its load cap. Run "
                                 "planProvision()/activateIoo() at the end of every "
                                 "epoch and keep inserts per epoch <= q_max.");
    Vro& v = vros_[emPick(cands, pi_rng)];              // (P1): placement randomness pi
    PlacementResult r;
    r.vro_id = v.id;
    r.shard  = uniformPick(v.shards, pos_rng);          // (P2): position randomness
    r.tag    = makeHandleTag(v.id, v.ins_count++);
    v.lineage += 1;
    return r;
}

uint32_t VroManager::sampleVroForDummy(std::mt19937_64& rng) const {
    std::vector<uint32_t> cands = placementCandidates();
    if (cands.empty()) cands = aliveIds();
    if (cands.empty()) throw std::runtime_error("sampleVroForDummy: no VRO");
    return emPick(cands, rng);
}

// ============================================================================
// Access-time randomness
// ============================================================================
uint32_t VroManager::rootTransition(uint32_t vro_id, uint32_t cur, std::mt19937_64& rng) const {
    const Vro& v = vros_.at(vro_id);
    std::uniform_real_distribution<double> u01(0.0, 1.0);
    if (u01(rng) < rootStayProb(p_.eps_root, static_cast<uint32_t>(v.shards.size())))
        return cur;                                   // local branch
    return uniformPick(v.shards, rng);                // global branch (incl. cur)
}

uint32_t VroManager::coverShard(uint32_t vro_id, uint32_t real_shard, std::mt19937_64& rng) const {
    const Vro& v = vros_.at(vro_id);
    const uint32_t h = v.half();
    auto pos = std::find(v.shards.begin(), v.shards.end(), real_shard);
    if (pos == v.shards.end())
        throw std::runtime_error("coverShard: shard not in VRO");
    const bool in_a = static_cast<uint32_t>(pos - v.shards.begin()) < h;
    std::uniform_int_distribution<uint32_t> d(0, h - 1);
    return in_a ? v.shards[h + d(rng)] : v.shards[d(rng)];
}

std::pair<uint32_t, uint32_t> VroManager::dummyPair(uint32_t vro_id, std::mt19937_64& rng) const {
    const Vro& v = vros_.at(vro_id);
    const uint32_t h = v.half();
    std::uniform_int_distribution<uint32_t> d(0, h - 1);
    return {v.shards[d(rng)], v.shards[h + d(rng)]};
}

void VroManager::noteSlot(uint32_t vro_id, bool insert_slot) {
    Vro& v = vros_.at(vro_id);
    v.window_slots += 1;
    if (insert_slot) v.window_ins_slots += 1;
}

// ============================================================================
// Sweep over the formation snapshot (Def 3.7, Lemma 5.5)
// ============================================================================
bool VroManager::snapshotTag(const Vro& v, uint64_t idx, uint64_t& tag) const {
    if (idx >= v.snapshot_total) return false;           // padding item
    for (const auto& seg : v.snapshot) {
        if (idx < seg.second) { tag = makeHandleTag(seg.first, static_cast<uint32_t>(idx)); return true; }
        idx -= seg.second;
    }
    return false;
}

std::vector<SweepItem> VroManager::nextSweepItems() {
    std::vector<SweepItem> out;
    for (auto& v : vros_) {
        if (!v.alive || v.sweep_done) continue;
        for (uint32_t k = 0; k < p_.sweep_per_epoch && v.sweep_cursor < v.perm.size(); ++k) {
            SweepItem it;
            it.vro_id = v.id;
            uint64_t idx = v.perm.at(v.sweep_cursor++);
            it.padding = !snapshotTag(v, idx, it.tag);
            out.push_back(it);
        }
        if (v.sweep_cursor >= v.perm.size()) v.sweep_done = true;
    }
    return out;
}

// ============================================================================
// Eviction sizing / window end / merges (Def 3.9, D3)
// ============================================================================
uint32_t VroManager::evictionSlotsPerShard(uint32_t vro_id) const {
    const Vro& v = vros_.at(vro_id);
    const uint32_t m = static_cast<uint32_t>(v.shards.size());
    if (!p_.in_place) {                                   // v8.8: r/(r+|V|-1) on every slot
        double pv = rootRowMax(p_.eps_root, m);
        return ::evictionSlotsPerShard(p_.eta, p_.kappa, pv, v.window_slots);
    }
    // v8.9 Def 3.13: access + observable-sweep slots with q_V, INSERT slots with 1/|V|
    const double acc = static_cast<double>(v.window_slots - v.window_ins_slots);
    const double x = (1.0 + p_.eta) * (rootOffDiag(p_.eps_root, m) * acc +
                                       static_cast<double>(v.window_ins_slots) / static_cast<double>(m));
    return static_cast<uint32_t>(std::ceil(x)) + p_.kappa;
}

uint32_t VroManager::mergeVros(uint32_t a_id, uint32_t b_id, uint64_t epoch) {
    Vro w;
    {
        const Vro& a = vros_[a_id];
        const Vro& b = vros_[b_id];
        w.level  = a.level + 1;
        w.shards = a.shards;                                      // half A
        w.shards.insert(w.shards.end(), b.shards.begin(), b.shards.end());   // half B
        w.is_ioo = false;
        w.lineage = a.lineage + b.lineage;
        // Formation snapshot: every handle in A's and B's lineage.
        for (const Vro* c : {&a, &b}) {
            w.snapshot.insert(w.snapshot.end(), c->snapshot.begin(), c->snapshot.end());
            if (c->ins_count > 0) w.snapshot.push_back({c->id, c->ins_count});
        }
    }
    for (const auto& seg : w.snapshot) w.snapshot_total += seg.second;
    const uint64_t padded = static_cast<uint64_t>(w.shards.size()) * p_.shard_capacity;
    if (w.snapshot_total > padded)
        throw std::runtime_error("mergeVros: snapshot larger than |V|*C (load cap violated)");
    w.formed_epoch = epoch;
    w.sweep_cursor = 0;
    w.sweep_done   = (padded == 0);
    vros_[a_id].alive = false;
    vros_[b_id].alive = false;
    const uint32_t id = static_cast<uint32_t>(vros_.size());
    w.perm = KeyedPermutation(p_.prp_key, id, padded);
    return addVro(std::move(w));
}

std::vector<uint32_t> VroManager::finishEvictionWindow(uint64_t epoch) {
    for (auto& v : vros_) { v.window_slots = 0; v.window_ins_slots = 0; }
    std::vector<uint32_t> formed;
    bool changed = true;
    while (changed) {
        changed = false;
        std::map<uint32_t, std::vector<uint32_t>> by_level;   // oldest first
        for (const auto& v : vros_)
            if (v.alive && v.sweep_done) by_level[v.level].push_back(v.id);
        for (const auto& kv : by_level) {
            if (kv.second.size() >= 2) {
                formed.push_back(mergeVros(kv.second[0], kv.second[1], epoch));
                changed = true;
                break;
            }
        }
    }
    return formed;
}

IooProvisionDecision VroManager::planProvision(uint32_t min_new_id) const {
    IooProvisionDecision d;
    d.headroom_before = headroom();
    if (d.headroom_before >= p_.q_max) return d;
    const uint64_t one_ioo = static_cast<uint64_t>(std::floor(p_.alpha_load * 2.0 * p_.shard_capacity));
    if (p_.q_max > one_ioo)
        throw std::runtime_error("planProvision: q_max exceeds floor(alpha*2C), the "
                                 "headroom of one new IOO");
    uint32_t next = min_new_id;
    for (const auto& kv : shard_vro_) next = std::max(next, kv.first + 1);
    d.create_new_ioo = true;
    d.new_shard_ids[0] = next;
    d.new_shard_ids[1] = next + 1;
    return d;
}

// ============================================================================
// Checkpoint serialization
// ============================================================================
namespace {
void putU8(std::string& o, uint8_t v) { o.push_back(static_cast<char>(v)); }
void putU32(std::string& o, uint32_t v) { for (int i = 0; i < 4; ++i) o.push_back(static_cast<char>(v >> (8 * i))); }
void putU64(std::string& o, uint64_t v) { for (int i = 0; i < 8; ++i) o.push_back(static_cast<char>(v >> (8 * i))); }
struct Rd {
    const std::string& s; size_t p = 0;
    explicit Rd(const std::string& x) : s(x) {}
    void need(size_t n) { if (p + n > s.size()) throw std::runtime_error("VroManager::deserialize: truncated"); }
    uint8_t u8() { need(1); return static_cast<uint8_t>(s[p++]); }
    uint32_t u32() { need(4); uint32_t v = 0; for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<uint8_t>(s[p++])) << (8 * i); return v; }
    uint64_t u64() { need(8); uint64_t v = 0; for (int i = 0; i < 8; ++i) v |= static_cast<uint64_t>(static_cast<uint8_t>(s[p++])) << (8 * i); return v; }
};
} // namespace

void VroManager::serialize(std::string& out) const {
    putU32(out, static_cast<uint32_t>(vros_.size()));
    for (const auto& v : vros_) {
        putU32(out, v.id); putU32(out, v.level);
        putU32(out, static_cast<uint32_t>(v.shards.size()));
        for (uint32_t s : v.shards) putU32(out, s);
        putU8(out, v.is_ioo); putU8(out, v.alive); putU64(out, v.formed_epoch);
        putU32(out, v.ins_count); putU64(out, v.lineage);
        putU32(out, static_cast<uint32_t>(v.snapshot.size()));
        for (const auto& seg : v.snapshot) { putU32(out, seg.first); putU32(out, seg.second); }
        putU64(out, v.snapshot_total);
        putU64(out, v.perm.size()); putU64(out, v.perm.tweak());
        putU64(out, v.sweep_cursor); putU8(out, v.sweep_done);
        putU64(out, v.window_slots); putU64(out, v.window_ins_slots);
    }
}

void VroManager::deserialize(const std::string& in) {
    Rd r(in);
    vros_.clear();
    shard_vro_.clear();
    const uint32_t n = r.u32();
    for (uint32_t i = 0; i < n; ++i) {
        Vro v;
        v.id = r.u32(); v.level = r.u32();
        const uint32_t ns = r.u32();
        for (uint32_t k = 0; k < ns; ++k) v.shards.push_back(r.u32());
        v.is_ioo = r.u8() != 0; v.alive = r.u8() != 0; v.formed_epoch = r.u64();
        v.ins_count = r.u32(); v.lineage = r.u64();
        const uint32_t nseg = r.u32();
        for (uint32_t k = 0; k < nseg; ++k) { uint32_t a = r.u32(); uint32_t b = r.u32(); v.snapshot.push_back({a, b}); }
        v.snapshot_total = r.u64();
        const uint64_t psize = r.u64(); const uint64_t tweak = r.u64();
        v.perm = KeyedPermutation(p_.prp_key, tweak, psize);
        v.sweep_cursor = r.u64(); v.sweep_done = r.u8() != 0;
        v.window_slots = r.u64(); v.window_ins_slots = r.u64();
        vros_.push_back(std::move(v));
    }
    for (const auto& v : vros_)
        if (v.alive) for (uint32_t s : v.shards) shard_vro_[s] = v.id;
}
