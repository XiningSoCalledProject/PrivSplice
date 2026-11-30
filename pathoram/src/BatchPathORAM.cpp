//
// BatchPathORAM.cpp - see BatchPathORAM.h.
//
#include <sys/mman.h>
#include "../../include/DxThreadPool.h"
#include "BatchPathORAM.h"
#include "Util.h"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <thread>

namespace {
void putU32(std::string& s, uint32_t v) { for (int i = 0; i < 4; ++i) s.push_back(static_cast<char>((v >> (8 * i)) & 0xFF)); }
uint32_t getU32(const std::string& s, size_t off) {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<uint8_t>(s[off + i])) << (8 * i);
    return v;
}
uint32_t ceilLog2(uint32_t x) { uint32_t l = 0; while ((1u << l) < x) ++l; return l; }
uint32_t reverseBits(uint32_t v, uint32_t bits) {
    uint32_t r = 0;
    for (uint32_t i = 0; i < bits; ++i) { r = (r << 1) | (v & 1); v >>= 1; }
    return r;
}

// (11/06/26) one contiguous buffer with a fixed stride (every ciphertext slot has
// slotBytes(value_bytes) bytes) instead of one heap string per slot: ~40% less memory
// and no allocator fragmentation when whole trees are freed and rebuilt (repartitioning).
class MemoryPathStorage : public PathStorage {
public:
    // (11/09/26) the slot buffer is an anonymous mapping: grow() (a new tree level) extends it with
    // mremap, which moves page tables instead of copying, so the peak memory of a growth step is the
    // new tree, not old + new (std::vector::resize needed 1.5x the final tree and ran out of memory
    // on the last level of the 1-server resizable baseline).  Fresh pages are zero, like before.
    MemoryPathStorage(uint64_t n, uint32_t stride) : stride_(stride), bytes_(std::max<uint64_t>(1, n * stride)), has_(n, 0) {
        void* p = mmap(nullptr, bytes_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) throw std::bad_alloc();
        buf_ = static_cast<char*>(p);
    }
    ~MemoryPathStorage() override { if (buf_) munmap(buf_, bytes_); }
    MemoryPathStorage(const MemoryPathStorage&) = delete;
    MemoryPathStorage& operator=(const MemoryPathStorage&) = delete;
    void readSlots(const std::vector<std::pair<uint32_t, uint32_t>>& req, std::vector<std::string>& out) override {
        out.resize(req.size());
        for (size_t i = 0; i < req.size(); ++i) {
            const uint64_t s = req[i].second;
            if (s >= has_.size()) throw std::out_of_range("MemoryPathStorage: slot");
            if (has_[s]) out[i].assign(buf_ + s * stride_, stride_); else out[i].clear();
        }
    }
    void writeSlots(const std::vector<std::pair<uint32_t, std::string>>& w) override {
        for (const auto& x : w) put(x.first, x.second);
    }
    void upload(uint32_t total, const std::function<std::string(uint32_t)>& gen) override {
        for (uint32_t i = 0; i < total; ++i) put(i, gen(i));
    }
    void extend(uint64_t n) override {
        if (n <= has_.size()) return;
        const uint64_t nb = n * stride_;
        void* p = mremap(buf_, bytes_, nb, MREMAP_MAYMOVE);
        if (p == MAP_FAILED) throw std::bad_alloc();
        buf_ = static_cast<char*>(p); bytes_ = nb;
        has_.resize(n, 0);
    }
private:
    void put(uint64_t s, const std::string& v) {
        if (s >= has_.size()) throw std::out_of_range("MemoryPathStorage: slot");
        if (v.size() != stride_) throw std::runtime_error("MemoryPathStorage: slot of " + std::to_string(v.size()) + " bytes, expected " + std::to_string(stride_));
        std::memcpy(buf_ + s * stride_, v.data(), stride_); has_[s] = 1;
    }
    uint32_t stride_;
    uint64_t bytes_;
    char* buf_ = nullptr;
    std::vector<uint8_t> has_;
};
}

uint32_t BatchPathORAM::slotBytes(uint32_t value_bytes) {
    return static_cast<uint32_t>(Util::aes_block_size) + 12 + value_bytes;   // IV + [key|leaf|len] + value
}

BatchPathORAM::BatchPathORAM(uint32_t capacity, uint32_t Z, uint32_t value_bytes,
                             uint32_t leaves, uint32_t stash_limit, unsigned threads,
                             PathStorage* storage, uint32_t cached_levels)
    : capacity_(capacity), Z_(Z), value_bytes_(value_bytes), stash_limit_(stash_limit),
      threads_(threads ? threads : 1), storage_(storage) {
    if (capacity_ < 1 || Z_ < 1) throw std::runtime_error("BatchPathORAM: capacity and Z must be >= 1");
    L_ = ceilLog2(leaves ? leaves : std::max<uint32_t>(2, capacity_));
    if (L_ > 30) throw std::runtime_error("BatchPathORAM: tree too large");
    n_leaves_ = 1u << L_;
    n_buckets_ = (uint64_t(1) << (L_ + 1)) - 1;
    aes_key_ = Util::generate_random_block(Util::key_length);
    if (n_buckets_ * Z_ >= (uint64_t(1) << 32)) throw std::runtime_error("BatchPathORAM: slot ids exceed 32 bits");
    if (cached_levels > L_) throw std::runtime_error("BatchPathORAM: cached_levels must be <= tree height (leaves stay in storage)");
    cached_levels_ = cached_levels;
    top_count_ = (1u << cached_levels_) - 1;
    top_.assign(top_count_, Bucket());
    if (!storage_) {
        // Built-in store: a fresh tree of encrypted empty slots (not counted;
        // bulkLoad() may still be called and then counts its upload).
        own_storage_.reset(new MemoryPathStorage(n_buckets_ * Z_, slotBytes(value_bytes_)));
        storage_ = own_storage_.get();
        storage_->upload(static_cast<uint32_t>(n_buckets_ * Z_), [&](uint32_t) { return encryptSlot(nullptr); });
        loaded_ = true;
    }
}

BatchPathORAM::~BatchPathORAM() = default;

uint32_t BatchPathORAM::randomLeaf() const { return static_cast<uint32_t>(Util::rand_int(n_leaves_)); }

// Slot plaintext: [key:4][leaf:4][len:4][value padded to value_bytes]
std::string BatchPathORAM::encryptSlot(const Block* b) const {
    std::string p;
    p.reserve(12 + value_bytes_);
    putU32(p, b ? b->key : kEmpty);
    putU32(p, b ? b->leaf : 0);
    const std::string empty;
    const std::string& v = b ? b->val : empty;
    if (v.size() > value_bytes_) throw std::runtime_error("BatchPathORAM: value larger than value_bytes");
    putU32(p, static_cast<uint32_t>(v.size()));
    p += v;
    p.resize(12 + value_bytes_, '\0');
    std::string c;
    Util::aes_encrypt(p, reinterpret_cast<const byte*>(aes_key_.data()), c);
    return c;
}

bool BatchPathORAM::decryptSlot(const std::string& c, Block& out) const {
    std::string p;
    Util::aes_decrypt(c, reinterpret_cast<const byte*>(aes_key_.data()), p);
    if (p.size() < 12) throw std::runtime_error("BatchPathORAM: corrupt slot");
    out.key = getU32(p, 0);
    if (out.key == kEmpty) return false;
    out.leaf = getU32(p, 4);
    const uint32_t n = getU32(p, 8);
    if (12ull + n > p.size()) throw std::runtime_error("BatchPathORAM: corrupt slot length");
    out.val = p.substr(12, n);
    return true;
}

void BatchPathORAM::parallelFor(size_t n, const std::function<void(size_t)>& f) const {
    const unsigned T = std::min<size_t>(threads_, n);
    if (T <= 1) { for (size_t i = 0; i < n; ++i) f(i); return; }
    DxThreadPool::global().parallelFor(n, f, T);      // persistent workers (10/25/26)
}

void BatchPathORAM::readBuckets(const std::vector<uint32_t>& ids, std::unordered_map<uint32_t, Bucket>& out) {
    std::vector<uint32_t> remote;
    remote.reserve(ids.size());
    for (uint32_t b : ids) {
        if (isCached(b)) { out[b] = top_[b]; ++stats_.cached_bucket_reads; }
        else remote.push_back(b);
    }
    std::vector<std::pair<uint32_t, uint32_t>> req;
    req.reserve(remote.size() * Z_);
    for (uint32_t b : remote) for (uint32_t s = 0; s < Z_; ++s) req.push_back({b, b * Z_ + s});
    std::vector<std::string> cip;
    storage_->readSlots(req, cip);                                   // ONE round trip
    if (cip.size() != req.size()) throw std::runtime_error("BatchPathORAM: short read from storage");
    std::vector<Bucket> tmp(remote.size());
    parallelFor(remote.size(), [&](size_t i) {
        for (uint32_t s = 0; s < Z_; ++s) {
            Block b;
            if (decryptSlot(cip[i * Z_ + s], b)) tmp[i].blocks.push_back(std::move(b));
        }
    });
    // (11/05/26) the position map is authoritative for the leaf (after a growth step the
    // label inside an old ciphertext lacks the extension bit)
    for (auto& bk : tmp) for (auto& blk : bk.blocks) { auto p = pos_.find(blk.key); if (p != pos_.end()) blk.leaf = p->second; }
    for (size_t i = 0; i < remote.size(); ++i) out[remote[i]] = std::move(tmp[i]);
    stats_.bucket_reads += remote.size();
    stats_.slot_reads += remote.size() * Z_;
    stats_.read_round_trips += 1;
}

void BatchPathORAM::writeBuckets(const std::vector<uint32_t>& ids, const std::unordered_map<uint32_t, Bucket>& content, bool init) {
    auto blocksOf = [&](uint32_t b) -> const std::vector<Block>* {
        const auto it = content.find(b);
        const std::vector<Block>* bl = it == content.end() ? nullptr : &it->second.blocks;
        if (bl && bl->size() > Z_) throw std::runtime_error("BatchPathORAM: bucket overflow");
        return bl;
    };
    std::vector<uint32_t> remote;
    remote.reserve(ids.size());
    for (uint32_t b : ids) {
        if (isCached(b)) {                                           // treetop: stays in proxy memory
            const auto* bl = blocksOf(b);
            top_[b].blocks = bl ? *bl : std::vector<Block>();
            if (!init) ++stats_.cached_bucket_writes;
            if (!init) continue;
        }
        remote.push_back(b);
    }
    std::vector<std::pair<uint32_t, std::string>> w(remote.size() * Z_);
    parallelFor(remote.size(), [&](size_t i) {
        const uint32_t b = remote[i];
        const std::vector<Block>* bl = isCached(b) ? nullptr : blocksOf(b);   // init: cached slots uploaded empty
        for (uint32_t s = 0; s < Z_; ++s)
            w[i * Z_ + s] = {b * Z_ + s, encryptSlot(bl && s < bl->size() ? &(*bl)[s] : nullptr)};
    });
    if (init) {
        // whole tree, in slot order (ids = all buckets 0..n-1)
        storage_->upload(static_cast<uint32_t>(w.size()), [&](uint32_t i) { return w[i].second; });
        stats_.init_slot_writes += w.size();
        return;
    }
    storage_->writeSlots(w);                                         // streamed, no reply
    stats_.bucket_writes += remote.size();
    stats_.slot_writes += remote.size() * Z_;
    stats_.write_round_trips += 1;
}

void BatchPathORAM::logPos(uint32_t key) {
    if (undo_pos_.count(key)) return;
    auto p = pos_.find(key);
    undo_pos_[key] = p == pos_.end() ? -1 : int64_t(p->second);
}
void BatchPathORAM::logStash(uint32_t key) {
    if (undo_stash_.count(key)) return;
    auto s = stash_.find(key);
    undo_stash_[key] = s == stash_.end() ? std::make_pair(false, Block()) : std::make_pair(true, s->second);
}

std::vector<BatchPathORAM::Result> BatchPathORAM::prepare(const std::vector<Op>& ops) {
    if (staged_) throw std::runtime_error("BatchPathORAM: prepare() while a batch is staged");
    if (!loaded_) throw std::runtime_error("BatchPathORAM: external storage needs bulkLoad() before the first batch");
    // 1. leaves, fixed before any I/O.  path[i]: the path op i reads; remap[i]:
    // the fresh leaf an INSERT / UPDATE assigns.  A key touched again later in
    // the same batch reads the leaf assigned to it earlier in the batch (fresh,
    // never revealed), exactly as sequential Path ORAM would.
    std::vector<uint32_t> leaf(ops.size()), remap(ops.size(), 0);
    std::unordered_map<uint32_t, int64_t> cur;            // key -> leaf in batch (-1 = removed)
    for (size_t i = 0; i < ops.size(); ++i) {
        const Op& o = ops[i];
        if (o.kind == Kind::DUMMY) { leaf[i] = forced_.empty() ? randomLeaf() : forced_.at(i); continue; }
        int64_t now = -1;
        auto c = cur.find(o.key);
        if (c != cur.end()) now = c->second;
        else { auto p = pos_.find(o.key); if (p != pos_.end()) now = p->second; }
        leaf[i] = now >= 0 ? static_cast<uint32_t>(now) : randomLeaf();   // absent key: random path
        if (o.kind == Kind::EXTRACT) cur[o.key] = -1;
        else { remap[i] = randomLeaf(); cur[o.key] = remap[i]; }
    }
    // 2. READ round: union of the paths
    forced_.clear();
    std::vector<uint32_t> ids;
    ids.reserve(ops.size() * (L_ + 1));
    for (uint32_t l : leaf) for (uint32_t lv = 0; lv <= L_; ++lv) ids.push_back(bucketOnPath(l, lv));
    std::sort(ids.begin(), ids.end());
    ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
    if (trace_hook) {
        std::vector<uint32_t> remote;
        for (uint32_t b : ids) if (!isCached(b)) remote.push_back(b);
        trace_hook(remote);
    }

    undo_pos_.clear();
    undo_stash_.clear();
    st_cache_.clear();
    readBuckets(ids, st_cache_);

    // 3. in-memory replay of k sequential Path ORAM accesses
    std::vector<Result> res(ops.size());
    for (size_t i = 0; i < ops.size(); ++i) {
        const Op& o = ops[i];
        const uint32_t pl = leaf[i];
        for (uint32_t lv = 0; lv <= L_; ++lv) {                 // read path i into the stash
            Bucket& b = st_cache_[bucketOnPath(pl, lv)];
            for (auto& blk : b.blocks) { logStash(blk.key); stash_[blk.key] = std::move(blk); }
            b.blocks.clear();
        }
        switch (o.kind) {
        case Kind::EXTRACT: {
            auto it = stash_.find(o.key);
            if (it != stash_.end()) {
                logStash(o.key); logPos(o.key);
                it = stash_.find(o.key);
                res[i].found = true; res[i].val = std::move(it->second.val);
                stash_.erase(it); pos_.erase(o.key);
            }
            break;
        }
        case Kind::UPDATE:
        case Kind::INSERT: {
            if (o.val.size() > value_bytes_) throw std::runtime_error("BatchPathORAM: value larger than value_bytes");
            auto it = stash_.find(o.key);
            if (it != stash_.end()) { res[i].found = true; res[i].val = it->second.val; }
            else if (pos_.size() >= capacity_) { abort(); throw std::runtime_error("BatchPathORAM: full (E_cap)"); }
            const uint32_t nl = remap[i];
            Block nb; nb.key = o.key; nb.leaf = nl; nb.val = o.val;
            logStash(o.key); logPos(o.key);
            stash_[o.key] = std::move(nb);
            pos_[o.key] = nl;
            break;
        }
        case Kind::READ: {                                 // v8.9 RETAIN_READ: read, keep, remap
            auto it = stash_.find(o.key);
            if (it != stash_.end()) {
                logStash(o.key); logPos(o.key);
                it = stash_.find(o.key);
                res[i].found = true; res[i].val = it->second.val;
                it->second.leaf = remap[i];
                pos_[o.key] = remap[i];
            }
            break;
        }
        case Kind::DUMMY: break;
        }
        // evict greedily along path i, deepest bucket first
        std::vector<std::pair<int, uint32_t>> cand;              // (deepest legal level, key)
        cand.reserve(stash_.size());
        for (const auto& kv : stash_) {
            const uint32_t x = kv.second.leaf ^ pl;
            int common = static_cast<int>(L_);
            while (common > 0 && (x >> (L_ - common)) != 0) --common;   // shared prefix length
            cand.push_back({common, kv.first});
        }
        std::sort(cand.begin(), cand.end(), [](const auto& a, const auto& b) { return a.first > b.first || (a.first == b.first && a.second < b.second); });
        std::vector<uint32_t> fill(L_ + 1, 0);
        for (const auto& c : cand) {
            for (int lv = c.first; lv >= 0; --lv) {
                if (fill[lv] < Z_) {
                    Bucket& b = st_cache_[bucketOnPath(pl, static_cast<uint32_t>(lv))];
                    logStash(c.second);
                    auto it = stash_.find(c.second);
                    b.blocks.push_back(std::move(it->second));
                    stash_.erase(it);
                    ++fill[lv];
                    break;
                }
            }
        }
    }
    if (stash_limit_ && stash_.size() > stash_limit_) {
        abort();
        throw std::runtime_error("BatchPathORAM: stash limit exceeded (E_stash)");
    }
    st_ids_ = std::move(ids);
    staged_ = true;
    stats_.batches += 1;
    stats_.ops += ops.size();
    return res;
}

void BatchPathORAM::commit() {
    if (!staged_) throw std::runtime_error("BatchPathORAM: commit() without a staged batch");
    writeBuckets(st_ids_, st_cache_, false);                   // 4. WRITE round
    stats_.peak_stash = std::max<uint64_t>(stats_.peak_stash, stash_.size());
    clearStaged();
}

void BatchPathORAM::clearStaged() {
    staged_ = false;
    undo_pos_.clear(); undo_stash_.clear(); st_cache_.clear(); st_ids_.clear();
}

void BatchPathORAM::abort() {
    // restore every key changed by the staged batch (tree buckets were only
    // changed in st_cache_, so the live tree / treetop are untouched)
    for (auto& [k, old] : undo_pos_) {
        if (old < 0) pos_.erase(k); else pos_[k] = static_cast<uint32_t>(old);
    }
    for (auto& [k, old] : undo_stash_) {
        if (old.first) stash_[k] = std::move(old.second); else stash_.erase(k);
    }
    clearStaged();
}

void BatchPathORAM::bulkLoad(const std::vector<std::pair<uint32_t, std::string>>& records) {
    if (stats_.batches || !pos_.empty()) throw std::runtime_error("BatchPathORAM: bulkLoad after use");
    if (records.size() > capacity_) throw std::runtime_error("BatchPathORAM: bulkLoad above capacity");
    std::unordered_map<uint32_t, Bucket> tree;
    for (const auto& r : records) {
        if (r.second.size() > value_bytes_) throw std::runtime_error("BatchPathORAM: value larger than value_bytes");
        Block b; b.key = r.first; b.leaf = randomLeaf(); b.val = r.second;
        pos_[b.key] = b.leaf;
        bool placed = false;
        for (int lv = static_cast<int>(L_); lv >= 0 && !placed; --lv) {
            Bucket& bk = tree[bucketOnPath(b.leaf, static_cast<uint32_t>(lv))];
            if (bk.blocks.size() < Z_) { bk.blocks.push_back(b); placed = true; }
        }
        if (!placed) stash_[b.key] = b;
    }
    std::vector<uint32_t> all(n_buckets_);
    for (uint64_t i = 0; i < n_buckets_; ++i) all[i] = static_cast<uint32_t>(i);
    writeBuckets(all, tree, true);                             // whole tree, size independent of |records|
    loaded_ = true;
    stats_.peak_stash = std::max<uint64_t>(stats_.peak_stash, stash_.size());
}

bool BatchPathORAM::peek(uint32_t key, std::string& val) const {
    auto p = pos_.find(key);
    if (p == pos_.end()) return false;
    auto s = stash_.find(key);
    if (s != stash_.end()) { val = s->second.val; return true; }
    // TEST ONLY: reads through the storage without counting (not oblivious).
    std::vector<std::pair<uint32_t, uint32_t>> req;
    for (uint32_t lv = 0; lv <= L_; ++lv) {
        const uint32_t b = bucketOnPath(p->second, lv);
        if (isCached(b)) {
            for (const auto& blk : top_[b].blocks) if (blk.key == key) { val = blk.val; return true; }
            continue;
        }
        for (uint32_t s = 0; s < Z_; ++s) req.push_back({b, b * Z_ + s});
    }
    std::vector<std::string> cip;
    storage_->readSlots(req, cip);
    for (const auto& c : cip) { Block b; if (decryptSlot(c, b) && b.key == key) { val = b.val; return true; } }
    throw std::runtime_error("BatchPathORAM: key in position map but not on its path (invariant broken)");
}

void BatchPathORAM::grow() {
    if (staged_) throw std::runtime_error("BatchPathORAM::grow: a batch is staged");
    if (L_ + 1 > 30) throw std::runtime_error("BatchPathORAM::grow: tree too large");
    const uint64_t old_b = n_buckets_;
    ++L_; n_leaves_ <<= 1; n_buckets_ = (uint64_t(1) << (L_ + 1)) - 1;
    if (n_buckets_ * Z_ >= (uint64_t(1) << 32)) throw std::runtime_error("BatchPathORAM::grow: slot ids exceed 32 bits");
    storage_->extend(n_buckets_ * Z_);
    for (auto& kv : pos_) kv.second = 2 * kv.second + static_cast<uint32_t>(Util::rand_int(2));   // fresh uniform bit
    for (auto& kv : stash_) kv.second.leaf = pos_.at(kv.first);
    for (auto& b : top_) for (auto& blk : b.blocks) blk.leaf = pos_.at(blk.key);
    // new leaf level, dummies, every bucket written once.  (11/10/26) In chunks: writing the whole level
    // in one call materialised every new ciphertext at once (~2 GB per shard for 2^21 new buckets, 8 shards
    // growing in parallel on one server -> out of memory); now at most 2^15 buckets are in flight.
    const uint64_t chunk = 1u << 15;
    std::vector<uint32_t> ids;
    for (uint64_t b0 = old_b; b0 < n_buckets_; b0 += chunk) {
        ids.clear();
        for (uint64_t b = b0; b < std::min<uint64_t>(n_buckets_, b0 + chunk); ++b) ids.push_back(static_cast<uint32_t>(b));
        writeBuckets(ids, std::unordered_map<uint32_t, Bucket>(), false);
    }
    capacity_ *= 2;
    settle_g_ = 0;
}

void BatchPathORAM::settle(uint32_t n) {
    if (n == 0) return;
    std::vector<Op> ops(n);                                         // DUMMY ops on the settling order
    std::vector<uint32_t> f(n);
    for (uint32_t i = 0; i < n; ++i) f[i] = reverseBits(static_cast<uint32_t>(settle_g_++ % n_leaves_), L_);
    forced_ = std::move(f);
    prepare(ops);
    commit();
}

std::vector<std::pair<uint32_t, std::string>> BatchPathORAM::exportAll() {
    if (staged_) throw std::runtime_error("BatchPathORAM::exportAll: a batch is staged");
    std::vector<std::pair<uint32_t, std::string>> out;
    out.reserve(pos_.size());
    const uint64_t chunk = 1u << 15;                           // the whole tree, scanned in chunks (bounded transient memory)
    for (uint64_t b0 = 0; b0 < n_buckets_; b0 += chunk) {
        std::vector<uint32_t> ids;
        for (uint64_t i = b0; i < std::min<uint64_t>(n_buckets_, b0 + chunk); ++i) ids.push_back(static_cast<uint32_t>(i));
        std::unordered_map<uint32_t, Bucket> part;
        readBuckets(ids, part);
        for (auto& kv : part) for (auto& b : kv.second.blocks) out.push_back({b.key, std::move(b.val)});
    }
    for (auto& kv : stash_) out.push_back({kv.first, kv.second.val});
    if (out.size() != pos_.size()) throw std::runtime_error("BatchPathORAM::exportAll: record count mismatch");
    return out;
}
