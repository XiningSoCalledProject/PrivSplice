//
// RingCore.cpp - see RingCore.h.
//
#include <unordered_set>
#include "../../include/DxThreadPool.h"
#include "RingCore.h"
#include "Util.h"

#include <algorithm>
#include <stdexcept>

namespace {
constexpr uint32_t kEmpty = 0xFFFFFFFFu;
void putU32(std::string& s, uint32_t v) { for (int i = 0; i < 4; ++i) s.push_back(static_cast<char>((v >> (8 * i)) & 0xFF)); }
uint32_t getU32(const std::string& s, size_t off) {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<uint8_t>(s[off + i])) << (8 * i);
    return v;
}
uint32_t nextPow2(uint64_t x) { uint32_t p = 1; while (p < x) p <<= 1; return p; }
uint32_t log2u(uint32_t x) { uint32_t l = 0; while ((1u << l) < x) ++l; return l; }
uint32_t reverseBits(uint32_t v, uint32_t bits) {
    uint32_t r = 0;
    for (uint32_t i = 0; i < bits; ++i) { r = (r << 1) | (v & 1); v >>= 1; }
    return r;
}
}  // namespace

RingCore::RingCore(const Config& c) : cfg_(c), Z_(c.Z), S_(c.S), A_(c.A), slots_(c.Z + c.S) {
    if (Z_ < 1 || S_ < 1 || A_ < 1) throw std::runtime_error("RingCore: Z, S, A must be >= 1");
    if (cfg_.value_bytes == 0) throw std::runtime_error("RingCore: value_bytes required");
    if (cfg_.capacity == 0) throw std::runtime_error("RingCore: capacity required");
    leaves_ = std::max<uint32_t>(2, nextPow2((cfg_.capacity + Z_ - 1) / Z_));
    D_ = log2u(leaves_);
    if (D_ > 28) throw std::runtime_error("RingCore: tree too large");
    bk_.resize(size_t(2) * leaves_ - 1);
    for (auto& B : bk_) { B.id.assign(slots_, kEmpty); B.valid.assign(slots_, 1); B.pend.assign(slots_, 0); B.ct.resize(slots_); }
    is_dirty_.assign(bk_.size(), 0);
    rng_.seed(cfg_.seed * 0x9E3779B97F4A7C15ull + 0x5851F42D4C957F2Dull);
    aes_key_ = Util::generate_random_block(Util::key_length);
    if (cfg_.remote) cfg_.remote->init(bk_.size(), slots_, uint32_t(enc(kEmpty, 0, std::string()).size()));
}

uint64_t RingCore::slotBytes() const { return uint64_t(Util::aes_block_size) + 12 + cfg_.value_bytes; }

void RingCore::par(size_t n, const std::function<void(size_t)>& f) { DxThreadPool::global().parallelFor(n, f, cfg_.threads); }

std::string RingCore::enc(uint32_t key, uint32_t leaf, const std::string& v) const {
    if (v.size() > cfg_.value_bytes) throw std::runtime_error("RingCore: value larger than value_bytes");
    std::string p;
    p.reserve(12 + cfg_.value_bytes);
    putU32(p, key); putU32(p, leaf); putU32(p, uint32_t(v.size()));
    p += v;
    p.resize(12 + cfg_.value_bytes, '\0');
    std::string c;
    Util::aes_encrypt(p, reinterpret_cast<const byte*>(aes_key_.data()), c);
    return c;
}
std::string RingCore::dec(const std::string& c) const {
    std::string p;
    Util::aes_decrypt(c, reinterpret_cast<const byte*>(aes_key_.data()), p);
    if (p.size() < 12) throw std::runtime_error("RingCore: corrupt slot");
    const uint32_t n = getU32(p, 8);
    if (12ull + n > p.size()) throw std::runtime_error("RingCore: corrupt slot length");
    return p.substr(12, n);
}

void RingCore::bulkLoad(const std::vector<std::pair<uint32_t, std::string>>& records) {
    if (!pos_.empty()) throw std::runtime_error("RingCore::bulkLoad: not empty");
    if (records.size() > cfg_.capacity) throw std::runtime_error("RingCore::bulkLoad: more records than capacity");
    std::vector<uint32_t> reals(bk_.size(), 0);
    std::vector<std::pair<uint64_t, size_t>> work;   // (slot, record index)
    work.reserve(records.size());
    pos_.reserve(records.size() * 2);
    loc_.reserve(records.size() * 2);
    for (size_t r = 0; r < records.size(); ++r) {
        const uint32_t key = records[r].first;
        if (key == kEmpty) throw std::runtime_error("RingCore: reserved key");
        if (pos_.count(key)) throw std::runtime_error("RingCore::bulkLoad: duplicate key");
        const uint32_t leaf = randLeaf();
        pos_[key] = leaf;
        bool placed = false;
        for (int k = int(D_); k >= 0 && !placed; --k) {
            const uint32_t b = node(leaf, uint32_t(k));
            if (reals[b] >= Z_) continue;
            uint32_t s;
            do { s = uint32_t(rng_() % slots_); } while (bk_[b].id[s] != kEmpty);
            bk_[b].id[s] = key; ++reals[b];
            loc_[key] = uint64_t(b) * slots_ + s;
            work.push_back({loc_[key], r});
            placed = true;
        }
        if (!placed) stash_[key] = Src{records[r].second, false};
    }
    if (cfg_.remote) {
        // initial image on the server: the blocks only, bucket by bucket, in chunks
        std::sort(work.begin(), work.end());
        const size_t chunk = 20000;
        for (size_t i0 = 0; i0 < work.size(); i0 += chunk) {
            const size_t i1 = std::min(work.size(), i0 + chunk);
            std::vector<std::string> cts(i1 - i0);
            par(cts.size(), [&](size_t i) {
                const auto& rec = records[work[i0 + i].second];
                cts[i] = enc(rec.first, pos_.at(rec.first), rec.second);
            });
            std::vector<RingRemote::BucketImage> imgs;
            for (size_t i = i0; i < i1; ++i) {
                const uint32_t b = uint32_t(work[i].first / slots_), s = uint32_t(work[i].first % slots_);
                if (imgs.empty() || imgs.back().bucket != b) {
                    imgs.emplace_back();
                    imgs.back().bucket = b; imgs.back().real.assign(slots_, 0); imgs.back().slots.resize(slots_);
                }
                imgs.back().real[s] = 1;
                imgs.back().slots[s] = std::move(cts[i - i0]);
            }
            cfg_.remote->write(imgs, true);   // a bucket split over two chunks: the server merges (bulk load only)
        }
    } else {
        par(work.size(), [&](size_t i) {
            const uint64_t l = work[i].first;
            const auto& rec = records[work[i].second];
            bk_[l / slots_].ct[l % slots_] = std::make_unique<std::string>(enc(rec.first, pos_.at(rec.first), rec.second));
        });
    }
    ct_.peak_stash = std::max<uint64_t>(ct_.peak_stash, stash_.size());
    // (11/08/26) proof (I): initialization is ONE write of all 2L-1 buckets with Z+S slots each,
    // independent of the record count; count it like BatchPathORAM's init_slot_writes.
    ct_.init_slot_writes += uint64_t(bk_.size()) * slots_;
}

RingCore::Src RingCore::takeSlot(uint32_t b, uint32_t s) {
    Bucket& B = bk_[b];
    const uint32_t key = B.id[s];
    Src out;
    if (B.pend[s] == 1) {
        auto it = inflight_.find(key);
        out = std::move(it->second);
        inflight_.erase(it);
        B.pend[s] = 0;
    } else if (B.pend[s] == 2) {                       // being flushed: read the job's copy
        out.data = job_->ents[job_->at.at(uint64_t(b) * slots_ + s)].val;
        out.is_ct = false;
        B.pend[s] = 0;
    } else if (cfg_.remote) {                          // on the storage server: fetched in this batch's read round
        out.data.clear(); out.is_ct = true;
        fetch_.push_back({uint64_t(b) * slots_ + s, key});
    } else {
        out.data = std::move(*B.ct[s]); out.is_ct = true;
        B.ct[s].reset();
    }
    B.id[s] = kEmpty;
    loc_.erase(key);
    return out;
}

void RingCore::markDirty(uint32_t b) {
    if (is_dirty_[b] != 1) { is_dirty_[b] = 1; dirty_.push_back(b); }   // from clean or flushing
}

// A write-back of bucket b (eviction / early reshuffle): `keys` (all in the
// stash) at random positions among Z+S fresh slots.  Buffered until flush().
void RingCore::writeBucket(uint32_t b, const std::vector<uint32_t>& keys) {
    Bucket& B = bk_[b];
    for (uint32_t s = 0; s < slots_; ++s) {
        if (B.id[s] != kEmpty && B.valid[s]) throw std::logic_error("RingCore: write-back over a live block");
        B.id[s] = kEmpty; B.valid[s] = 1; B.pend[s] = 0; B.ct[s].reset();
    }
    B.count = 0;
    std::vector<uint32_t> perm(slots_);
    for (uint32_t i = 0; i < slots_; ++i) perm[i] = i;
    for (uint32_t i = 0; i < keys.size(); ++i) {           // partial Fisher-Yates
        const uint32_t j = i + uint32_t(rng_() % (slots_ - i));
        std::swap(perm[i], perm[j]);
        const uint32_t sl = perm[i], key = keys[i];
        B.id[sl] = key; B.pend[sl] = 1;
        auto it = stash_.find(key);
        inflight_[key] = std::move(it->second);
        stash_.erase(it);
        loc_[key] = uint64_t(b) * slots_ + sl;
    }
    markDirty(b);
}

// The Z-slot read of EvictPath / early reshuffle: live blocks -> stash.
void RingCore::takeReals(uint32_t b) {
    Bucket& B = bk_[b];
    const bool remote = cfg_.remote && !is_dirty_[b];
    uint32_t got = 0;
    for (uint32_t s = 0; s < slots_; ++s)
        if (B.id[s] != kEmpty && B.valid[s]) { const uint32_t key = B.id[s]; stash_[key] = takeSlot(b, s); ++got; }
    if (remote) for (uint32_t i = got; i < Z_; ++i) fetchDummy(b, i);   // Z slots read in all
    (is_dirty_[b] ? ct_.local_slot_reads : ct_.slot_reads) += Z_;   // buffered / flushing: local
}

// remote: one more slot read of bucket b that returns no block (a dummy)
void RingCore::fetchDummy(uint32_t b, uint32_t i) {
    fetch_.push_back({uint64_t(b) * slots_ + (i % slots_), kEmpty});
}

// remote: the batch's read round - every slot read from the storage server,
// in one request; blocks land in the stash (or in flight) as ciphertext.
void RingCore::fetchRemote() {
    if (!cfg_.remote || fetch_.empty()) { fetch_.clear(); return; }
    std::vector<uint64_t> locs(fetch_.size());
    for (size_t i = 0; i < fetch_.size(); ++i) locs[i] = fetch_[i].first;
    auto got = cfg_.remote->read(locs);
    if (got.size() != locs.size()) throw std::runtime_error("RingCore: remote read returned a wrong number of slots");
    for (size_t i = 0; i < fetch_.size(); ++i) {
        if (fetch_[i].second == kEmpty) continue;
        const uint32_t key = fetch_[i].second;
        auto o = orphan_.find(key);                        // detached by a later WRITE / EXTRACT of the plan
        if (o != orphan_.end() && o->second.src.is_ct && o->second.src.data.empty()) { o->second.src.data = std::move(got[i]); continue; }
        Src* s = find(key);
        if (!s || !s->is_ct) continue;
        if (!s->data.empty()) throw std::logic_error("RingCore: remote slot for a block not waiting for it");
        s->data = std::move(got[i]);
    }
    fetch_.clear();
}

void RingCore::readPath(uint32_t leaf, uint32_t target, bool has_target) {
    uint64_t tl = ~0ull;
    if (has_target) { auto it = loc_.find(target); if (it != loc_.end()) tl = it->second; }
    for (uint32_t k = 0; k <= D_; ++k) {
        const uint32_t b = node(leaf, k);
        Bucket& B = bk_[b];
        int pick = -1;
        if (tl != ~0ull && tl / slots_ == b) {
            pick = int(tl % slots_);
            stash_[target] = takeSlot(b, uint32_t(pick));
        } else {
            for (int t = 0; t < 16 && pick < 0; ++t) {
                const uint32_t s = uint32_t(rng_() % slots_);
                if (B.id[s] == kEmpty && B.valid[s]) pick = int(s);
            }
            if (pick < 0) {
                const uint32_t start = uint32_t(rng_() % slots_);
                for (uint32_t i = 0; i < slots_ && pick < 0; ++i) {
                    const uint32_t s = (start + i) % slots_;
                    if (B.id[s] == kEmpty && B.valid[s]) pick = int(s);
                }
            }
            if (pick < 0) throw std::runtime_error("RingCore: bucket without a valid dummy");
        }
        if (cfg_.remote && !is_dirty_[b] && !(tl != ~0ull && tl / slots_ == b)) fetchDummy(b, uint32_t(pick));
        B.valid[pick] = 0;
        ++B.count;
        ++(is_dirty_[b] ? ct_.local_slot_reads : ct_.slot_reads);
        if (B.count >= S_) {                                 // early reshuffle
            std::vector<uint32_t> keys;
            for (uint32_t s = 0; s < slots_; ++s) if (B.id[s] != kEmpty && B.valid[s]) keys.push_back(B.id[s]);
            takeReals(b);
            writeBucket(b, keys);
            ++ct_.reshuffles;
        }
    }
}

void RingCore::evictPath(uint32_t leaf) {
    for (uint32_t k = 0; k <= D_; ++k) takeReals(node(leaf, k));
    std::vector<std::vector<uint32_t>> at(D_ + 1);
    for (const auto& kv : stash_) {
        const uint32_t x = pos_.at(kv.first) ^ leaf;
        const uint32_t bits = x ? 32u - uint32_t(__builtin_clz(x)) : 0u;
        at[D_ - std::min(bits, D_)].push_back(kv.first);
    }
    std::vector<uint32_t> pool;
    for (int k = int(D_); k >= 0; --k) {
        pool.insert(pool.end(), at[k].begin(), at[k].end());
        std::vector<uint32_t> keys;
        while (!pool.empty() && keys.size() < Z_) { keys.push_back(pool.back()); pool.pop_back(); }
        writeBucket(node(leaf, uint32_t(k)), keys);
    }
    ++ct_.evictions;
}

void RingCore::decryptPending() {
    std::vector<Src*> todo;
    for (auto& kv : stash_) if (kv.second.is_ct) todo.push_back(&kv.second);
    for (auto& kv : inflight_) if (kv.second.is_ct) todo.push_back(&kv.second);
    for (auto& kv : orphan_) if (kv.second.src.is_ct) todo.push_back(&kv.second.src);
    par(todo.size(), [&](size_t i) { todo[i]->data = dec(todo[i]->data); todo[i]->is_ct = false; });
    ct_.decrypts += todo.size();
}

RingCore::Src* RingCore::find(uint32_t key) {
    auto it = inflight_.find(key);
    if (it != inflight_.end()) return &it->second;
    auto s = stash_.find(key);
    return s == stash_.end() ? nullptr : &s->second;
}

std::vector<RingCore::Res> RingCore::access(const std::vector<Req>& reqs) {
    // (11/07/26) No opportunistic installation here: a finished asynchronous write-back is installed
    // only at the next flush (beginFlush/flush/waitFlush), i.e. at public times.  Installing "if done"
    // made which reads are local vs. remote depend on when background encryption finished (the
    // installation sequence iota of proof Def. 8.2 / Remark 8.10(2)); now iota is a function of the
    // public write-back schedule.  Buckets of the outstanding job are served locally until then.
    const uint64_t reads0 = ct_.slot_reads;
    std::vector<Res> out(reqs.size());
    // (11/05/26) Proof Definition 8.2 (B1): sequential plan on metadata, as in sequential Ring ORAM:
    // per request ReadPath -> apply the request's metadata change -> EvictPath when due.  Storage I/O is
    // batched (one read round below, buffered write-back) and contents are filled after the read round
    // (deferred materialization, Lemma 9.2).  Every non-dummy key appears at most once per batch (the
    // pending content, and a WRITE / EXTRACT that detaches it keeps that content as an orphan.
    auto answerNow = [&](size_t i, uint32_t key, Src* s) {      // value as of step i, or wait for it
        out[i].found = true;
        if (!s->is_ct) out[i].val = s->data; else pend_ans_[key].push_back(i);
    };
    auto detach = [&](uint32_t key, Src&& s) {                  // pending content -> orphan for earlier answers
        auto pa = pend_ans_.find(key);
        if (!s.is_ct) { if (pa != pend_ans_.end()) throw std::logic_error("RingCore: answers waiting on plaintext"); return; }
        Orphan& o = orphan_[key];
        o.src = std::move(s);
        if (pa != pend_ans_.end()) { o.ans.insert(o.ans.end(), pa->second.begin(), pa->second.end()); pend_ans_.erase(pa); }
    };
    for (size_t i = 0; i < reqs.size(); ++i) {
        const Req& r = reqs[i];
        auto p = (r.op == Op::DUMMY) ? pos_.end() : pos_.find(r.key);
        if (p == pos_.end()) {
            readPath(randLeaf(), 0, false);
        } else {
            readPath(p->second, r.key, loc_.count(r.key) != 0);
            p->second = randLeaf();                            // remap
        }
        // metadata part of the request (contents are resolved after the read round)
        if (r.op != Op::DUMMY && pos_.count(r.key)) {
            Src* s = find(r.key);
            if (!s) throw std::logic_error("RingCore: accessed block not in trusted memory");
            if (r.op == Op::READ) answerNow(i, r.key, s);
            else if (r.op == Op::WRITE) {
                if (r.val.size() > cfg_.value_bytes) throw std::runtime_error("RingCore: value larger than value_bytes");
                answerNow(i, r.key, s);                        // a WRITE returns the old value
                if (s->is_ct) { Src old = std::move(*s); detach(r.key, std::move(old)); }
                s->data = r.val; s->is_ct = false;             // newer than any pending fetch (Lemma 9.2, DM2)
            } else if (r.op == Op::EXTRACT) {
                answerNow(i, r.key, s);
                Src taken;
                if (auto l = loc_.find(r.key); l != loc_.end()) {        // in a buffered bucket
                    Bucket& B = bk_[l->second / slots_];
                    const uint32_t sl = uint32_t(l->second % slots_);
                    B.id[sl] = kEmpty; B.pend[sl] = 0;                   // becomes a dummy of that write-back
                    taken = std::move(inflight_.at(r.key)); inflight_.erase(r.key); loc_.erase(l);
                } else {
                    auto st = stash_.find(r.key);
                    taken = std::move(st->second); stash_.erase(st);
                }
                detach(r.key, std::move(taken));
                pos_.erase(r.key);
            }
        } else if (r.op == Op::WRITE) {                        // insert a missing key
            if (r.val.size() > cfg_.value_bytes) throw std::runtime_error("RingCore: value larger than value_bytes");
            if (pos_.size() >= cfg_.capacity) throw std::runtime_error("RingCore: full");
            pos_[r.key] = randLeaf();
            stash_[r.key] = Src{r.val, false};
        }
        if (++ct_.accesses % A_ == 0) evictPath(reverseBits(uint32_t(evict_g_++ % leaves_), D_));
    }
    if (ct_.slot_reads > reads0) ++ct_.read_rounds;
    fetchRemote();                                      // remote storage: that read round, for real
    decryptPending();                                   // one parallel decryption pass
    for (auto& kv : pend_ans_) {                        // answers waiting on a block still held by the ORAM
        Src* s = find(kv.first);
        if (!s || s->is_ct) throw std::logic_error("RingCore: unresolved answer");
        for (size_t i : kv.second) out[i].val = s->data;
    }
    for (auto& kv : orphan_) for (size_t i : kv.second.ans) out[i].val = kv.second.src.data;
    pend_ans_.clear(); orphan_.clear();
    ct_.peak_stash = std::max<uint64_t>(ct_.peak_stash, stash_.size());
    return out;
}

std::shared_ptr<RingCore::FlushJob> RingCore::beginFlush() {
    installJob(true);                                   // at most one job outstanding
    if (dirty_.empty()) return nullptr;
    decryptPending();
    auto j = std::make_shared<FlushJob>();
    j->buckets = dirty_;
    for (uint32_t b : dirty_) {
        Bucket& B = bk_[b];
        uint32_t reals = 0;
        for (uint32_t s = 0; s < slots_; ++s) {
            if (B.pend[s] != 1) continue;
            const uint32_t key = B.id[s];
            auto it = inflight_.find(key);
            j->at[uint64_t(b) * slots_ + s] = uint32_t(j->ents.size());
            j->ents.push_back({b, s, key, pos_.at(key), std::move(it->second.data)});
            inflight_.erase(it);
            B.pend[s] = 2;
            ++reals;
        }
        j->dummy_slots += slots_ - reals;
        is_dirty_[b] = 2;
    }
    if (!inflight_.empty()) throw std::logic_error("RingCore: blocks left in flight after beginFlush");
    j->ct.resize(j->ents.size());
    const uint64_t n = uint64_t(dirty_.size()) * slots_;
    ct_.slot_writes += n; ct_.encrypts += n; ++ct_.write_rounds; ++ct_.flushes;
    dirty_.clear();
    job_ = j;
    return j;
}

// Every slot of the job's buckets: real slots get their new ciphertext, dummy
// slots are encrypted and discarded (cost of the write-back).  Touches only
// the job (and the immutable key / config): safe concurrently with access().
void RingCore::encryptJob(FlushJob& j, DxThreadPool& pool) const {
    const size_t nr = j.ents.size(), n = nr + (cfg_.remote ? 0 : size_t(j.dummy_slots));   // remote: dummies encrypted in sendJob
    try {
        pool.parallelFor(n, [&](size_t t) {
            if (t < nr) {
                const auto& e = j.ents[t];
                j.ct[t] = enc(e.key, e.leaf, e.val);
            } else {
                volatile size_t sink = enc(kEmpty, 0, std::string()).size();
                (void)sink;
            }
        });
        if (cfg_.remote) sendJob(j, pool);
    } catch (...) { j.markDone(); throw; }
    j.markDone();
}

// remote: write every slot of the job's buckets (blocks + fresh dummies) to
// the storage server in one request; returns once the server has applied it.  Marks done only after, so a later read of these
// buckets (after installJob) reaches the server behind this write.
void RingCore::sendJob(FlushJob& j, DxThreadPool& pool) const {
    std::vector<uint32_t> bs = j.buckets;
    std::sort(bs.begin(), bs.end());
    std::vector<RingRemote::BucketImage> imgs(bs.size());
    pool.parallelFor(imgs.size(), [&](size_t i) {
        auto& im = imgs[i];
        im.bucket = bs[i];
        im.real.assign(slots_, 0);
        im.slots.resize(slots_);
        for (uint32_t s = 0; s < slots_; ++s) {
            auto it = j.at.find(uint64_t(im.bucket) * slots_ + s);
            if (it != j.at.end()) { im.real[s] = 1; im.slots[s] = std::move(j.ct[it->second]); }
            else im.slots[s] = enc(kEmpty, 0, std::string());      // a fresh dummy
        }
    });
    cfg_.remote->write(imgs);                           // one write round
}

void RingCore::installJob(bool wait) {
    if (!job_) return;
    if (wait) job_->wait();
    else if (!job_->isDone()) return;
    FlushJob& j = *job_;
    for (size_t i = 0; i < j.ents.size(); ++i) {
        const auto& e = j.ents[i];
        Bucket& B = bk_[e.b];
        if (B.pend[e.s] == 2 && B.id[e.s] == e.key) {    // still there, not rewritten
            if (!cfg_.remote) B.ct[e.s] = std::make_unique<std::string>(std::move(j.ct[i]));   // remote: on the server
            B.pend[e.s] = 0;
        }
    }
    for (uint32_t b : j.buckets) if (is_dirty_[b] == 2) is_dirty_[b] = 0;
    job_.reset();
}

void RingCore::waitFlush() { installJob(true); }

void RingCore::grow() {
    if (cfg_.remote) throw std::logic_error("RingCore::grow: remote storage not supported");
    if (!orphan_.empty() || !pend_ans_.empty() || !fetch_.empty()) throw std::logic_error("RingCore::grow: inside a batch");
    flush();                                            // drain: every buffered bucket written back (incl. a running job)
    if (D_ + 1 > 28) throw std::runtime_error("RingCore::grow: tree too large");
    const size_t old_b = bk_.size();
    leaves_ *= 2; ++D_;
    bk_.resize(size_t(2) * leaves_ - 1);                // heap numbering: buckets 0..old_b-1 unchanged
    for (size_t b = old_b; b < bk_.size(); ++b) {
        Bucket& B = bk_[b];
        B.id.assign(slots_, kEmpty); B.valid.assign(slots_, 1); B.pend.assign(slots_, 0); B.ct.clear(); B.ct.resize(slots_); B.count = 0;
    }
    is_dirty_.resize(bk_.size(), 0);
    for (auto& kv : pos_) kv.second = 2 * kv.second + uint32_t(rng_() & 1);   // leaf extension, fresh uniform bit
    cfg_.capacity *= 2;
    for (size_t b = old_b; b < bk_.size(); ++b) markDirty(uint32_t(b));     // new level: written once, dummies only
    flush();
    settle_g_ = 0;
    ++ct_.grows;
}

void RingCore::settle(uint32_t n) {
    if (n == 0) return;
    // (11/07/26) no opportunistic installation (see access())
    const uint64_t reads0 = ct_.slot_reads;
    for (uint32_t i = 0; i < n; ++i) evictPath(reverseBits(uint32_t(settle_g_++ % leaves_), D_));
    ct_.settle_evictions += n;
    if (ct_.slot_reads > reads0) ++ct_.read_rounds;
    fetchRemote();
    decryptPending();
    ct_.peak_stash = std::max<uint64_t>(ct_.peak_stash, stash_.size());
}

std::vector<std::pair<uint32_t, std::string>> RingCore::exportAll() {
    if (cfg_.remote) throw std::logic_error("RingCore::exportAll: remote storage not supported");
    flush();
    decryptPending();
    std::vector<std::pair<uint32_t, const std::string*>> cts;
    for (size_t b = 0; b < bk_.size(); ++b)
        for (uint32_t s = 0; s < slots_; ++s)
            if (bk_[b].id[s] != kEmpty && bk_[b].valid[s] && bk_[b].ct[s]) cts.push_back({bk_[b].id[s], bk_[b].ct[s].get()});
    std::vector<std::pair<uint32_t, std::string>> out(cts.size());
    par(cts.size(), [&](size_t i) { out[i] = {cts[i].first, dec(*cts[i].second)}; });
    for (auto& kv : stash_) out.push_back({kv.first, kv.second.data});
    ct_.slot_reads += uint64_t(bk_.size()) * slots_; ct_.decrypts += cts.size(); ++ct_.read_rounds;
    if (out.size() != pos_.size()) throw std::runtime_error("RingCore::exportAll: record count mismatch");
    return out;
}

void RingCore::flush() {
    auto j = beginFlush();
    if (j) encryptJob(*j, DxThreadPool::global());
    installJob(true);
}

bool RingCore::peek(uint32_t key, std::string& val) const {
    if (!pos_.count(key)) return false;
    if (auto it = inflight_.find(key); it != inflight_.end()) { val = it->second.is_ct ? dec(it->second.data) : it->second.data; return true; }
    if (auto it = stash_.find(key); it != stash_.end()) { val = it->second.is_ct ? dec(it->second.data) : it->second.data; return true; }
    auto l = loc_.find(key);
    if (l == loc_.end()) return false;
    if (bk_[l->second / slots_].pend[l->second % slots_] == 2) { val = job_->ents[job_->at.at(l->second)].val; return true; }
    if (cfg_.remote) { val = dec(cfg_.remote->read({l->second}).at(0)); return true; }
    val = dec(*bk_[l->second / slots_].ct[l->second % slots_]);
    return true;
}
