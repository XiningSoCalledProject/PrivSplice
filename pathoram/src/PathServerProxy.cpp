//
// PathServerProxy.cpp - see PathServerProxy.h.
//
#include "PathServerProxy.h"
#include "ShardORAM.h"

#include <iostream>
#include <stdexcept>

namespace {
// Stored values are length-framed ([len:4 LE][bytes]), as in ServerProxy.
std::string frame(const std::string& v) {
    std::string out;
    const uint32_t n = static_cast<uint32_t>(v.size());
    for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((n >> (8 * i)) & 0xFF));
    return out + v;
}
std::string unframe(const std::string& raw) {
    if (raw.size() < 4) return std::string();
    uint32_t n = 0;
    for (int i = 0; i < 4; ++i) n |= static_cast<uint32_t>(static_cast<uint8_t>(raw[i])) << (8 * i);
    if (4ull + n > raw.size()) throw std::runtime_error("PathServerProxy: corrupt stored value frame");
    return raw.substr(4, n);
}
}

PathServerProxy::PathServerProxy(uint32_t server_id, ShardORAM* oram)
    : server_id_(server_id), oram_(oram) {
    if (!oram_) throw std::runtime_error("PathServerProxy: null ORAM");
}

uint32_t PathServerProxy::usableCapacity() const { return oram_->capacity(); }
uint32_t PathServerProxy::remainingCapacity() const {
    return oram_->size() >= oram_->capacity() ? 0u : oram_->capacity() - oram_->size();
}
bool PathServerProxy::contains(uint32_t key) const { return key != kReservedDummyKey && oram_->contains(key); }

bool PathServerProxy::peekValue(uint32_t key, std::string& val) const {
    std::string raw;
    if (!oram_->peek(key, raw)) return false;
    val = unframe(raw);
    return true;
}

void PathServerProxy::bulkBootstrap(ShardORAM& oram, const std::vector<std::pair<uint32_t, std::string>>& records) {
    std::vector<std::pair<uint32_t, std::string>> framed;
    framed.reserve(records.size());
    for (const auto& r : records) {
        if (r.first == kReservedDummyKey) throw std::runtime_error("PathServerProxy::bulkBootstrap: reserved key");
        framed.push_back({r.first, frame(r.second)});
    }
    oram.bulkLoad(framed);
}

void PathServerProxy::indexTag(uint32_t key, uint64_t tag) {
    if (tag == 0) return;
    auto old = key_to_tag_.find(key);
    if (old != key_to_tag_.end()) tag_to_key_.erase(old->second);
    key_to_tag_[key] = tag;
    tag_to_key_[tag] = key;
}
uint64_t PathServerProxy::unindexKey(uint32_t key) {
    auto it = key_to_tag_.find(key);
    if (it == key_to_tag_.end()) return 0;
    uint64_t tag = it->second;
    tag_to_key_.erase(tag);
    key_to_tag_.erase(it);
    return tag;
}
uint64_t PathServerProxy::tagOf(uint32_t key) const {
    auto it = key_to_tag_.find(key);
    return it == key_to_tag_.end() ? 0 : it->second;
}

uint32_t PathServerProxy::assignTags(const std::vector<std::pair<uint32_t, uint64_t>>& key_tags) {
    uint32_t n = 0;
    for (const auto& kt : key_tags) {
        if (!contains(kt.first)) continue;
        indexTag(kt.first, kt.second);
        ++n;
    }
    return n;
}

void PathServerProxy::fillProbesFromPosMap(std::vector<ObjectProbe>& probes) const {
    for (auto& p : probes) {
        if (p.kind == ProbeKind::KEY) {
            if (!contains(p.key)) continue;
            p.found = true; p.server_id = server_id_; p.tag = tagOf(p.key);
        } else if (p.kind == ProbeKind::TAG) {
            auto it = tag_to_key_.find(p.tag);
            if (it == tag_to_key_.end()) continue;
            p.found = true; p.server_id = server_id_; p.key = it->second;
        }
    }
}

// One BATCH_EXEC = one BatchPathORAM batch (see header).
std::vector<WireResult> PathServerProxy::executeBatch(uint64_t epoch, const std::vector<WireOp>& ops) {
    std::vector<ShardORAM::Op> bops(ops.size());
    uint32_t projected = oram_->size();
    for (size_t i = 0; i < ops.size(); ++i) {
        const WireOp& w = ops[i];
        ShardORAM::Op& b = bops[i];
        if (w.is_dummy) { b.kind = ShardORAM::Kind::DUMMY; continue; }
        if (w.key == kReservedDummyKey) throw std::runtime_error("PathServerProxy: real op on the reserved key");
        switch (static_cast<WireOpCode>(w.op)) {
        case WireOpCode::EXTRACT:
            if (!contains(w.key)) {
                std::cerr << "[PathServerProxy " << server_id_ << "] EXTRACT of absent key " << w.key << "; executing as dummy\n";
                b.kind = ShardORAM::Kind::DUMMY;
            } else {
                b.kind = ShardORAM::Kind::EXTRACT; b.key = w.key; --projected;
            }
            break;
        case WireOpCode::WRITE:
            b.key = w.key; b.val = frame(w.val);
            if (contains(w.key)) b.kind = ShardORAM::Kind::UPDATE;
            else {
                if (projected >= usableCapacity())
                    throw std::runtime_error("PathServerProxy " + std::to_string(server_id_) + ": WRITE into a full shard (E_cap) - abort");
                b.kind = ShardORAM::Kind::INSERT; ++projected;
            }
            break;
        case WireOpCode::RETAIN_READ:                        // v8.9 Def 3.17(a): one backend READ
        case WireOpCode::RETAIN_WRITE:                       //                    or one backend UPDATE
            if (!contains(w.key)) {
                std::cerr << "[PathServerProxy " << server_id_ << "] RETAIN of absent key " << w.key << "; executing as dummy\n";
                b.kind = ShardORAM::Kind::DUMMY;
            } else if (static_cast<WireOpCode>(w.op) == WireOpCode::RETAIN_READ) {
                b.kind = ShardORAM::Kind::READ; b.key = w.key;
            } else {
                b.kind = ShardORAM::Kind::UPDATE; b.key = w.key; b.val = frame(w.val);
            }
            break;
        default:
            throw std::runtime_error("PathServerProxy: legacy wire op " + std::to_string(static_cast<int>(w.op)) + " not supported");
        }
    }

    // Phase 1: compute on a staged copy (nothing visible yet).
    std::vector<ShardORAM::Result> br = oram_->prepare(bops);

    // Undo records BEFORE the batch becomes visible.
    std::vector<UndoRec>& log = undo_[epoch];
    std::vector<WireResult> results(ops.size());
    for (size_t i = 0; i < ops.size(); ++i) {
        const ShardORAM::Op& b = bops[i];
        if (b.kind == ShardORAM::Kind::EXTRACT) {
            UndoRec u; u.kind = UndoRec::EXTRACTED; u.key = b.key;
            u.prev_val = unframe(br[i].val); u.prev_tag = tagOf(b.key);
            results[i].key = b.key; results[i].val = u.prev_val; results[i].tag = u.prev_tag;
            log.push_back(std::move(u));
        } else if (b.kind == ShardORAM::Kind::INSERT || b.kind == ShardORAM::Kind::UPDATE) {
            UndoRec u; u.kind = UndoRec::WRITTEN; u.key = b.key;
            u.prev_existed = br[i].found;
            if (u.prev_existed) { u.prev_val = unframe(br[i].val); u.prev_tag = tagOf(b.key); }
            if (static_cast<WireOpCode>(ops[i].op) == WireOpCode::RETAIN_WRITE) {   // reply: value before the write
                results[i].key = b.key; results[i].val = u.prev_val; results[i].tag = u.prev_tag;
            }
            log.push_back(std::move(u));
        } else if (b.kind == ShardORAM::Kind::READ) {        // RETAIN_READ: no mutation, no undo needed
            results[i].key = b.key; results[i].val = unframe(br[i].val); results[i].tag = tagOf(b.key);
        }
    }
    // Phase 2: make it visible (one WRITE round), then update the tag index.
    oram_->commit();
    for (size_t i = 0; i < ops.size(); ++i) {
        const ShardORAM::Op& b = bops[i];
        if (b.kind == ShardORAM::Kind::EXTRACT) unindexKey(b.key);
        else if (b.kind == ShardORAM::Kind::INSERT || b.kind == ShardORAM::Kind::UPDATE) indexTag(b.key, ops[i].tag);
    }
    return results;
}

void PathServerProxy::commitEpoch(uint64_t epoch) {
    undo_.erase(undo_.begin(), undo_.upper_bound(epoch));
}

// FAILURE MODEL ONLY (outside the privacy theorem, as in ServerProxy).
void PathServerProxy::rollbackTo(uint64_t epoch) {
    while (!undo_.empty() && undo_.rbegin()->first > epoch) {
        auto it = std::prev(undo_.end());
        for (auto u = it->second.rbegin(); u != it->second.rend(); ++u) {
            ShardORAM::Op o; o.key = u->key;
            if (u->kind == UndoRec::EXTRACTED || u->prev_existed) {
                o.kind = contains(u->key) ? ShardORAM::Kind::UPDATE : ShardORAM::Kind::INSERT;
                o.val = frame(u->prev_val);
                oram_->execute({o});
                unindexKey(u->key);
                indexTag(u->key, u->prev_tag);
            } else if (contains(u->key)) {
                o.kind = ShardORAM::Kind::EXTRACT;
                oram_->execute({o});
                unindexKey(u->key);
            }
        }
        undo_.erase(it);
    }
}

std::pair<ProxyOp, std::string> PathServerProxy::handleSealed(ProxyOp op, const std::string& sealed) {
    if (!has_key_ || fixed_value_bytes_ == 0)
        throw std::runtime_error("PathServerProxy: call setChannelKey() and setFixedValueBytes() first");
    const std::string plain = decryptBuffer(sealed, key_, op);
    switch (op) {
    case ProxyOp::BATCH_EXEC: {
        const uint64_t epoch = decodeEpoch(plain);
        std::vector<WireOp> ops = deserializeBatch(plain.substr(8), fixed_value_bytes_);
        std::vector<WireResult> results = executeBatch(epoch, ops);
        return {ProxyOp::BATCH_REPLY, encryptBuffer(serializeBatchReply(results, fixed_value_bytes_), key_, ProxyOp::BATCH_REPLY)};
    }
    case ProxyOp::PROBE_POSMAP: {
        std::vector<ObjectProbe> probes = deserializeProbes(plain);
        fillProbesFromPosMap(probes);
        ProbeReplyHeader header;
        header.server_id = server_id_;
        header.capacity = remainingCapacity();
        header.is_ringoram = true;
        return {ProxyOp::PROBE_REPLY, encryptBuffer(serializeReply(header, probes), key_, ProxyOp::PROBE_REPLY)};
    }
    case ProxyOp::TAG_ASSIGN: {
        std::string ack;
        wireU32(ack, assignTags(deserializeTagAssign(plain)));
        return {ProxyOp::TAG_ASSIGN_ACK, encryptBuffer(ack, key_, ProxyOp::TAG_ASSIGN_ACK)};
    }
    case ProxyOp::EPOCH_COMMIT: {
        const uint64_t e = decodeEpoch(plain);
        commitEpoch(e);
        return {ProxyOp::EPOCH_COMMIT_ACK, encryptBuffer(encodeEpoch(e), key_, ProxyOp::EPOCH_COMMIT_ACK)};
    }
    case ProxyOp::GROW: {                                   // (11/05/26) growth step start (fixed length)
        const uint64_t e = decodeEpoch(plain);
        oram_->grow();
        return {ProxyOp::GROW_ACK, encryptBuffer(encodeEpoch(e), key_, ProxyOp::GROW_ACK)};
    }
    case ProxyOp::SETTLE: {                                 // (11/05/26) settling evictions (public count)
        const uint64_t e = decodeEpoch(plain);
        if (plain.size() < 12) throw std::runtime_error("PathServerProxy: short SETTLE");
        uint32_t n = 0;
        for (int i = 0; i < 4; ++i) n = (n << 8) | static_cast<uint8_t>(plain[8 + i]);
        oram_->settle(n);
        return {ProxyOp::SETTLE_ACK, encryptBuffer(encodeEpoch(e), key_, ProxyOp::SETTLE_ACK)};
    }
    case ProxyOp::ROLLBACK: {
        const uint64_t e = decodeEpoch(plain);
        rollbackTo(e);
        return {ProxyOp::ROLLBACK_ACK, encryptBuffer(encodeEpoch(e), key_, ProxyOp::ROLLBACK_ACK)};
    }
    default:
        throw std::runtime_error("PathServerProxy: unexpected opcode " + std::to_string(static_cast<int>(op)));
    }
}
