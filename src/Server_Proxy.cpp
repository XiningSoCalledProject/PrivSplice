//
// Server_Proxy.cpp
//
// See Server_Proxy.h.
//

#include "Server_Proxy.h"
#include "RingORAM.h"

#include <emp-tool/emp-tool.h>
#include <iostream>
#include <stdexcept>

// ============================================================================
// Framing — identical wire format to Query_Proxy.cpp:
//   [opcode:1][length:4 net-order][payload:length]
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

} // namespace

// ============================================================================
// Capacity: real_capacity passed to the constructor is C_physical (RingORAM
// real slots).  One slot holds the reserved dummy block, so the shard offers
// C_usable = C_physical - 1 record slots; this C_usable must equal the query
// proxy's DeFlexParams::shard_capacity (the proof's C).
// ============================================================================
ServerProxy::ServerProxy(uint32_t server_id, int listen_port, RingORAM* oram,
                         bool is_ringoram, uint32_t real_capacity)
    : server_id_(server_id), is_ringoram_(is_ringoram),
      physical_capacity_(real_capacity), listen_port_(listen_port), oram_(oram) {
    if (!oram_)
        throw std::runtime_error("ServerProxy: null RingORAM");
    if (physical_capacity_ < 2)
        throw std::runtime_error("ServerProxy: C_physical must be >= 2 "
                                 "(one slot is the reserved dummy block)");
}

ServerProxy::~ServerProxy() {
    if (netio_) { delete netio_; netio_ = nullptr; }
}

void ServerProxy::setFixedValueBytes(uint32_t n) {
    fixed_value_bytes_ = n;
    dummy_val_ = frameStored(std::string(n, '\0'));   // same framed length as a full record
    if (!oram_->pos_map_contains(kReservedDummyKey))
        (void)oram_->access(kReservedDummyKey, OpType::INSERT, dummy_val_);
}

// Values are stored length-framed: [len:4 LE][bytes].  seal-oram-netio's
// RingORAM pads every ciphertext to block_size, so get() returns the
// plaintext followed by padding garbage; the frame recovers the exact value.
std::string ServerProxy::frameStored(const std::string& v) {
    std::string out;
    const uint32_t n = static_cast<uint32_t>(v.size());
    for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((n >> (8 * i)) & 0xFF));
    return out + v;
}

std::string ServerProxy::unframeStored(const std::string& raw) {
    if (raw.size() < 4) return std::string();
    uint32_t n = 0;
    for (int i = 0; i < 4; ++i) n |= static_cast<uint32_t>(static_cast<uint8_t>(raw[i])) << (8 * i);
    if (4ull + n > raw.size()) throw std::runtime_error("ServerProxy: corrupt stored value frame");
    return raw.substr(4, n);
}

bool ServerProxy::posMapContains(uint32_t key) const {
    return key != kReservedDummyKey && oram_->pos_map_contains(key);
}

uint32_t ServerProxy::realRecords() const {
    uint32_t used = oram_->get_pos_map_size();
    if (oram_->pos_map_contains(kReservedDummyKey) && used > 0) --used;
    return used;
}

uint32_t ServerProxy::remainingCapacity() const {
    const uint32_t real = realRecords();
    return real >= usableCapacity() ? 0u : usableCapacity() - real;
}

void ServerProxy::readDummy() const {
    (void)oram_->access(kReservedDummyKey, OpType::READ, "");
}

void ServerProxy::writeDummy() const {
    (void)oram_->access(kReservedDummyKey, OpType::UPDATE, dummy_val_);
}

void ServerProxy::indexTag(uint32_t key, uint64_t tag) {
    if (tag == 0) return;
    auto old = key_to_tag_.find(key);
    if (old != key_to_tag_.end()) tag_to_key_.erase(old->second);
    key_to_tag_[key] = tag;
    tag_to_key_[tag] = key;
}

uint64_t ServerProxy::unindexKey(uint32_t key) {
    auto it = key_to_tag_.find(key);
    if (it == key_to_tag_.end()) return 0;
    uint64_t tag = it->second;
    tag_to_key_.erase(tag);
    key_to_tag_.erase(it);
    return tag;
}

uint64_t ServerProxy::tagOf(uint32_t key) const {
    auto it = key_to_tag_.find(key);
    return it == key_to_tag_.end() ? 0 : it->second;
}

uint32_t ServerProxy::assignTags(const std::vector<std::pair<uint32_t, uint64_t>>& key_tags) {
    uint32_t n = 0;
    for (const auto& kt : key_tags) {
        if (!posMapContains(kt.first)) continue;
        indexTag(kt.first, kt.second);
        ++n;
    }
    return n;
}

// ============================================================================
// Resolve
// ============================================================================
void ServerProxy::fillProbesFromPosMap(std::vector<ObjectProbe>& probes) const {
    for (auto& p : probes) {
        if (p.kind == ProbeKind::KEY) {
            if (!posMapContains(p.key)) continue;
            p.found = true;
            p.server_id = server_id_;
            p.tag = tagOf(p.key);
        } else if (p.kind == ProbeKind::TAG) {
            auto it = tag_to_key_.find(p.tag);
            if (it == tag_to_key_.end()) continue;
            p.found = true;
            p.server_id = server_id_;
            p.key = it->second;
        }
    }
}

// ============================================================================
// Batch execution.
//
// Uniform access pattern: EVERY op = one READ access, then one write-type
// access (DELETE / INSERT / UPDATE):
//     dummy (access or eviction) : READ(dummy)  , UPDATE(dummy, 0^n)
//     EXTRACT                    : READ(key)    , DELETE(key)
//     WRITE, key absent (normal) : READ(dummy)  , INSERT(key, val)
//     WRITE, key present (redel.): READ(key)    , UPDATE(key, val)
// So the RingORAM op-type sequence of every op is (READ, W) with W a write-
// type op; whether DELETE / INSERT / UPDATE give identical PHYSICAL storage
// traces is assumption (M5), measured by tools/trace_equivalence.
//
// Undo-before-mutate: the undo record of a mutation is appended BEFORE the
// mutation runs (only the non-mutating READ precedes it), and rollback is
// idempotent, so an exception at any point leaves a log that restores the
// pre-epoch state.  The log lives in memory: this is a failure-recovery
// PROTOTYPE for QP / network failures, not crash-safe storage (an SP crash
// would need the log write-ahead on durable storage together with a durable
// RingORAM).
// ============================================================================
std::vector<WireResult> ServerProxy::executeBatch(uint64_t epoch, const std::vector<WireOp>& ops) {
    std::vector<WireResult> results;
    results.reserve(ops.size());
    for (const auto& w : ops) {
        WireResult r;
        const auto code = static_cast<WireOpCode>(w.op);

        if (w.is_dummy) {
            readDummy();
            writeDummy();
            results.push_back(std::move(r));
            continue;
        }
        if (w.key == kReservedDummyKey)
            throw std::runtime_error("ServerProxy: real op on the reserved dummy key");

        switch (code) {
        case WireOpCode::EXTRACT: {
            if (!posMapContains(w.key)) {
                std::cerr << "[ServerProxy " << server_id_ << "] EXTRACT of absent key "
                          << w.key << "; executing as dummy\n";
                readDummy();
                writeDummy();
                break;
            }
            r.key = w.key;
            r.val = unframeStored(oram_->get(w.key));            // READ access; no mutation yet
            r.tag = tagOf(w.key);
            UndoRec u;
            u.kind = UndoRec::EXTRACTED;
            u.key = w.key;
            u.prev_val = r.val;
            u.prev_tag = r.tag;
            undo_[epoch].push_back(std::move(u));                // undo BEFORE mutate
            (void)oram_->access(w.key, OpType::DELETE, "");
            unindexKey(w.key);
            break;
        }
        case WireOpCode::WRITE: {
            UndoRec u;
            u.kind = UndoRec::WRITTEN;
            u.key = w.key;
            u.prev_existed = posMapContains(w.key);
            if (u.prev_existed) {
                // Re-delivery of a WRITE (only possible in the failure model).
                u.prev_val = unframeStored(oram_->get(w.key));
                u.prev_tag = tagOf(w.key);
                undo_[epoch].push_back(u);                       // undo BEFORE mutate
                (void)oram_->access(w.key, OpType::UPDATE, frameStored(w.val));
            } else {
                if (realRecords() >= usableCapacity())
                    throw std::runtime_error("ServerProxy " + std::to_string(server_id_) +
                                             ": WRITE into a full shard (E_cap) - abort");
                readDummy();
                undo_[epoch].push_back(u);                       // undo BEFORE mutate
                (void)oram_->access(w.key, OpType::INSERT, frameStored(w.val));
            }
            indexTag(w.key, w.tag);
            break;
        }
        case WireOpCode::RETAIN_READ:
        case WireOpCode::RETAIN_WRITE: {                     // v8.9: READ(key), UPDATE(key, v)
            if (!posMapContains(w.key)) {
                std::cerr << "[ServerProxy " << server_id_ << "] RETAIN of absent key "
                          << w.key << "; executing as dummy\n";
                readDummy();
                writeDummy();
                break;
            }
            r.key = w.key;
            r.val = unframeStored(oram_->get(w.key));            // READ access
            r.tag = tagOf(w.key);
            const bool wr = static_cast<WireOpCode>(w.op) == WireOpCode::RETAIN_WRITE;
            if (wr) {
                UndoRec u;
                u.kind = UndoRec::WRITTEN;
                u.key = w.key;
                u.prev_existed = true;
                u.prev_val = r.val;
                u.prev_tag = r.tag;
                undo_[epoch].push_back(std::move(u));            // undo BEFORE mutate
            }
            (void)oram_->access(w.key, OpType::UPDATE, frameStored(wr ? w.val : r.val));
            break;
        }
        default:
            // The DeFlex query proxy emits only EXTRACT / WRITE / RETAIN_* (and dummies).
            // Legacy READ / UPDATE / INSERT / DELETE are rejected: they would
            // break the uniform (READ, W) pattern and bypass the undo log.
            throw std::runtime_error("ServerProxy: legacy wire op " +
                                     std::to_string(static_cast<int>(w.op)) + " not supported");
        }
        results.push_back(std::move(r));
    }
    return results;
}

void ServerProxy::commitEpoch(uint64_t epoch) {
    undo_.erase(undo_.begin(), undo_.upper_bound(epoch));
}

// FAILURE MODEL ONLY.  The number and kind of ORAM accesses issued here
// depend on the private undo records; the access-privacy theorem covers
// failure-free execution and says nothing about rollback traffic.
// Every step is idempotent (it checks the current state), so a record whose
// mutation never ran, or a rollback that is itself interrupted and repeated,
// still ends in the pre-epoch state.
void ServerProxy::rollbackTo(uint64_t epoch) {
    while (!undo_.empty() && undo_.rbegin()->first > epoch) {
        auto it = std::prev(undo_.end());
        for (auto u = it->second.rbegin(); u != it->second.rend(); ++u) {
            const bool present = posMapContains(u->key);
            if (u->kind == UndoRec::EXTRACTED || u->prev_existed) {
                // Restore (key -> prev_val, prev_tag).
                if (present) {
                    (void)oram_->access(u->key, OpType::READ, "");
                    (void)oram_->access(u->key, OpType::UPDATE, frameStored(u->prev_val));
                } else {
                    readDummy();
                    (void)oram_->access(u->key, OpType::INSERT, frameStored(u->prev_val));
                }
                unindexKey(u->key);
                indexTag(u->key, u->prev_tag);
            } else if (present) {
                // WRITTEN into an absent key: remove it again.
                (void)oram_->access(u->key, OpType::READ, "");
                (void)oram_->access(u->key, OpType::DELETE, "");
                unindexKey(u->key);
            }
        }
        undo_.erase(it);
    }
}

// ============================================================================
// Message handling
// ============================================================================
std::pair<ProxyOp, std::string> ServerProxy::handleSealed(ProxyOp op, const std::string& sealed) {
    if (!has_key_ || fixed_value_bytes_ == 0)
        throw std::runtime_error("ServerProxy: call setChannelKey() and setFixedValueBytes() first");
    const std::string plain = decryptBuffer(sealed, key_, op);   // throws on tampering

    switch (op) {
    case ProxyOp::BATCH_EXEC: {
        const uint64_t epoch = decodeEpoch(plain);
        std::vector<WireOp> ops = deserializeBatch(plain.substr(8), fixed_value_bytes_);
        std::vector<WireResult> results = executeBatch(epoch, ops);   // may throw (E_cap)
        return {ProxyOp::BATCH_REPLY,
                encryptBuffer(serializeBatchReply(results, fixed_value_bytes_), key_, ProxyOp::BATCH_REPLY)};
    }
    case ProxyOp::PROBE_POSMAP: {
        std::vector<ObjectProbe> probes = deserializeProbes(plain);
        fillProbesFromPosMap(probes);
        ProbeReplyHeader header;
        header.server_id   = server_id_;
        header.capacity    = remainingCapacity();
        header.is_ringoram = is_ringoram_;
        return {ProxyOp::PROBE_REPLY,
                encryptBuffer(serializeReply(header, probes), key_, ProxyOp::PROBE_REPLY)};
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
    case ProxyOp::ROLLBACK: {
        const uint64_t e = decodeEpoch(plain);
        rollbackTo(e);
        return {ProxyOp::ROLLBACK_ACK, encryptBuffer(encodeEpoch(e), key_, ProxyOp::ROLLBACK_ACK)};
    }
    default:
        throw std::runtime_error("ServerProxy: unexpected opcode " + std::to_string(static_cast<int>(op)));
    }
}

void ServerProxy::serveOneConnection() {
    netio_ = new emp::NetIO(nullptr, listen_port_);
    std::cout << "[ServerProxy " << server_id_ << "] query proxy connected on port "
              << listen_port_ << std::endl;
    while (true) {
        std::string payload;
        ProxyOp op;
        try {
            op = recvFramed(netio_, payload);
        } catch (...) {
            std::cout << "[ServerProxy " << server_id_ << "] recv failed / peer gone\n";
            break;
        }
        if (op == ProxyOp::CLOSE) break;
        try {
            auto reply = handleSealed(op, payload);
            sendFramed(netio_, reply.first, reply.second);
        } catch (const std::exception& ex) {
            // Authentication failure, E_cap, protocol error: close the session;
            // the query proxy will see the failure and enter recovery.
            std::cerr << "[ServerProxy " << server_id_ << "] " << ex.what() << "; closing\n";
            break;
        }
    }
    delete netio_;
    netio_ = nullptr;
}
