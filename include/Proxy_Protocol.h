//
// Proxy_Protocol.h
//
// Shared wire definitions between Query_Proxy and Server_Proxy.
//
// Changes for the DeFlex proof (v8.3):
//   * Resolve (A8): every epoch the query proxy broadcasts ONE probe list of
//     fixed length L_q to ALL server proxies.  A probe is a KEY (client query),
//     a TAG (sweep handle) or a DUMMY (padding).  Each server proxy answers
//     found/server_id/key/tag for what it owns.
//   * Batch ops gain EXTRACT (read + remove from this shard; the record moves
//     into the QP stash) and WRITE (eviction write of a stash record), both
//     carrying the record's 64-bit handle tag.  Dummy ops carry the opcode of
//     the real op they imitate.
//   * TAG_ASSIGN: one-time bootstrap message assigning handle tags to records
//     pre-loaded on a shard.
//
// CONFIDENTIALITY / FIXED SIZES (proof A2):
//   * every payload is sealed with AES-256-GCM (OpenSSL) under a key shared
//     by the query proxy and all server proxies; the frame opcode is bound as
//     associated data, so a payload cannot be replayed as another message type;
//   * every value travels in a FIXED-SIZE slot ([len:4][data][zero pad]), so a
//     batch's length depends only on its op count, never on op types, keys,
//     dummy flags or value lengths.
// Timing is NOT handled here (see A2 timing in the proof / CHANGES note).
//

#ifndef PROXY_PROTOCOL_H
#define PROXY_PROTOCOL_H

#include <cstdint>
#include <cstring>
#include <string>
#include <utility>
#include <vector>
#include <array>
#include <stdexcept>
#include <arpa/inet.h>   // htonl / ntohl
#include <openssl/evp.h>
#include <openssl/rand.h>

// ---- fixed-width helpers (network byte order) ------------------------------
inline void wireU8(std::string& o, uint8_t v)   { o.push_back(static_cast<char>(v)); }
inline void wireU32(std::string& o, uint32_t v) { uint32_t n = htonl(v); o.append(reinterpret_cast<const char*>(&n), 4); }
inline void wireU64(std::string& o, uint64_t v) { wireU32(o, static_cast<uint32_t>(v >> 32)); wireU32(o, static_cast<uint32_t>(v)); }
inline bool readU8(const char*& p, const char* e, uint8_t& v)   { if (e - p < 1) return false; v = static_cast<uint8_t>(*p); p += 1; return true; }
inline bool readU32(const char*& p, const char* e, uint32_t& v) { if (e - p < 4) return false; uint32_t n; std::memcpy(&n, p, 4); p += 4; v = ntohl(n); return true; }
inline bool readU64(const char*& p, const char* e, uint64_t& v) { uint32_t hi, lo; if (!readU32(p, e, hi) || !readU32(p, e, lo)) return false; v = (static_cast<uint64_t>(hi) << 32) | lo; return true; }

// ============================================================================
// ObjectProbe — one Resolve entry.
// ============================================================================
enum class ProbeKind : uint8_t { KEY = 0, TAG = 1, DUMMY = 2 };

struct ObjectProbe {
    ProbeKind kind      = ProbeKind::KEY;
    uint32_t  key       = 0;      // KEY: the key asked for; reply: owner's key
    uint64_t  tag       = 0;      // TAG: the handle asked for; reply: owner's tag
    bool      found     = false;  // set by the owning server proxy
    uint32_t  server_id = 0;      // set by the owning server proxy
};
static constexpr uint32_t PROBE_WIRE_BYTES = 1 + 4 + 8 + 1 + 4;   // 18

// ============================================================================
// ProbeReplyHeader — one per shard reply.
//   capacity : REMAINING real-slot capacity.  Used by the query proxy ONLY to
//              detect the capacity failure event E_cap (abort) at eviction;
//              never as an input to placement or scheduling (A8 R3).
// ============================================================================
struct ProbeReplyHeader {
    uint32_t server_id   = 0;
    uint32_t capacity    = 0;
    bool     is_ringoram = false;
};
static constexpr uint32_t REPLY_HEADER_WIRE_BYTES = 4 + 4 + 1;  // 9

// ============================================================================
// Opcodes on the query <-> server proxy link.
// ============================================================================
enum class ProxyOp : int8_t {
    PROBE_POSMAP     = 20,
    PROBE_REPLY      = 21,
    TAG_ASSIGN       = 22,   // bootstrap: [(key, tag)] for pre-loaded records
    TAG_ASSIGN_ACK   = 23,
    EPOCH_COMMIT     = 24,   // [epoch:8]  QP checkpoint of `epoch` is durable
    EPOCH_COMMIT_ACK = 25,
    ROLLBACK         = 26,   // [epoch:8]  undo every mutation of epochs > epoch
    ROLLBACK_ACK     = 27,
    CHECKPOINT_BLOB  = 30,   // never sent: AAD label for the QP checkpoint file
    INTENT_BLOB      = 31,   // never sent: AAD label for the QP epoch-intent file
    GROW             = 40,   // (11/05/26) [epoch:8]  growth step start: append one leaf level
    GROW_ACK         = 41,
    SETTLE           = 42,   // (11/05/26) [epoch:8][n:4]  n settling evictions
    SETTLE_ACK       = 43,
    BATCH_EXEC       = 48,   // [epoch:8][batch]
    BATCH_REPLY      = 49,
    CLOSE            = -1,
};

// Key reserved for the dummy block every server proxy stores (dummy accesses
// read a block that really exists, exercising the same RingORAM code path as a
// real access).  Client queries on this key are rejected.
static constexpr uint32_t kReservedDummyKey = 0xFFFFFFFFu;

inline std::string encodeEpoch(uint64_t e) {
    std::string o;
    for (int i = 7; i >= 0; --i) o.push_back(static_cast<char>(e >> (8 * i)));
    return o;
}
inline uint64_t decodeEpoch(const std::string& s) {
    if (s.size() < 8) throw std::runtime_error("decodeEpoch: short payload");
    uint64_t e = 0;
    for (int i = 0; i < 8; ++i) e = (e << 8) | static_cast<uint8_t>(s[i]);
    return e;
}

// Batch op codes.  0-3 are the legacy direct ops (still executed by the
// server proxy for tooling, but no longer emitted by the query proxy).
enum class WireOpCode : uint8_t {
    READ = 0, UPDATE = 1, INSERT = 2, DELETE = 3,
    EXTRACT = 4,   // access: read the record and remove it from this shard
    WRITE   = 5,   // eviction: store a stash record on this shard
    RETAIN_READ  = 6,  // (v8.9) access, record stays: read it in place (backend READ)
    RETAIN_WRITE = 7,  // (v8.9) access, record stays: write the epoch's final value in place (backend UPDATE)
};

// ---- fixed-size value slot: [len:4][data:len][zero pad] = 4 + slot bytes ----
inline void wireValue(std::string& o, const std::string& v, uint32_t slot) {
    if (slot == 0) throw std::runtime_error("wireValue: value slot size must be > 0 (A2)");
    if (v.size() > slot) throw std::runtime_error("wireValue: value larger than the fixed slot");
    wireU32(o, static_cast<uint32_t>(v.size()));
    o.append(v);
    o.append(slot - v.size(), '\0');
}
inline bool readValue(const char*& p, const char* e, std::string& v, uint32_t slot) {
    uint32_t len = 0;
    if (!readU32(p, e, len) || len > slot || e - p < static_cast<long>(slot)) return false;
    v.assign(p, len);
    p += slot;
    return true;
}

// ============================================================================
// Batch: [count:4] then count * [op:1][is_dummy:1][key:4][tag:8][value slot]
// Length = 4 + count * (14 + 4 + slot): a function of count only.
// ============================================================================
struct WireOp {
    uint8_t     op       = 0;
    bool        is_dummy = false;
    uint32_t    key      = 0;
    uint64_t    tag      = 0;
    std::string val;
};

inline std::string serializeBatch(const std::vector<WireOp>& ops, uint32_t slot) {
    std::string out;
    wireU32(out, static_cast<uint32_t>(ops.size()));
    for (const auto& w : ops) {
        wireU8(out, w.op);
        wireU8(out, w.is_dummy ? 1u : 0u);
        wireU32(out, w.key);
        wireU64(out, w.tag);
        wireValue(out, w.val, slot);
    }
    return out;
}

inline std::vector<WireOp> deserializeBatch(const std::string& buf, uint32_t slot) {
    std::vector<WireOp> ops;
    const char* p = buf.data();
    const char* e = buf.data() + buf.size();
    uint32_t cnt = 0;
    if (!readU32(p, e, cnt)) return ops;
    for (uint32_t i = 0; i < cnt; ++i) {
        WireOp w;
        uint8_t dmy = 0;
        if (!readU8(p, e, w.op) || !readU8(p, e, dmy) || !readU32(p, e, w.key) ||
            !readU64(p, e, w.tag) || !readValue(p, e, w.val, slot)) break;
        w.is_dummy = (dmy != 0);
        ops.push_back(std::move(w));
    }
    return ops;
}

// Batch reply: [count:4] then count * [key:4][tag:8][value slot].
// For a real EXTRACT, val is the record value and tag its handle; dummies
// report key = 0, tag = 0.
struct WireResult { uint32_t key = 0; uint64_t tag = 0; std::string val; };

inline std::string serializeBatchReply(const std::vector<WireResult>& results, uint32_t slot) {
    std::string out;
    wireU32(out, static_cast<uint32_t>(results.size()));
    for (const auto& r : results) {
        wireU32(out, r.key);
        wireU64(out, r.tag);
        wireValue(out, r.val, slot);
    }
    return out;
}

inline std::vector<WireResult> deserializeBatchReply(const std::string& buf, uint32_t slot) {
    std::vector<WireResult> results;
    const char* p = buf.data();
    const char* e = buf.data() + buf.size();
    uint32_t cnt = 0;
    if (!readU32(p, e, cnt)) return results;
    for (uint32_t i = 0; i < cnt; ++i) {
        WireResult r;
        if (!readU32(p, e, r.key) || !readU64(p, e, r.tag) || !readValue(p, e, r.val, slot)) break;
        results.push_back(std::move(r));
    }
    return results;
}

// ============================================================================
// Probe list and reply.
// ============================================================================
inline std::string serializeProbes(const std::vector<ObjectProbe>& probes) {
    std::string out;
    out.reserve(probes.size() * PROBE_WIRE_BYTES);
    for (const auto& p : probes) {
        wireU8(out, static_cast<uint8_t>(p.kind));
        wireU32(out, p.key);
        wireU64(out, p.tag);
        wireU8(out, p.found ? 1u : 0u);
        wireU32(out, p.server_id);
    }
    return out;
}

inline std::vector<ObjectProbe> deserializeProbes(const std::string& buf) {
    std::vector<ObjectProbe> probes;
    const char* p = buf.data();
    const char* e = buf.data() + buf.size();
    while (e - p >= static_cast<long>(PROBE_WIRE_BYTES)) {
        ObjectProbe o;
        uint8_t kind = 0, fnd = 0;
        readU8(p, e, kind);
        readU32(p, e, o.key);
        readU64(p, e, o.tag);
        readU8(p, e, fnd);
        readU32(p, e, o.server_id);
        o.kind  = static_cast<ProbeKind>(kind);
        o.found = (fnd != 0);
        probes.push_back(o);
    }
    return probes;
}

inline std::string serializeReplyHeader(const ProbeReplyHeader& h) {
    std::string out;
    wireU32(out, h.server_id);
    wireU32(out, h.capacity);
    wireU8(out, h.is_ringoram ? 1u : 0u);
    return out;
}

inline std::string serializeReply(const ProbeReplyHeader& h,
                                  const std::vector<ObjectProbe>& probes) {
    return serializeReplyHeader(h) + serializeProbes(probes);
}

inline bool deserializeReply(const std::string& buf, ProbeReplyHeader& h,
                             std::vector<ObjectProbe>& probes) {
    if (buf.size() < REPLY_HEADER_WIRE_BYTES) return false;
    const char* p = buf.data();
    const char* e = buf.data() + buf.size();
    uint8_t rng = 0;
    readU32(p, e, h.server_id);
    readU32(p, e, h.capacity);
    readU8(p, e, rng);
    h.is_ringoram = (rng != 0);
    probes = deserializeProbes(buf.substr(REPLY_HEADER_WIRE_BYTES));
    return true;
}

// ============================================================================
// Bootstrap tag assignment: [count:4] then count * [key:4][tag:8].
// ============================================================================
inline std::string serializeTagAssign(const std::vector<std::pair<uint32_t, uint64_t>>& kt) {
    std::string out;
    wireU32(out, static_cast<uint32_t>(kt.size()));
    for (const auto& x : kt) { wireU32(out, x.first); wireU64(out, x.second); }
    return out;
}

inline std::vector<std::pair<uint32_t, uint64_t>> deserializeTagAssign(const std::string& buf) {
    std::vector<std::pair<uint32_t, uint64_t>> kt;
    const char* p = buf.data();
    const char* e = buf.data() + buf.size();
    uint32_t cnt = 0;
    if (!readU32(p, e, cnt)) return kt;
    for (uint32_t i = 0; i < cnt; ++i) {
        uint32_t k; uint64_t t;
        if (!readU32(p, e, k) || !readU64(p, e, t)) break;
        kt.push_back({k, t});
    }
    return kt;
}

// ============================================================================
// AES-256-GCM channel encryption.
//   sealed = nonce(12) || ciphertext(|plain|) || tag(16);  AAD = opcode byte.
// Nonces are 96-bit random (RAND_bytes): rotate the key well before 2^32
// messages.  Key distribution between the proxies is out of scope here.
// ============================================================================
using ChannelKey = std::array<uint8_t, 32>;
static constexpr size_t GCM_NONCE_BYTES = 12;
static constexpr size_t GCM_TAG_BYTES   = 16;

inline std::string encryptBuffer(const std::string& plain, const ChannelKey& key, ProxyOp op) {
    unsigned char nonce[GCM_NONCE_BYTES];
    if (RAND_bytes(nonce, sizeof(nonce)) != 1) throw std::runtime_error("encryptBuffer: RAND_bytes failed");
    std::string out(reinterpret_cast<const char*>(nonce), GCM_NONCE_BYTES);
    out.resize(GCM_NONCE_BYTES + plain.size() + GCM_TAG_BYTES);
    EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
    if (!ctx) throw std::runtime_error("encryptBuffer: ctx");
    int len = 0, ok = 1;
    const unsigned char aad = static_cast<unsigned char>(static_cast<int8_t>(op));
    ok &= EVP_EncryptInit_ex(ctx, EVP_aes_256_gcm(), nullptr, nullptr, nullptr);
    ok &= EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_IVLEN, GCM_NONCE_BYTES, nullptr);
    ok &= EVP_EncryptInit_ex(ctx, nullptr, nullptr, key.data(), nonce);
    ok &= EVP_EncryptUpdate(ctx, nullptr, &len, &aad, 1);
    unsigned char* ct = reinterpret_cast<unsigned char*>(&out[GCM_NONCE_BYTES]);
    if (!plain.empty())
        ok &= EVP_EncryptUpdate(ctx, ct, &len, reinterpret_cast<const unsigned char*>(plain.data()),
                                static_cast<int>(plain.size()));
    ok &= EVP_EncryptFinal_ex(ctx, ct + plain.size(), &len);
    ok &= EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, GCM_TAG_BYTES,
                              &out[GCM_NONCE_BYTES + plain.size()]);
    EVP_CIPHER_CTX_free(ctx);
    if (!ok) throw std::runtime_error("encryptBuffer: AES-GCM failure");
    return out;
}

inline std::string decryptBuffer(const std::string& sealed, const ChannelKey& key, ProxyOp op) {
    if (sealed.size() < GCM_NONCE_BYTES + GCM_TAG_BYTES)
        throw std::runtime_error("decryptBuffer: message too short");
    const size_t n = sealed.size() - GCM_NONCE_BYTES - GCM_TAG_BYTES;
    std::string plain(n, '\0');
    EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
    if (!ctx) throw std::runtime_error("decryptBuffer: ctx");
    int len = 0, ok = 1;
    const unsigned char aad = static_cast<unsigned char>(static_cast<int8_t>(op));
    const unsigned char* nonce = reinterpret_cast<const unsigned char*>(sealed.data());
    ok &= EVP_DecryptInit_ex(ctx, EVP_aes_256_gcm(), nullptr, nullptr, nullptr);
    ok &= EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_IVLEN, GCM_NONCE_BYTES, nullptr);
    ok &= EVP_DecryptInit_ex(ctx, nullptr, nullptr, key.data(), nonce);
    ok &= EVP_DecryptUpdate(ctx, nullptr, &len, &aad, 1);
    if (n > 0)
        ok &= EVP_DecryptUpdate(ctx, reinterpret_cast<unsigned char*>(&plain[0]), &len,
                                reinterpret_cast<const unsigned char*>(sealed.data() + GCM_NONCE_BYTES),
                                static_cast<int>(n));
    ok &= EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, GCM_TAG_BYTES,
                              const_cast<char*>(sealed.data() + GCM_NONCE_BYTES + n));
    const int fin = EVP_DecryptFinal_ex(ctx, reinterpret_cast<unsigned char*>(&plain[0]) + n, &len);
    EVP_CIPHER_CTX_free(ctx);
    if (!ok || fin <= 0) throw std::runtime_error("decryptBuffer: authentication failed");
    return plain;
}

#endif // PROXY_PROTOCOL_H
