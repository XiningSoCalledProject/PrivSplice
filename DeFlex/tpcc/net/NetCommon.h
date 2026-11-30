#pragma once
// ============================================================================
// NetCommon.h — TCP plumbing for the multi-machine DeFlex / Obladi runs
// (10/25/26).  Plain POSIX sockets, length-framed binary messages.
//
// Frame: [u32 body_len][u8 type][u32 shard][body ...]   (little endian)
// One TCP connection per (QP, node) pair carries the messages of every shard
// of that node; per-shard order is kept by both ends.
// ============================================================================
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>

namespace dxnet {

enum class MsgType : uint8_t {
    SHARD_MSG = 1,     // QP -> node: one sealed DeFlex message for a shard; node -> QP: its reply
    CREATE_SHARD = 2,  // QP -> node: create (and bulk-load) a shard
    FLUSH = 3,         // QP -> node: epoch write-back of every ring shard of the node
    PEEK = 4,          // test only: value of one key on one shard
    DUMP = 5,          // test only: every (key, value) of every shard of the node
    STATS = 6,         // peak stash etc.
    SHUTDOWN = 7,
    EXPORT_SHARD = 8,  // (11/08/26) QP -> node: drain + read EVERY slot of a shard, reply all (key, framed value), drop the shard
    LOAD_SHARD = 9,    // (11/08/26) QP -> node: (re)build a shard from (key, framed value) records (repartitioning)
    ST_INIT = 20,      // Obladi storage: allocate (u64 buckets, u32 slots per bucket, u32 slot bytes)
    ST_READ = 21,      // Obladi storage: slots by loc -> their bytes (random bytes for a dummy)
    ST_WRITE = 22,     // Obladi storage: whole buckets (blocks kept, dummies dropped)
    ERROR = 255,       // node -> QP: the request failed (body = message)
};

inline void putU8(std::string& o, uint8_t v) { o.push_back(char(v)); }
inline void putU32(std::string& o, uint32_t v) { for (int i = 0; i < 4; ++i) o.push_back(char((v >> (8 * i)) & 0xFF)); }
inline void putU64(std::string& o, uint64_t v) { for (int i = 0; i < 8; ++i) o.push_back(char((v >> (8 * i)) & 0xFF)); }
inline void putF64(std::string& o, double d) { uint64_t v; std::memcpy(&v, &d, 8); putU64(o, v); }
inline void putStr(std::string& o, const std::string& s) { putU32(o, uint32_t(s.size())); o += s; }

struct Reader {
    const std::string& s;
    size_t p = 0;
    explicit Reader(const std::string& x, size_t off = 0) : s(x), p(off) {}
    void need(size_t n) const { if (p + n > s.size()) throw std::runtime_error("dxnet: truncated message"); }
    uint8_t u8() { need(1); return uint8_t(s[p++]); }
    uint32_t u32() { need(4); uint32_t v = 0; for (int i = 0; i < 4; ++i) v |= uint32_t(uint8_t(s[p++])) << (8 * i); return v; }
    uint64_t u64() { need(8); uint64_t v = 0; for (int i = 0; i < 8; ++i) v |= uint64_t(uint8_t(s[p++])) << (8 * i); return v; }
    double f64() { uint64_t v = u64(); double d; std::memcpy(&d, &v, 8); return d; }
    std::string str() { const uint32_t n = u32(); need(n); std::string r = s.substr(p, n); p += n; return r; }
    std::string rest() { std::string r = s.substr(p); p = s.size(); return r; }
};

inline void tune(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    int buf = 8 << 20;
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buf, sizeof(buf));
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &buf, sizeof(buf));
}

inline void sendAll(int fd, const char* p, size_t n) {
    while (n > 0) {
        const ssize_t w = ::send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0) { if (errno == EINTR) continue; throw std::runtime_error(std::string("dxnet: send: ") + std::strerror(errno)); }
        p += w; n -= size_t(w);
    }
}
inline bool recvAll(int fd, char* p, size_t n) {   // false = orderly close before any byte
    size_t got = 0;
    while (got < n) {
        const ssize_t r = ::recv(fd, p + got, n - got, 0);
        if (r == 0) { if (got == 0) return false; throw std::runtime_error("dxnet: connection closed mid-message"); }
        if (r < 0) { if (errno == EINTR) continue; throw std::runtime_error(std::string("dxnet: recv: ") + std::strerror(errno)); }
        got += size_t(r);
    }
    return true;
}

struct Frame { MsgType type = MsgType::ERROR; uint32_t shard = 0; std::string body; };

inline std::string encodeFrame(MsgType t, uint32_t shard, const std::string& body) {
    std::string f;
    f.reserve(9 + body.size());
    putU32(f, uint32_t(5 + body.size()));
    putU8(f, uint8_t(t));
    putU32(f, shard);
    f += body;
    return f;
}
inline bool readFrame(int fd, Frame& out) {
    char hdr[9];
    if (!recvAll(fd, hdr, 4)) return false;
    uint32_t len = 0;
    for (int i = 0; i < 4; ++i) len |= uint32_t(uint8_t(hdr[i])) << (8 * i);
    if (len < 5) throw std::runtime_error("dxnet: bad frame length");
    if (!recvAll(fd, hdr + 4, 5)) throw std::runtime_error("dxnet: connection closed mid-frame");
    out.type = MsgType(uint8_t(hdr[4]));
    out.shard = 0;
    for (int i = 0; i < 4; ++i) out.shard |= uint32_t(uint8_t(hdr[5 + i])) << (8 * i);
    out.body.resize(len - 5);                          // read straight into the body (no copy)
    if (len > 5 && !recvAll(fd, &out.body[0], len - 5)) throw std::runtime_error("dxnet: connection closed mid-frame");
    return true;
}

inline int connectTo(const std::string& host, int port, int retries = 50) {
    for (int attempt = 0;; ++attempt) {
        addrinfo hints{}, *res = nullptr;
        hints.ai_family = AF_INET; hints.ai_socktype = SOCK_STREAM;
        if (getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res) != 0 || !res)
            throw std::runtime_error("dxnet: cannot resolve " + host);
        const int fd = ::socket(res->ai_family, res->ai_socktype, res->ai_protocol);
        const int rc = ::connect(fd, res->ai_addr, res->ai_addrlen);
        freeaddrinfo(res);
        if (rc == 0) { tune(fd); return fd; }
        ::close(fd);
        if (attempt >= retries) throw std::runtime_error("dxnet: cannot connect to " + host + ":" + std::to_string(port));
        ::usleep(200 * 1000);
    }
}
// Listening socket on `port` (0 = any free port; the bound port is returned in *bound).
inline int listenOn(int port, int* bound = nullptr) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in a{};
    a.sin_family = AF_INET; a.sin_addr.s_addr = htonl(INADDR_ANY); a.sin_port = htons(uint16_t(port));
    if (::bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof(a)) != 0)
        throw std::runtime_error("dxnet: bind port " + std::to_string(port) + ": " + std::strerror(errno));
    if (::listen(fd, 16) != 0) throw std::runtime_error("dxnet: listen failed");
    if (bound) {
        socklen_t l = sizeof(a);
        getsockname(fd, reinterpret_cast<sockaddr*>(&a), &l);
        *bound = ntohs(a.sin_port);
    }
    return fd;
}

}  // namespace dxnet
