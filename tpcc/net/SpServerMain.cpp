// deflex_sp_server — one SP node of a multi-machine DeFlex run (10/25/26).
//
//   deflex_sp_server --port 7100
//
// Hosts the shards the QP assigns to it: each shard = SP (PathServerProxy) +
// its ORAM storage on this machine (SP and storage co-located; the SP is the
// trusted part, e.g. in a TEE).  Serves one QP connection at a time; when the
// QP disconnects every shard is dropped and the next run can connect.
#include "NetCommon.h"
#include "ShardHost.h"

#include "DxThreadPool.h"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <thread>

using namespace dxnet;

namespace {

constexpr uint32_t kNode = 0xFFFFFFFFu;

struct Conn {
    int fd = -1;
    std::mutex wmu;
    void reply(MsgType t, uint32_t shard, const std::string& head, const std::string& body = std::string()) {
        std::string hdr;
        putU32(hdr, uint32_t(5 + head.size() + body.size()));
        putU8(hdr, uint8_t(t));
        putU32(hdr, shard);
        std::lock_guard<std::mutex> g(wmu);
        sendAll(fd, hdr.data(), hdr.size());
        if (!head.empty()) sendAll(fd, head.data(), head.size());
        if (!body.empty()) sendAll(fd, body.data(), body.size());
    }
    void error(uint32_t shard, const std::string& what) {
        try { reply(MsgType::ERROR, shard, what); } catch (...) {}
    }
};

void serve(int fd) {
    auto conn = std::make_shared<Conn>();
    conn->fd = fd;
    ShardHost host;
    std::atomic<int> inflight_node{0};
    uint64_t msgs = 0;
    const auto t0 = std::chrono::steady_clock::now();
    try {
        Frame f;
        while (readFrame(fd, f)) {
            ++msgs;
            const uint32_t sid = f.shard;
            switch (f.type) {
            case MsgType::SHARD_MSG: {
                HostShard* s = host.find(sid);
                if (!s) { conn->error(sid, "unknown shard " + std::to_string(sid)); break; }
                auto body = std::make_shared<std::string>(std::move(f.body));
                host.post(*s, [conn, &host, s, sid, body] {
                    try {
                        if (body->empty()) throw std::runtime_error("empty shard message");
                        const ProxyOp op = ProxyOp(int8_t(uint8_t((*body)[0])));
                        const std::string sealed = body->substr(1);
                        Delta d;
                        auto r = host.handle(*s, op, sealed, d);
                        std::string head;
                        putU8(head, uint8_t(int8_t(r.first)));
                        putF64(head, d.ms);
                        putU64(head, d.rr); putU64(head, d.wr); putU64(head, d.sr); putU64(head, d.sw); putU64(head, d.peak_stash);
                        conn->reply(MsgType::SHARD_MSG, sid, head, r.second);
                    } catch (const std::exception& e) { conn->error(sid, e.what()); }
                });
                break;
            }
            case MsgType::CREATE_SHARD: {
                HostShard& s = host.get(sid);
                auto body = std::make_shared<std::string>(std::move(f.body));
                host.post(s, [conn, &s, sid, body] {
                    try {
                        Reader r(*body);
                        const ShardSpec spec = ShardSpec::get(r);
                        const uint32_t n = r.u32();
                        std::vector<std::pair<uint32_t, std::string>> recs;
                        recs.reserve(n);
                        for (uint32_t i = 0; i < n; ++i) { const uint32_t k = r.u32(); recs.push_back({k, r.str()}); }
                        body->clear(); body->shrink_to_fit();
                        ShardHost::build(s, sid, spec, recs);
                        conn->reply(MsgType::CREATE_SHARD, sid, std::string());
                    } catch (const std::exception& e) { conn->error(sid, e.what()); }
                });
                break;
            }
            case MsgType::EXPORT_SHARD: {      // (11/08/26) repartitioning: every record of the shard, then drop it
                HostShard* s = host.find(sid);
                if (!s) { conn->error(sid, "EXPORT_SHARD: unknown shard " + std::to_string(sid)); break; }
                host.post(*s, [conn, s, sid] {
                    try {
                        auto o = ShardHost::exportAndDrop(*s);
                        size_t n = 0;
                        for (const auto& r : o.recs) n += 8 + r.second.size();
                        std::string out;
                        out.reserve(28 + n);
                        putF64(out, o.ms); putU64(out, o.slot_reads); putU64(out, o.slot_writes);
                        putU32(out, uint32_t(o.recs.size()));
                        for (auto& r : o.recs) { putU32(out, r.first); putStr(out, r.second); std::string().swap(r.second); }
                        o.recs.clear(); o.recs.shrink_to_fit();
                        conn->reply(MsgType::EXPORT_SHARD, sid, out);
                    } catch (const std::exception& e) { conn->error(sid, e.what()); }
                });
                break;
            }
            case MsgType::LOAD_SHARD: {        // (11/08/26) repartitioning: rebuild from framed records
                HostShard& s = host.get(sid);
                auto body = std::make_shared<std::string>(std::move(f.body));
                host.post(s, [conn, &s, sid, body] {
                    try {
                        Reader r(*body);
                        const ShardSpec spec = ShardSpec::get(r);
                        const uint32_t n = r.u32();
                        std::vector<std::pair<uint32_t, std::string>> recs;
                        recs.reserve(n);
                        for (uint32_t i = 0; i < n; ++i) { const uint32_t k = r.u32(); recs.push_back({k, r.str()}); }
                        body->clear(); body->shrink_to_fit();
                        const uint64_t w = ShardHost::buildFramed(s, sid, spec, recs);
                        std::string h; putU64(h, w);
                        conn->reply(MsgType::LOAD_SHARD, sid, h);
                    } catch (const std::exception& e) { conn->error(sid, e.what()); }
                });
                break;
            }
            case MsgType::FLUSH: {
                // every reply of the epoch has reached the QP before it sends FLUSH,
                // so no shard handler is running; run it off the reader thread anyway
                const bool async = !f.body.empty() && f.body[0] != 0;
                ++inflight_node;
                DxThreadPool::global().submit([conn, &host, async, &inflight_node] {
                    try {
                        const auto o = host.flushAll(async);
                        std::string h; putF64(h, o.ms); putU64(h, o.slots); putU64(h, o.rounds);
                        conn->reply(MsgType::FLUSH, kNode, h);
                    } catch (const std::exception& e) { conn->error(kNode, e.what()); }
                    --inflight_node;
                });
                break;
            }
            case MsgType::PEEK: {
                Reader r(f.body);
                const uint32_t n = r.u32();
                std::string out;
                putU32(out, n);
                for (uint32_t i = 0; i < n; ++i) {
                    std::string v;
                    const bool has = host.peek(r.u32(), v);
                    putU8(out, has ? 1 : 0);
                    if (has) putStr(out, v);
                }
                conn->reply(MsgType::PEEK, kNode, out);
                break;
            }
            case MsgType::STATS: {
                std::string h; putU64(h, host.peakStash()); putU64(h, host.size());
                conn->reply(MsgType::STATS, kNode, h);
                break;
            }
            case MsgType::SHUTDOWN:
                host.waitAll();
                conn->reply(MsgType::SHUTDOWN, kNode, std::string());
                break;
            default:
                conn->error(sid, "unknown message type " + std::to_string(int(f.type)));
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "[sp] connection error: " << e.what() << "\n";
    }
    while (inflight_node.load() > 0) std::this_thread::yield();
    const size_t n = host.size();
    host.clear();                       // waits for queued handlers + background write-backs
    ::close(fd);
    const double s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    std::cerr << "[sp] QP disconnected: " << n << " shards dropped, " << msgs << " messages in " << s << " s\n";
}

}  // namespace

int main(int argc, char** argv) {
    int port = 7100;
    for (int i = 1; i + 1 < argc; ++i)
        if (!std::strcmp(argv[i], "--port")) port = std::atoi(argv[++i]);
    int bound = 0;
    const int lfd = listenOn(port, &bound);
    std::cerr << "[sp] deflex_sp_server listening on port " << bound << ", " << DxThreadPool::global().size()
              << " pool threads, " << DxThreadPool::background().size() << " background threads\n";
    for (;;) {
        sockaddr_in a{};
        socklen_t l = sizeof(a);
        const int fd = ::accept(lfd, reinterpret_cast<sockaddr*>(&a), &l);
        if (fd < 0) { if (errno == EINTR) continue; std::perror("accept"); return 1; }
        tune(fd);
        char ip[64];
        inet_ntop(AF_INET, &a.sin_addr, ip, sizeof(ip));
        std::cerr << "[sp] QP connected from " << ip << "\n";
        serve(fd);
    }
}
