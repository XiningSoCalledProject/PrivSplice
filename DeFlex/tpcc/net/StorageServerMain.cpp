// obladi_storage_server — the untrusted ORAM storage of the multi-machine
// Obladi baseline (10/25/26).
//
//   obladi_storage_server --port 7200
//
// Holds the Ring ORAM buckets of one RingCore (tpcc_obladi --storage host:port).
// READ: the requested slots (one request = the batch's read round).
// WRITE: whole buckets (one request = the epoch's write-back).
// Slots holding a block are kept; dummy slots are received in full and
// dropped (memory), and a read of a slot holding no block returns slot_bytes
// of random bytes - so the bytes on the wire are those of a server storing
// every slot.  One store shared by the proxy's parallel connections (dropped when all close).
#include "NetCommon.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <random>
#include <string>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

using namespace dxnet;

namespace {

// One store for the proxy's K connections: bucket b is only ever touched by
// connection b mod K (client side), so connections never share a bucket.
// ST_INIT (connection 0, before any other request) re-creates it.
struct Store {
    uint64_t buckets = 0;
    uint32_t slots = 0, slot_bytes = 0;
    std::vector<std::vector<std::pair<uint32_t, std::string>>> bk;   // per bucket: (slot, ciphertext) of blocks
    std::string noise;                                               // random bytes served for dummies

    void init(uint64_t b, uint32_t s, uint32_t sb) {
        buckets = b; slots = s; slot_bytes = sb;
        bk.clear(); bk.shrink_to_fit(); bk.resize(b);
        noise.resize(size_t(8) << 20);
        std::mt19937_64 g(12345);
        for (size_t i = 0; i + 8 <= noise.size(); i += 8) { const uint64_t x = g(); std::memcpy(&noise[i], &x, 8); }
    }
    void readSlot(uint64_t loc, std::string& out, std::mt19937_64& rng) {
        const uint64_t b = loc / slots;
        const uint32_t s = uint32_t(loc % slots);
        if (b < bk.size())
            for (const auto& e : bk[b]) if (e.first == s) { putStr(out, e.second); return; }
        const size_t off = size_t(rng() % (noise.size() - slot_bytes));
        putU32(out, slot_bytes);
        out.append(noise, off, slot_bytes);
    }
};

std::mutex g_mu;
std::map<uint64_t, std::shared_ptr<Store>> g_sessions;   // proxy session -> its store (shared by its connections)

struct ConnStats {
    std::mt19937_64 rng;
    uint64_t reads = 0, writes = 0, slots_read = 0, slots_written = 0, bytes_in = 0, bytes_out = 0;
    double read_ms = 0, write_ms = 0;
};

void serve(int fd, int conn_no) {
    std::shared_ptr<Store> sp;
    uint64_t session = 0;
    ConnStats cs;
    cs.rng.seed(uint64_t(conn_no) * 7919 + 1);
    const auto t_conn = std::chrono::steady_clock::now();
    auto reply = [&](MsgType t, uint32_t id, const std::string& body) {
        std::string hdr;
        putU32(hdr, uint32_t(5 + body.size())); putU8(hdr, uint8_t(t)); putU32(hdr, id);
        sendAll(fd, hdr.data(), hdr.size());
        if (!body.empty()) sendAll(fd, body.data(), body.size());
        cs.bytes_out += hdr.size() + body.size();
    };
    try {
        Frame f;
        while (readFrame(fd, f)) {
            cs.bytes_in += 9 + f.body.size();
            const auto t0 = std::chrono::steady_clock::now();
            try {
                Reader r(f.body);
                if (f.type != MsgType::ST_INIT && !sp) throw std::runtime_error("request before ST_INIT");
                static Store kNone;                // only for ST_INIT, which does not use it
                Store& st = sp ? *sp : kNone;
                switch (f.type) {
                case MsgType::ST_INIT: {           // first message of every connection
                    session = r.u64();
                    const bool create = r.u8() != 0;
                    const uint64_t b = r.u64(); const uint32_t s = r.u32(), sb = r.u32();
                    {
                        std::lock_guard<std::mutex> g(g_mu);
                        auto& e = g_sessions[session];
                        if (create || !e) { e = std::make_shared<Store>(); e->init(b, s, sb); }
                        sp = e;
                    }
                    if (create) std::cerr << "[storage] session " << session << ": " << b << " buckets x " << s << " slots, slot " << sb << " B\n";
                    reply(MsgType::ST_INIT, f.shard, std::string());
                    break;
                }
                case MsgType::ST_READ: {
                    const uint32_t n = r.u32();
                    std::string out;
                    out.reserve(4 + size_t(n) * (4 + st.slot_bytes));
                    putU32(out, n);
                    for (uint32_t i = 0; i < n; ++i) st.readSlot(r.u64(), out, cs.rng);
                    ++cs.reads; cs.slots_read += n;
                    reply(MsgType::ST_READ, f.shard, out);
                    cs.read_ms += std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
                    break;
                }
                case MsgType::ST_WRITE: {
                    const bool merge = r.u8() != 0;
                    const uint32_t n = r.u32();
                    for (uint32_t i = 0; i < n; ++i) {
                        const uint32_t b = r.u32(), ns = r.u32();
                        if (b >= st.bk.size()) throw std::runtime_error("bucket out of range");
                        r.need(ns);
                        const std::string real = f.body.substr(r.p, ns);
                        r.p += ns;
                        auto& B = st.bk[b];
                        if (!merge) B.clear();
                        for (uint32_t s = 0; s < ns; ++s) {
                            const uint32_t len = r.u32();
                            r.need(len);
                            if (real[s]) {
                                if (merge) for (auto it = B.begin(); it != B.end(); ++it) if (it->first == s) { B.erase(it); break; }
                                B.emplace_back(s, f.body.substr(r.p, len));
                            }
                            r.p += len;
                        }
                        cs.slots_written += ns;
                    }
                    ++cs.writes;
                    reply(MsgType::ST_WRITE, f.shard, std::string());
                    cs.write_ms += std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
                    break;
                }
                default:
                    reply(MsgType::ERROR, f.shard, "unknown message type " + std::to_string(int(f.type)));
                }
            } catch (const std::exception& e) {
                reply(MsgType::ERROR, f.shard, e.what());
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "[storage] connection error: " << e.what() << "\n";
    }
    ::close(fd);
    const double s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_conn).count();
    std::lock_guard<std::mutex> g(g_mu);
    if (sp) {
        auto it = g_sessions.find(session);
        if (it != g_sessions.end() && it->second == sp && sp.use_count() == 2) { g_sessions.erase(it); std::cerr << "[storage] session " << session << " closed: store dropped\n"; }
        sp.reset();
    }
    std::cerr << "[storage] connection " << conn_no << " closed after " << s << " s: " << cs.reads << " reads (" << cs.slots_read << " slots, "
              << cs.read_ms << " ms), " << cs.writes << " writes (" << cs.slots_written << " slots, " << cs.write_ms
              << " ms), in " << cs.bytes_in / 1e6 << " MB, out " << cs.bytes_out / 1e6 << " MB\n";

}

}  // namespace

int main(int argc, char** argv) {
    int port = 7200;
    for (int i = 1; i + 1 < argc; ++i)
        if (!std::strcmp(argv[i], "--port")) port = std::atoi(argv[++i]);
    int bound = 0;
    const int lfd = listenOn(port, &bound);
    std::cerr << "[storage] obladi_storage_server listening on port " << bound << "\n";
    for (;;) {
        sockaddr_in a{};
        socklen_t l = sizeof(a);
        const int fd = ::accept(lfd, reinterpret_cast<sockaddr*>(&a), &l);
        if (fd < 0) { if (errno == EINTR) continue; std::perror("accept"); return 1; }
        tune(fd);
        char ip[64];
        inet_ntop(AF_INET, &a.sin_addr, ip, sizeof(ip));
        std::cerr << "[storage] proxy connected from " << ip << "\n";
        static int conn_no = 0;
        std::thread([fd, n = conn_no++] { serve(fd, n); }).detach();
    }
}
