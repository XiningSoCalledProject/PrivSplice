// storage_server.cpp - untrusted storage for DeFlex shards, speaking the
// seal-oram-netio NetIOConnector wire protocol (client side:
// deploy/netio/NetIOConnector.cpp, unchanged).
//
//   deflex_storage_server --base-port 7000 --count 64 [--rtt-ms 0.2 --gbps 10]
//
// --rtt-ms / --gbps emulate the SP <-> storage network on one machine (see
// dxnet::LinkEmu); without them the server answers as fast as it can.
// listens on ports base+1 .. base+count (port base+i serves shard i), one
// thread and one in-memory slot store per port, one client connection per
// port.  Opcodes handled (all big-endian ints, name = 32 bytes):
//    1  INSERT_SLOT  name, slot, block_size, data        (no reply)
//    3  FIND_SLOT    name, bucket, slot, block_size       -> block
//   11  FIND_SLOTS   name, count, block_size, count x (bucket, slot) -> count blocks
//   10  CHUNK_BARRIER                                      -> 1 byte (1)
//    0  CLEAR        name
//    9  SET_LENGTH   name, length
//   -1  CLOSE
// Every request is read completely before any reply is written (the emp
// NetIO stream is shared by both directions).
#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <emp-tool/emp-tool.h>
#include "NetFraming.h"

static uint32_t rd32(emp::NetIO* io) { uint32_t v = 0; io->recv_data(&v, 4); return ntohl(v); }
static std::string rdName(emp::NetIO* io) { std::string n(32, '\0'); io->recv_data(&n[0], 32); n.resize(strnlen(n.c_str(), 32)); return n; }

struct PortStats { uint64_t reads = 0, writes = 0, read_msgs = 0, bytes_out = 0, bytes_in = 0; };

static double g_rtt_ms = 0, g_gbps = 0;

static void servePort(int port, PortStats* st) {
    dxnet::LinkEmu link(g_rtt_ms, g_gbps);
    using C = dxnet::LinkEmu::Clock;
    std::unique_ptr<emp::NetIO> io(new emp::NetIO(nullptr, port, /*quiet=*/true));
    std::unordered_map<std::string, std::unordered_map<uint32_t, std::string>> store;
    std::string buf;
    while (true) {
        int8_t code = 0;
        io->recv_data(&code, 1);
        const auto t_in = C::now();
        if (code == -1) break;
        switch (code) {
        case 1: {
            const std::string name = rdName(io.get());
            const uint32_t slot = rd32(io.get()), bs = rd32(io.get());
            std::string data(bs, '\0');
            if (bs) io->recv_data(&data[0], bs);
            store[name][slot] = std::move(data);
            st->writes++; st->bytes_in += bs;
            if (link.on()) link.oneWay(t_in, 41 + bs);
            break;
        }
        case 3: {
            const std::string name = rdName(io.get());
            (void)rd32(io.get());
            const uint32_t slot = rd32(io.get()), bs = rd32(io.get());
            if (link.on()) dxnet::LinkEmu::sleepUntil(link.request(t_in, 45));
            auto& m = store[name];
            auto it = m.find(slot);
            std::string out = it == m.end() ? std::string(bs, '\0') : it->second;
            out.resize(bs, '\0');
            if (link.on()) dxnet::LinkEmu::sleepUntil(link.replyAt(bs));
            io->send_data(out.data(), bs); io->flush();
            st->reads++; st->read_msgs++; st->bytes_out += bs;
            break;
        }
        case 11: {
            const std::string name = rdName(io.get());
            const uint32_t n = rd32(io.get()), bs = rd32(io.get());
            std::vector<uint32_t> slots(n);
            for (uint32_t i = 0; i < n; ++i) { (void)rd32(io.get()); slots[i] = rd32(io.get()); }
            if (link.on()) dxnet::LinkEmu::sleepUntil(link.request(t_in, 41 + 8ull * n));
            auto& m = store[name];
            buf.assign(size_t(n) * bs, '\0');
            for (uint32_t i = 0; i < n; ++i) {
                auto it = m.find(slots[i]);
                if (it != m.end()) std::memcpy(&buf[size_t(i) * bs], it->second.data(), std::min<size_t>(bs, it->second.size()));
            }
            if (link.on()) dxnet::LinkEmu::sleepUntil(link.replyAt(buf.size()));
            if (!buf.empty()) io->send_data(buf.data(), buf.size());
            io->flush();
            st->reads += n; st->read_msgs++; st->bytes_out += buf.size();
            break;
        }
        case 10: {
            if (link.on()) { dxnet::LinkEmu::sleepUntil(link.request(t_in, 1)); dxnet::LinkEmu::sleepUntil(link.replyAt(1)); }
            int8_t ack = 1; io->send_data(&ack, 1); io->flush(); break;
        }
        case 0: store.erase(rdName(io.get())); break;
        case 9: (void)rdName(io.get()); (void)rd32(io.get()); break;
        default:
            std::cerr << "[storage " << port << "] unknown opcode " << int(code) << "; closing\n";
            return;
        }
    }
    std::printf("[storage %d] closed: %llu slot reads in %llu read messages, %llu slot writes\n", port,
                (unsigned long long)st->reads, (unsigned long long)st->read_msgs, (unsigned long long)st->writes);
    std::fflush(stdout);
}

int main(int argc, char** argv) {
    int base = 7000, count = 64;
    for (int i = 1; i + 1 < argc; i += 2) {
        std::string f = argv[i];
        if (f == "--base-port") base = std::atoi(argv[i + 1]);
        else if (f == "--count") count = std::atoi(argv[i + 1]);
        else if (f == "--rtt-ms") g_rtt_ms = std::atof(argv[i + 1]);
        else if (f == "--gbps") g_gbps = std::atof(argv[i + 1]);
        else { std::fprintf(stderr, "unknown flag %s\n", f.c_str()); return 2; }
    }
    std::vector<PortStats> st(count);
    std::vector<std::thread> th;
    for (int i = 1; i <= count; ++i) th.emplace_back(servePort, base + i, &st[i - 1]);
    std::printf("[storage] listening on ports %d..%d (emulated SP<->storage link: rtt %.3f ms, %.1f Gbit/s per connection; 0 = off)\n",
                base + 1, base + count, g_rtt_ms, g_gbps);
    std::fflush(stdout);
    for (auto& t : th) t.join();
    PortStats tot;
    for (auto& s : st) { tot.reads += s.reads; tot.writes += s.writes; tot.read_msgs += s.read_msgs; tot.bytes_in += s.bytes_in; tot.bytes_out += s.bytes_out; }
    std::printf("[storage] done: %llu slot reads in %llu read messages, %llu slot writes, %.1f MB in, %.1f MB out\n",
                (unsigned long long)tot.reads, (unsigned long long)tot.read_msgs, (unsigned long long)tot.writes,
                tot.bytes_in / 1e6, tot.bytes_out / 1e6);
    return 0;
}
