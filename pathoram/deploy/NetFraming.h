//
// NetFraming.h - framing shared by the DeFlex network processes.
//
// QP <-> SP messages use the same wire format as Query_Proxy.cpp /
// Server_Proxy.cpp: [opcode:1][length:4 net-order][payload:length].
//
// Bootstrap (condition M7): before the QP opens its protocol link, it sends
// every server proxy ONE sealed BOOT message on a separate boot port with
// exactly C entries (real records + padding with the reserved key), so the
// message size does not depend on how many records the shard starts with.
// The SP then uploads its whole Path ORAM tree (fixed size) and acknowledges.
//
#ifndef DEFLEX_NET_FRAMING_H
#define DEFLEX_NET_FRAMING_H

#include <arpa/inet.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <thread>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include <emp-tool/emp-tool.h>
#include "Proxy_Protocol.h"

namespace dxnet {

// ---------------------------------------------------------------------------
// Network emulation (for a single machine): the RECEIVING side of a link
// delays its handling and its reply so that the client sees
//   one-way latency rtt/2 each way + bytes / rate serialisation,
// with messages on one connection queued behind each other (a streamed
// write burst delays the next request, as on a real TCP link).
// rtt = 0 and rate = 0 switch it off.  Used by deflex_storage_server
// (SP <-> storage link) and deflex_sp_server (QP <-> SP link).
// ---------------------------------------------------------------------------
class LinkEmu {
public:
    using Clock = std::chrono::steady_clock;
    LinkEmu(double rtt_ms = 0, double gbps = 0)
        : half_(std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double, std::milli>(rtt_ms / 2))),
          rate_(gbps > 0 ? gbps * 1e9 / 8 : 0) {}
    bool on() const { return half_.count() > 0 || rate_ > 0; }
    // A message with no reply (e.g. a streamed slot write) received at t.
    void oneWay(Clock::time_point t, size_t bytes) { busy_ = std::max(t + half_, busy_) + tx(bytes); }
    // A request received at t: returns its emulated arrival time.
    Clock::time_point request(Clock::time_point t, size_t bytes) { busy_ = std::max(t + half_, busy_) + tx(bytes); return busy_; }
    // When a reply of `bytes` sent now reaches the client.
    Clock::time_point replyAt(size_t bytes) const { return Clock::now() + half_ + tx(bytes); }
    static void sleepUntil(Clock::time_point tp) {
        const auto slack = std::chrono::microseconds(200);
        if (tp - Clock::now() > slack) std::this_thread::sleep_until(tp - slack);
        while (Clock::now() < tp) {}
    }
private:
    Clock::duration tx(size_t bytes) const {
        return rate_ > 0 ? std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(bytes / rate_)) : Clock::duration::zero();
    }
    Clock::duration half_;
    double rate_;
    Clock::time_point busy_{};
};

constexpr ProxyOp BOOT     = static_cast<ProxyOp>(100);
constexpr ProxyOp BOOT_ACK = static_cast<ProxyOp>(101);

inline void sendFramed(emp::NetIO* io, ProxyOp op, const std::string& payload) {
    int8_t code = static_cast<int8_t>(op);
    io->send_data(&code, 1);
    uint32_t len_net = htonl(static_cast<uint32_t>(payload.size()));
    io->send_data(&len_net, sizeof(len_net));
    if (!payload.empty()) io->send_data(payload.data(), payload.size());
    io->flush();
}

inline ProxyOp recvFramed(emp::NetIO* io, std::string& payload) {
    int8_t code = 0;
    io->recv_data(&code, 1);
    uint32_t len_net = 0;
    io->recv_data(&len_net, sizeof(len_net));
    const uint32_t len = ntohl(len_net);
    payload.resize(len);
    if (len > 0) io->recv_data(&payload[0], len);
    return static_cast<ProxyOp>(code);
}

// BOOT plaintext: [n:u32 = C] then C x ([key:u32][len:u32][value padded to record_bytes]).
inline std::string encodeBoot(const std::vector<std::pair<uint32_t, std::string>>& recs,
                              uint32_t C, uint32_t record_bytes) {
    if (recs.size() > C) throw std::runtime_error("encodeBoot: more records than C");
    std::string out;
    auto u32 = [&](uint32_t v) { for (int i = 0; i < 4; ++i) out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF)); };
    u32(C);
    for (uint32_t i = 0; i < C; ++i) {
        const bool real = i < recs.size();
        const std::string& v = real ? recs[i].second : std::string();
        if (v.size() > record_bytes) throw std::runtime_error("encodeBoot: value larger than record_bytes");
        u32(real ? recs[i].first : kReservedDummyKey);
        u32(static_cast<uint32_t>(v.size()));
        std::string pad = v; pad.resize(record_bytes, '\0');
        out += pad;
    }
    return out;
}

inline std::vector<std::pair<uint32_t, std::string>> decodeBoot(const std::string& in, uint32_t record_bytes) {
    size_t off = 0;
    auto u32 = [&]() {
        if (off + 4 > in.size()) throw std::runtime_error("decodeBoot: short message");
        uint32_t v = 0;
        for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<uint8_t>(in[off + i])) << (8 * i);
        off += 4; return v;
    };
    const uint32_t n = u32();
    std::vector<std::pair<uint32_t, std::string>> out;
    for (uint32_t i = 0; i < n; ++i) {
        const uint32_t k = u32(), len = u32();
        if (off + record_bytes > in.size() || len > record_bytes) throw std::runtime_error("decodeBoot: bad entry");
        if (k != kReservedDummyKey) out.push_back({k, in.substr(off, len)});
        off += record_bytes;
    }
    return out;
}

// Channel key from 64 hex chars (deployments must pass one; tests use a fixed key).
inline ChannelKey parseKeyHex(const std::string& hex) {
    ChannelKey k{};
    if (hex.size() != 2 * k.size()) throw std::runtime_error("channel key must be " + std::to_string(2 * k.size()) + " hex chars");
    for (size_t i = 0; i < k.size(); ++i) k[i] = static_cast<uint8_t>(std::stoul(hex.substr(2 * i, 2), nullptr, 16));
    return k;
}
inline ChannelKey testKey() { ChannelKey k{}; for (size_t i = 0; i < k.size(); ++i) k[i] = static_cast<uint8_t>(13 * i + 7); return k; }

} // namespace dxnet

#endif // DEFLEX_NET_FRAMING_H
