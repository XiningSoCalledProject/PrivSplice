#pragma once
// RingRemoteTcp.h — RingCore's remote storage over TCP (10/25/26): the Obladi
// proxy (tpcc_obladi) talks to obladi_storage_server on another machine.
// One request per batch read round and one per epoch write-back, as Obladi;
// each request is split over K parallel TCP connections (bucket b on
// connection b mod K, so all traffic of one bucket stays in order on one
// connection).  K = OBLADI_STORAGE_CONNS (default 4).
#include "NetClient.h"
#include "RingCore.h"

#include <atomic>
#include <cstdlib>
#include <memory>
#include <random>

namespace dxnet {

class RingRemoteTcp : public RingRemote {
public:
    RingRemoteTcp(const std::string& host, int port, unsigned conns = 0) {
        if (conns == 0) { const char* e = std::getenv("OBLADI_STORAGE_CONNS"); conns = (e && *e) ? unsigned(std::atoi(e)) : 4u; }
        if (conns == 0) conns = 1;
        for (unsigned i = 0; i < conns; ++i) c_.emplace_back(new NodeClient(host, port));
    }
    unsigned connections() const { return unsigned(c_.size()); }
    void init(uint64_t buckets, uint32_t slots, uint32_t slot_bytes) override {
        slots_ = slots;
        std::random_device rd;
        const uint64_t session = (uint64_t(rd()) << 32) ^ rd() ^ uint64_t(reinterpret_cast<uintptr_t>(this));
        for (size_t k = 0; k < c_.size(); ++k) {           // connection 0 creates the store, the others attach
            std::string b; putU64(b, session); putU8(b, k == 0 ? 1 : 0); putU64(b, buckets); putU32(b, slots); putU32(b, slot_bytes);
            const uint32_t id = next_++;
            c_[k]->send(MsgType::ST_INIT, id, std::string(), b);
            c_[k]->wait(id);
        }
    }
    std::vector<std::string> read(const std::vector<uint64_t>& locs) override {
        const size_t K = c_.size();
        std::vector<std::vector<uint32_t>> idx(K);
        for (uint32_t i = 0; i < locs.size(); ++i) idx[conn(locs[i])].push_back(i);
        std::vector<uint32_t> ids(K, 0);
        for (size_t k = 0; k < K; ++k) {
            if (idx[k].empty()) continue;
            std::string b;
            b.reserve(4 + 8 * idx[k].size());
            putU32(b, uint32_t(idx[k].size()));
            for (uint32_t i : idx[k]) putU64(b, locs[i]);
            ids[k] = next_++;
            c_[k]->send(MsgType::ST_READ, ids[k], std::string(), b);
        }
        std::vector<std::string> out(locs.size());
        for (size_t k = 0; k < K; ++k) {
            if (idx[k].empty()) continue;
            Frame f = c_[k]->wait(ids[k]);
            Reader r(f.body);
            const uint32_t n = r.u32();
            if (n != idx[k].size()) throw std::runtime_error("RingRemoteTcp: short read reply");
            for (uint32_t j = 0; j < n; ++j) out[idx[k][j]] = r.str();
        }
        ++reads_;
        return out;
    }
    void write(std::vector<BucketImage>& imgs, bool merge) override {
        const size_t K = c_.size();
        std::vector<std::string> body(K);
        std::vector<uint32_t> cnt(K, 0), ids(K, 0);
        for (size_t k = 0; k < K; ++k) { putU8(body[k], merge ? 1 : 0); putU32(body[k], 0); }
        for (auto& im : imgs) {
            const size_t k = conn(uint64_t(im.bucket) * slots_);
            std::string& b = body[k];
            putU32(b, im.bucket);
            putU32(b, uint32_t(im.slots.size()));
            b.append(reinterpret_cast<const char*>(im.real.data()), im.real.size());
            for (auto& s : im.slots) { putStr(b, s); std::string().swap(s); }
            ++cnt[k];
        }
        for (size_t k = 0; k < K; ++k) {
            if (!cnt[k]) continue;
            for (int i = 0; i < 4; ++i) body[k][1 + i] = char((cnt[k] >> (8 * i)) & 0xFF);
            ids[k] = next_++;
            c_[k]->send(MsgType::ST_WRITE, ids[k], std::string(), body[k]);
            std::string().swap(body[k]);
        }
        for (size_t k = 0; k < K; ++k) if (cnt[k]) c_[k]->wait(ids[k]);
        ++writes_;
    }
    uint64_t reads() const { return reads_; }
    uint64_t writes() const { return writes_; }

private:
    size_t conn(uint64_t loc) const { return size_t((loc / (slots_ ? slots_ : 1)) % c_.size()); }
    std::vector<std::unique_ptr<NodeClient>> c_;
    uint32_t slots_ = 0;
    std::atomic<uint32_t> next_{1};
    std::atomic<uint64_t> reads_{0}, writes_{0};
};

}  // namespace dxnet
