#pragma once
// NetClient.h — QP side of one QP <-> SP-node connection (10/25/26).
// send() from any thread (writer mutex); a reader thread files every reply in
// the FIFO of its shard; wait(shard) takes the oldest one.  Requests of one
// shard are answered in order by the node, so FIFO matching is exact.
// Node-level requests (FLUSH / PEEK / STATS) use shard id kNode, one at a time.
#include "NetCommon.h"

#include <atomic>
#include <condition_variable>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <thread>

namespace dxnet {

constexpr uint32_t kNode = 0xFFFFFFFFu;

class NodeClient {
public:
    NodeClient(const std::string& host, int port) : name_(host + ":" + std::to_string(port)) {
        fd_ = connectTo(host, port);
        reader_ = std::thread([this] { readLoop(); });
    }
    ~NodeClient() {
        ::shutdown(fd_, SHUT_RDWR);
        if (reader_.joinable()) reader_.join();
        ::close(fd_);
    }
    const std::string& name() const { return name_; }

    void send(MsgType t, uint32_t shard, const std::string& prefix, const std::string& body) {
        std::string hdr;
        putU32(hdr, uint32_t(5 + prefix.size() + body.size()));
        putU8(hdr, uint8_t(t));
        putU32(hdr, shard);
        std::lock_guard<std::mutex> g(wmu_);
        sendAll(fd_, hdr.data(), hdr.size());
        if (!prefix.empty()) sendAll(fd_, prefix.data(), prefix.size());
        if (!body.empty()) sendAll(fd_, body.data(), body.size());
        bytes_out_ += hdr.size() + prefix.size() + body.size();
    }
    Frame wait(uint32_t shard) {
        std::unique_lock<std::mutex> lk(mu_);
        auto& q = replies_[shard];
        cv_.wait(lk, [&] { return !q.empty() || dead_; });
        if (q.empty()) throw std::runtime_error("SP node " + name_ + ": connection lost" + (err_.empty() ? "" : ": " + err_));
        Frame f = std::move(q.front());
        q.pop_front();
        if (q.empty() && shard != kNode) replies_.erase(shard);   // drained: drop the FIFO (re-created on the next reply)
        lk.unlock();
        if (f.type == MsgType::ERROR) throw std::runtime_error("SP node " + name_ + " shard " + std::to_string(shard) + ": " + f.body);
        return f;
    }
    // node-level request/reply
    Frame call(MsgType t, const std::string& body) {
        std::lock_guard<std::mutex> g(call_mu_);
        send(t, kNode, std::string(), body);
        return wait(kNode);
    }
    uint64_t bytesOut() const { return bytes_out_; }
    uint64_t bytesIn() const { return bytes_in_; }

private:
    void readLoop() {
        try {
            Frame f;
            while (readFrame(fd_, f)) {
                bytes_in_ += 9 + f.body.size();
                std::lock_guard<std::mutex> g(mu_);
                replies_[f.shard].push_back(std::move(f));
                cv_.notify_all();
            }
        } catch (const std::exception& e) {
            std::lock_guard<std::mutex> g(mu_);
            err_ = e.what();
        }
        std::lock_guard<std::mutex> g(mu_);
        dead_ = true;
        cv_.notify_all();
    }
    std::string name_;
    int fd_ = -1;
    std::thread reader_;
    std::mutex wmu_, mu_, call_mu_;
    std::condition_variable cv_;
    std::map<uint32_t, std::deque<Frame>> replies_;
    bool dead_ = false;
    std::string err_;
    std::atomic<uint64_t> bytes_out_{0}, bytes_in_{0};
};

}  // namespace dxnet
