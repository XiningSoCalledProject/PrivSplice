// sp_server.cpp - one DeFlex server proxy (trusted) on a batched Path ORAM
// shard whose slots live on an untrusted storage server reached through the
// seal-oram-netio NetIOConnector (deploy/netio, unchanged).
//
//   deflex_sp_server --id 3 --port 9003 --boot-port 10003 \
//                    --storage-host 10.0.0.5 --storage-port 7003 \
//                    --C 1154 --record-bytes 64 [--Z 4] [--threads 1] [--key <64 hex>]
//                    [--rtt-ms 0.2 --gbps 10]   (emulated QP <-> SP link, see dxnet::LinkEmu)
//
// 1. connects to the storage server;
// 2. waits for the QP's BOOT message on --boot-port (exactly C entries, M7),
//    uploads the whole tree once (bulk_init_tree_stream), acknowledges;
// 3. serves the QP protocol on --port until CLOSE (PathServerProxy).
// On exit it prints its batch / storage statistics.
#include "BatchPathORAM.h"
#include "PathServerProxy.h"
#include "NetIOConnector.h"
#include "NetFraming.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>

using Clock = std::chrono::steady_clock;

// Times every storage call (the SP's view of the storage round trip).
class TimedStorage : public PathStorage {
public:
    explicit TimedStorage(PathStorage* s) : s_(s) {}
    void readSlots(const std::vector<std::pair<uint32_t, uint32_t>>& r, std::vector<std::string>& out) override {
        auto t = Clock::now(); s_->readSlots(r, out); read_s += secs(t); ++reads;
    }
    void writeSlots(const std::vector<std::pair<uint32_t, std::string>>& w) override {
        auto t = Clock::now(); s_->writeSlots(w); write_s += secs(t); ++writes;
    }
    void upload(uint32_t n, const std::function<std::string(uint32_t)>& g) override {
        auto t = Clock::now(); s_->upload(n, g); upload_s += secs(t);
    }
    double read_s = 0, write_s = 0, upload_s = 0;
    uint64_t reads = 0, writes = 0;
private:
    static double secs(Clock::time_point t) { return std::chrono::duration<double>(Clock::now() - t).count(); }
    PathStorage* s_;
};

int main(int argc, char** argv) {
    uint32_t id = 0, C = 0, record_bytes = 64, Z = 4, threads = 1;
    int port = 0, boot_port = 0, storage_port = 0;
    std::string storage_host = "127.0.0.1", keyhex;
    double rtt_ms = 0, gbps = 0;
    for (int i = 1; i + 1 < argc; i += 2) {
        std::string f = argv[i], v = argv[i + 1];
        if (f == "--id") id = std::stoul(v);
        else if (f == "--port") port = std::stoi(v);
        else if (f == "--boot-port") boot_port = std::stoi(v);
        else if (f == "--storage-host") storage_host = v;
        else if (f == "--storage-port") storage_port = std::stoi(v);
        else if (f == "--C") C = std::stoul(v);
        else if (f == "--record-bytes") record_bytes = std::stoul(v);
        else if (f == "--Z") Z = std::stoul(v);
        else if (f == "--threads") threads = std::stoul(v);
        else if (f == "--key") keyhex = v;
        else if (f == "--rtt-ms") rtt_ms = std::stod(v);
        else if (f == "--gbps") gbps = std::stod(v);
        else { std::fprintf(stderr, "unknown flag %s\n", f.c_str()); return 2; }
    }
    if (!id || !C || !port || !boot_port || !storage_port) {
        std::fprintf(stderr, "required: --id --port --boot-port --storage-port --C\n");
        return 2;
    }
    const ChannelKey key = keyhex.empty() ? dxnet::testKey() : dxnet::parseKeyHex(keyhex);
    if (keyhex.empty()) std::fprintf(stderr, "[SP %u] WARNING: fixed test channel key (pass --key for a deployment)\n", id);

    try {
        const uint32_t value_bytes = 4 + record_bytes;                       // framed value
        const std::string name = "dxpath" + std::to_string(id);
        std::unique_ptr<NetIOConnector> conn(new NetIOConnector(storage_host, storage_port, name));
        ConnectorPathStorage<NetIOConnector, SlotPayload> cstore(conn.get(), name, BatchPathORAM::slotBytes(value_bytes));
        TimedStorage store(&cstore);
        BatchPathORAM oram(C, Z, value_bytes, 0, 0, threads, &store);
        PathServerProxy sp(id, &oram);
        sp.setChannelKey(key);
        sp.setFixedValueBytes(record_bytes);

        // --- bootstrap (M7) ---------------------------------------------------
        {
            std::unique_ptr<emp::NetIO> bio(new emp::NetIO(nullptr, boot_port, true));
            std::string sealed;
            if (dxnet::recvFramed(bio.get(), sealed) != dxnet::BOOT) throw std::runtime_error("expected BOOT");
            auto recs = dxnet::decodeBoot(decryptBuffer(sealed, key, dxnet::BOOT), record_bytes);
            PathServerProxy::bulkBootstrap(oram, recs);
            dxnet::sendFramed(bio.get(), dxnet::BOOT_ACK, encryptBuffer("ok", key, dxnet::BOOT_ACK));
            std::printf("[SP %u] bootstrapped %zu records, tree of %llu slots uploaded in %.2f s\n", id, recs.size(),
                        (unsigned long long)oram.stats().init_slot_writes, store.upload_s);
            std::fflush(stdout);
        }
        oram.resetStats();

        // --- serve the query proxy ------------------------------------------------
        std::unique_ptr<emp::NetIO> io(new emp::NetIO(nullptr, port, true));
        double busy = 0; uint64_t msgs = 0;
        dxnet::LinkEmu link(rtt_ms, gbps);                 // emulated QP <-> SP link
        while (true) {
            std::string payload;
            const ProxyOp op = dxnet::recvFramed(io.get(), payload);
            const auto t_in = Clock::now();
            if (op == ProxyOp::CLOSE) break;
            if (link.on()) dxnet::LinkEmu::sleepUntil(link.request(t_in, 5 + payload.size()));
            const auto t = Clock::now();
            auto reply = sp.handleSealed(op, payload);
            busy += std::chrono::duration<double>(Clock::now() - t).count();
            ++msgs;
            if (link.on()) dxnet::LinkEmu::sleepUntil(link.replyAt(5 + reply.second.size()));
            dxnet::sendFramed(io.get(), reply.first, reply.second);
        }
        const auto& s = oram.stats();
        std::printf("[SP %u] %llu messages, %llu batches (%llu ops), handling %.3f s; storage: %llu reads (%.3f s, %.2f ms each), "
                    "%llu write rounds (%.3f s); %llu slot reads, %llu slot writes; peak stash %llu\n",
                    id, (unsigned long long)msgs, (unsigned long long)s.batches, (unsigned long long)s.ops, busy,
                    (unsigned long long)store.reads, store.read_s, store.reads ? 1e3 * store.read_s / store.reads : 0.0,
                    (unsigned long long)store.writes, store.write_s,
                    (unsigned long long)s.slot_reads, (unsigned long long)s.slot_writes, (unsigned long long)s.peak_stash);
        std::fflush(stdout);
        // conn's destructor sends CLOSE to the storage server
    } catch (const std::exception& ex) {
        std::fprintf(stderr, "[SP %u] fatal: %s\n", id, ex.what());
        return 1;
    }
    return 0;
}
