// ycsb_client.cpp — replays a YCSB trace (the one DeFlex and OasisDB replay)
// against Snoopy's load balancers.  Same request path as Snoopy's client.cpp
// (OramClient::MakeReq: one gRPC AccessKey call carrying a batch of encrypted
// requests); only where the keys / ops / values come from changes:
//   key  = trace key + 1   (Snoopy reserves key 0; num_blocks = records + 1)
//   op   = trace op        (READ -> encrypt_read_key, UPDATE -> encrypt_key_val)
//   data = valueFor(key, seq+1) for an UPDATE (BLOCK_LEN bytes, as YcsbGen.h)
// Closed loop: <threads> client threads x <batch_size> requests per call.
//
//   ycsb_client <config.json>
// config: lb_addrs [..], threads, batch_size, trace, warmup_s, duration_s, out, hook (optional)
// Writes <out>_summary.csv with ycsb_deflex's column names.
//
// Parts of the request path follow client/client.cpp of Snoopy
// (https://github.com/ucbrise/snoopy, Copyright the Snoopy authors, Apache License 2.0).
#include <arpa/inet.h>
#include <string.h>
#include <unistd.h>

#include <algorithm>
#include <iterator>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <grpcpp/grpcpp.h>
#include <openssl/evp.h>

#include "../common/block.h"
#include "../common/common.h"
#include "../common/crypto.h"
#include "../common/json.hpp"
#include "../build/common/oram.grpc.pb.h"
#include "YcsbGen.h"

using grpc::Channel;
using grpc::ClientAsyncResponseReader;
using grpc::ClientContext;
using grpc::CompletionQueue;
using grpc::Status;
using json = nlohmann::json;
using oram::Oram;
using oram::OramRequest;
using oram::OramResponse;

namespace {

struct Trace {
    std::vector<uint8_t> op;
    std::vector<uint32_t> key;
    ycsb::Spec spec;
};

Trace loadTrace(const std::string& path) {
    ycsb::TraceReader r(path);
    Trace t;
    t.spec = r.spec();
    t.op.reserve(r.ops());
    t.key.reserve(r.ops());
    ycsb::Request q;
    while (r.next(q)) { t.op.push_back(uint8_t(q.op)); t.key.push_back(q.key); }
    return t;
}

using clk = std::chrono::steady_clock;

struct Shared {
    const Trace* t = nullptr;
    std::atomic<uint64_t> next{0};
    clk::time_point start;
    double warm_ms = 0, end_ms = 0;
    std::mutex mu;
    std::vector<float> lat;            // per request (= latency of the call it rode in)
    std::atomic<uint64_t> done_win{0}, done_all{0}, errors{0}, bad{0};
    std::atomic<uint64_t> bad_set{0}, bad_val{0}, dup_calls{0}, bad_set_dup{0};   // breakdown of `bad`
    std::atomic<int> ex_set{0}, ex_val{0};                                          // examples printed
};

// "k<key>v<version>|" as written by ycsb::valueFor; returns false for anything else
static bool parseOurValue(const uint8_t* d, size_t n, uint64_t& key) {
    if (n < 4 || d[0] != 'k') return false;
    size_t i = 1; key = 0;
    if (i >= n || d[i] < '0' || d[i] > '9') return false;
    while (i < n && d[i] >= '0' && d[i] <= '9') key = key * 10 + (d[i++] - '0');
    if (i >= n || d[i++] != 'v') return false;
    if (i >= n || d[i] < '0' || d[i] > '9') return false;
    while (i < n && d[i] >= '0' && d[i] <= '9') ++i;
    return i < n && d[i] == '|';
}

double msSince(clk::time_point a) { return std::chrono::duration<double, std::milli>(clk::now() - a).count(); }

// Snoopy's OramClient (client.cpp), with the request contents taken from the trace.
class TraceClient {
public:
    TraceClient(std::shared_ptr<Channel> ch, uint32_t id) : stub_(Oram::NewStub(ch)), id_(id) {
        comm_key_ = (unsigned char*)"01234567891234567891234567891234";   // Snoopy's fixed client key
    }
    // Returns false when the trace is exhausted.
    bool call(Shared& s, int batch) {
        const uint64_t first = s.next.fetch_add(uint64_t(batch));
        if (first + uint64_t(batch) > s.t->op.size()) return false;
        OramRequest req;
        const int ct_len = get_key_val_buf_sz();
        std::vector<uint8_t> buf(ct_len), iv(IV_LEN), tag(TAG_LEN), data(BLOCK_LEN);
        std::vector<uint32_t> want;
        for (int i = 0; i < batch; ++i) {
            const uint64_t seq = first + uint64_t(i);
            const uint32_t k = s.t->key[seq] + 1;
            want.push_back(k);
            if (s.t->op[seq] == uint8_t(ycsb::Op::READ)) {
                encrypt_read_key(comm_key_, buf.data(), iv.data(), tag.data(), k, &ctr_out_, false);
            } else {
                const std::string v = ycsb::valueFor(k - 1, seq + 1, BLOCK_LEN);
                memcpy(data.data(), v.data(), BLOCK_LEN);
                encrypt_key_val(comm_key_, buf.data(), iv.data(), tag.data(), k, data.data(), &ctr_out_, false);
            }
            req.add_ct(buf.data(), ct_len);
            req.add_iv(iv.data(), IV_LEN);
            req.add_tag(tag.data(), TAG_LEN);
        }
        ctr_out_++;
        req.set_client_id(id_);
        const double t0 = msSince(s.start);
        OramResponse resp;
        ClientContext ctx;
        Status status;
        std::unique_ptr<ClientAsyncResponseReader<OramResponse>> rpc(stub_->AsyncAccessKey(&ctx, req, &cq_));
        rpc->Finish(&resp, &status, (void*)1);
        void* got = nullptr;
        bool ok = false;
        cq_.Next(&got, &ok);
        const double t1 = msSince(s.start);
        if (!ok || got != (void*)1 || !status.ok() || resp.ct_size() != batch) {
            if (!status.ok()) fprintf(stderr, "[snoopy] call failed: %s\n", status.error_message().c_str());
            s.errors += batch;
            return true;
        }
        // every response must belong to a requested key; a written value must be that key's
        std::vector<uint32_t> got_keys;
        for (int i = 0; i < batch; ++i) {
            uint32_t k = 0;
            memcpy(tag.data(), resp.tag(i).c_str(), TAG_LEN);
            decrypt_key_val(comm_key_, &k, data.data(), (const uint8_t*)resp.ct(i).c_str(),
                            (const uint8_t*)resp.iv(i).c_str(), tag.data(), &ctr_in_, false);
            got_keys.push_back(k);
            uint64_t vk = 0;
            if (parseOurValue(data.data(), data.size(), vk) && vk != uint64_t(k) - 1) {   // value of ANOTHER key
                s.bad++; s.bad_val++;
                if (s.ex_val.fetch_add(1) < 5)
                    fprintf(stderr, "[snoopy] value mismatch: response key %u (trace key %u) carries value of trace key %llu: %.24s\n",
                            k, k - 1, (unsigned long long)vk, (const char*)data.data());
            }
        }
        ctr_in_++;
        std::sort(want.begin(), want.end());
        std::sort(got_keys.begin(), got_keys.end());
        const bool dup = std::adjacent_find(want.begin(), want.end()) != want.end();
        if (dup) s.dup_calls++;
        if (want != got_keys) {
            s.bad++; s.bad_set++; if (dup) s.bad_set_dup++;
            if (s.ex_set.fetch_add(1) < 5) {
                std::vector<uint32_t> miss, extra;
                std::set_difference(want.begin(), want.end(), got_keys.begin(), got_keys.end(), std::back_inserter(miss));
                std::set_difference(got_keys.begin(), got_keys.end(), want.begin(), want.end(), std::back_inserter(extra));
                fprintf(stderr, "[snoopy] key-set mismatch (call has duplicate keys: %s): %zu requested keys missing "
                        "(first %u), %zu unexpected (first %u)\n", dup ? "yes" : "no", miss.size(),
                        miss.empty() ? 0u : miss[0], extra.size(), extra.empty() ? 0u : extra[0]);
            }
        }
        s.done_all += batch;
        if (t0 >= s.warm_ms && t1 <= s.end_ms) {
            s.done_win += batch;
            std::lock_guard<std::mutex> g(s.mu);
            for (int i = 0; i < batch; ++i) s.lat.push_back(float(t1 - t0));
        }
        return true;
    }

private:
    std::unique_ptr<Oram::Stub> stub_;
    CompletionQueue cq_;
    unsigned char* comm_key_;
    uint32_t ctr_in_ = 0, ctr_out_ = 1, id_;
};

void hook(const std::string& h, const char* which, const std::string& out) {
    if (h.empty()) return;
    const std::string cmd = h + " " + which + " " + out;
    if (std::system(cmd.c_str()) != 0) fprintf(stderr, "[snoopy] WARNING: window hook (%s) failed\n", which);
}

double pct(std::vector<float>& v, double p) {
    if (v.empty()) return 0;
    size_t i = std::min(v.size() - 1, size_t(p / 100.0 * double(v.size())));
    std::nth_element(v.begin(), v.begin() + long(i), v.end());
    return v[i];
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) { fprintf(stderr, "usage: ycsb_client <config.json>\n"); return 2; }
    std::ifstream cs(argv[1]);
    json cfg;
    cs >> cfg;
    const std::vector<std::string> lbs = cfg["lb_addrs"];
    const int threads = cfg["threads"], batch = cfg["batch_size"];
    const std::string out = cfg["out"], hk = cfg.value("hook", std::string());
    OpenSSL_add_all_algorithms();

    Trace t = loadTrace(cfg["trace"]);
    if (t.spec.value_bytes != BLOCK_LEN)
        fprintf(stderr, "[snoopy] note: trace value_bytes=%u, Snoopy BLOCK_LEN=%d\n", t.spec.value_bytes, BLOCK_LEN);
    printf("[snoopy] trace: %zu requests, %llu records, theta %.2f; %d threads x %d per call, %zu LBs\n", t.op.size(),
           (unsigned long long)t.spec.records, t.spec.theta, threads, batch, lbs.size());
    Shared s;
    s.t = &t;
    s.warm_ms = double(cfg["warmup_s"]) * 1000.0;
    s.end_ms = s.warm_ms + double(cfg["duration_s"]) * 1000.0;
    s.lat.reserve(1 << 22);
    std::vector<std::unique_ptr<TraceClient>> cl;
    for (int i = 0; i < threads; ++i)
        cl.emplace_back(new TraceClient(grpc::CreateChannel(lbs[size_t(i) % lbs.size()], grpc::InsecureChannelCredentials()), uint32_t(i)));
    s.start = clk::now();
    std::thread hk_start([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(int64_t(s.warm_ms)));
        hook(hk, "start", out);
    });
    std::vector<std::thread> th;
    for (int i = 0; i < threads; ++i)
        th.emplace_back([&, i] { while (msSince(s.start) < s.end_ms && cl[size_t(i)]->call(s, batch)) {} });
    for (auto& x : th) x.join();
    hk_start.join();
    hook(hk, "end", out);
    const double el = msSince(s.start);
    const double win = (std::min(el, s.end_ms) - s.warm_ms) / 1000.0;
    if (el < s.end_ms) printf("[snoopy] WARNING: trace ran out; window only %.1f s\n", win);
    std::vector<float>& l = s.lat;
    double mean = 0;
    for (float x : l) mean += x;
    if (!l.empty()) mean /= double(l.size());
    const double p50 = pct(l, 50), p95 = pct(l, 95), p99 = pct(l, 99), mx = l.empty() ? 0 : *std::max_element(l.begin(), l.end());
    const double tput = double(s.done_win) / win;
    std::ofstream f(out + "_summary.csv");
    f << "system,records,value_bytes,dist,theta,read_prop,inflight,window_s,completed,throughput_ops_s,"
         "lat_mean_ms,lat_p50_ms,lat_p95_ms,lat_p99_ms,lat_max_ms,errors,bad_reads";
    for (auto it = cfg["labels"].begin(); cfg.contains("labels") && it != cfg["labels"].end(); ++it) f << ',' << it.key();
    f << "\nsnoopy," << t.spec.records << ',' << BLOCK_LEN << ',' << (t.spec.dist == ycsb::Dist::UNIFORM ? "uniform" : "zipfian") << ','
      << t.spec.theta << ',' << t.spec.read_prop << ',' << threads * batch << ',' << win << ',' << s.done_win << ',' << tput << ','
      << mean << ',' << p50 << ',' << p95 << ',' << p99 << ',' << mx << ',' << s.errors << ',' << s.bad;
    for (auto it = cfg["labels"].begin(); cfg.contains("labels") && it != cfg["labels"].end(); ++it)
        f << ',' << (it->is_string() ? it->get<std::string>() : it->dump());
    f << '\n';
    printf("[snoopy] window %.1f s: %llu req, throughput %.1f ops/s, latency mean %.1f p50 %.1f p95 %.1f p99 %.1f ms, errors %llu, bad %llu\n",
           win, (unsigned long long)s.done_win.load(), tput, mean, p50, p95, p99, (unsigned long long)s.errors.load(),
           (unsigned long long)s.bad.load());
    printf("[snoopy] bad breakdown: %llu calls with key-set mismatch (%llu of them contain duplicate keys; "
           "%llu calls had duplicates in total), %llu responses carrying another key's value\n",
           (unsigned long long)s.bad_set.load(), (unsigned long long)s.bad_set_dup.load(),
           (unsigned long long)s.dup_calls.load(), (unsigned long long)s.bad_val.load());
    return (s.errors || s.bad) ? 1 : 0;
}
