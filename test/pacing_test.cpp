// pacing_test.cpp - condition (M6): with pace_round_us > 0 the QP's send
// times must not depend on private state.
//
// Two workloads with the SAME public shape (same number of received queries
// per epoch, no inserts, same keys' VROs are irrelevant here) but very
// different private work for the QP:
//   LIGHT : 60 single-query READ transactions on 60 distinct keys
//   HEAVY : one transaction of 60 UPDATEs on 3 keys (long version chains,
//           validation + dedup work, repeated stash hits)
// For every epoch we record, relative to the start of runEpoch, the time of
// the FIRST send of each round (Resolve, access batches, eviction batches,
// EPOCH_COMMIT).  Checks with pacing on:
//   * deadline misses (event E_time, here caused only by OS scheduling
//     hiccups) are rare (< 2% of rounds) and reported;
//   * every round starts within a small tolerance after its deadline;
//   * the 10/50/90% quantiles of the send offsets differ by < 5 us between
//     LIGHT and HEAVY (KS statistics are printed; with microsecond-precise
//     timestamps they also detect sub-microsecond cache effects, which are far
//     below network jitter but are NOT claimed to be zero).
// Without pacing the same statistics are printed (informational): there the
// send times follow the QP's computation and generally differ.
#include "Query_Proxy.h"
#include "Server_Proxy.h"
#include "RingORAM.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <iostream>
#include <map>
#include <memory>
#include <random>
#include <unistd.h>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)
using Clock = std::chrono::steady_clock;

static ChannelKey key() { ChannelKey k{}; for (size_t i = 0; i < k.size(); ++i) k[i] = static_cast<uint8_t>(i + 11); return k; }
struct Shard { std::unique_ptr<RingORAM> oram; std::unique_ptr<ServerProxy> sp; };

class TimedTransport : public ShardTransport {
public:
    std::map<uint32_t, Shard>* sm = nullptr;
    Clock::time_point t0;
    // first-send offsets (us) of each round in the current epoch
    std::vector<std::pair<int, double>> rounds;    // (opcode, offset)
    bool recv_since_send = true;
    void send(uint32_t s, ProxyOp op, const std::string& sealed) override {
        if (recv_since_send) {
            rounds.push_back({static_cast<int>(op), std::chrono::duration<double, std::micro>(Clock::now() - t0).count()});
            recv_since_send = false;
        }
        q_[s].push_back(sm->at(s).sp->handleSealed(op, sealed));
    }
    ProxyOp recv(uint32_t s, std::string& sealed) override {
        recv_since_send = true;
        auto r = q_[s].front(); q_[s].pop_front(); sealed = r.second; return r.first;
    }
    std::vector<uint32_t> shards() const override { std::vector<uint32_t> o; for (auto& kv : *sm) o.push_back(kv.first); return o; }
private:
    std::map<uint32_t, std::deque<std::pair<ProxyOp, std::string>>> q_;
};

static double ksP(std::vector<double> a, std::vector<double> b, double* D) {
    std::sort(a.begin(), a.end()); std::sort(b.begin(), b.end());
    size_t i = 0, j = 0; double d = 0;
    while (i < a.size() && j < b.size()) {
        double x = std::min(a[i], b[j]);
        while (i < a.size() && a[i] <= x) ++i;
        while (j < b.size() && b[j] <= x) ++j;
        d = std::max(d, std::fabs(double(i) / a.size() - double(j) / b.size()));
    }
    *D = d;
    double en = std::sqrt(double(a.size()) * b.size() / (a.size() + b.size()));
    double lam = (en + 0.12 + 0.11 / en) * d, p = 0;
    for (int k = 1; k <= 100; ++k) p += 2 * ((k % 2) ? 1 : -1) * std::exp(-2.0 * k * k * lam * lam);
    return std::min(1.0, std::max(0.0, p));
}

// Returns per-round offsets: round index 0 Resolve, 1 access, 2 eviction, 3 commit.
static std::map<int, std::vector<double>> run(bool heavy, uint32_t pace_us, uint64_t* misses) {
    DeFlexParams P;
    P.eps_root = 1.0; P.shard_capacity = 400; P.alpha_load = 0.4; P.sweep_per_epoch = 8;
    P.evict_every = 3; P.eta = 0.5; P.kappa = 1; P.resolve_list_len = 200; P.q_max = 40;
    P.record_bytes = 32; P.pace_round_us = pace_us;
    std::map<uint32_t, Shard> shards;
    TimedTransport tr; tr.sm = &shards;
    QueryProxy qp;
    qp.configure(P, 99);
    qp.setChannelKey(key());
    qp.setTransport(&tr);
    char dir[] = "/tmp/deflex_pace_XXXXXX";
    const char* t = std::getenv("TMPDIR");
    std::string tmpl = std::string(t && *t ? t : "/tmp") + "/deflex_pace_XXXXXX";
    std::vector<char> buf(tmpl.begin(), tmpl.end()); buf.push_back('\0');
    (void)dir;
    std::string d = mkdtemp(buf.data()) ? buf.data() : "/tmp";
    qp.setCheckpointPath(d + "/ckpt");
    auto add = [&](uint32_t id) {
        if (shards.count(id)) return;
        Shard s; s.oram.reset(new RingORAM());
        s.sp.reset(new ServerProxy(id, 0, s.oram.get(), true, P.shard_capacity + 1));
        s.sp->setChannelKey(key()); s.sp->setFixedValueBytes(P.record_bytes);
        shards[id] = std::move(s);
    };
    qp.setIooProvisioner([&](uint32_t a, uint32_t b) { add(a); add(b); });
    for (uint32_t i = 1; i <= 4; ++i) add(i);
    qp.bootstrapShards({1, 2, 3, 4});
    std::vector<uint32_t> keys; for (uint32_t k = 1; k <= 200; ++k) keys.push_back(k);
    auto layout = qp.planInitialLayout(keys);
    for (auto& p : layout) shards[p.shard].oram->access(p.key, OpType::INSERT, ServerProxy::frameStored("v"));
    qp.installInitialLayout(layout);
    qp.finishBootstrap();
    std::mt19937_64 rng(5);
    std::map<int, std::vector<double>> off;
    for (uint32_t e = 1; e <= 240; ++e) {
        EpochNode n; n.epoch_id = e;
        if (!heavy) {
            for (uint32_t i = 0; i < 60; ++i) {
                Txn tx; tx.client_id = i % 4; tx.txn_id = e * 1000 + i;
                Query q; q.op = QueryOp::READ; q.obj_key = keys[rng() % keys.size()]; q.received = q.last_one = true;
                tx.queries.push_back(q); n.txns.push_back(tx);
            }
        } else {
            Txn tx; tx.client_id = 1; tx.txn_id = e * 1000;
            for (uint32_t i = 0; i < 60; ++i) {
                Query q; q.op = QueryOp::UPDATE; q.obj_key = keys[i % 3]; q.received = true; q.last_one = (i == 59);
                q.val = "u" + std::to_string(e) + "." + std::to_string(i);
                tx.queries.push_back(q);
            }
            n.txns.push_back(tx);
        }
        tr.rounds.clear(); tr.recv_since_send = true;
        tr.t0 = Clock::now();
        qp.runEpoch(n);
        // classify rounds: PROBE -> 0, first BATCH_EXEC -> 1, second -> 2, EPOCH_COMMIT -> 3
        int batch_rounds = 0;
        for (auto& r : tr.rounds) {
            int k = -1;
            if (r.first == static_cast<int>(ProxyOp::PROBE_POSMAP)) k = 0;
            else if (r.first == static_cast<int>(ProxyOp::BATCH_EXEC)) k = 1 + batch_rounds++;
            else if (r.first == static_cast<int>(ProxyOp::EPOCH_COMMIT)) k = 3;
            if (k >= 0 && e > 10) off[k].push_back(r.second);   // skip warm-up
        }
    }
    *misses = qp.paceMisses();
    std::string cmd = "rm -rf '" + d + "'"; int rc = std::system(cmd.c_str()); (void)rc;
    return off;
}

int main(int argc, char** argv) {
    const uint32_t pace = argc > 1 ? static_cast<uint32_t>(std::atoi(argv[1])) : 4000;
    const char* names[] = {"Resolve", "access", "eviction", "commit"};
    for (uint32_t p : {0u, pace}) {
        uint64_t mL = 0, mH = 0;
        auto L = run(false, p, &mL), H = run(true, p, &mH);
        std::printf("%s (pace_round_us=%u): deadline misses LIGHT=%llu HEAVY=%llu\n",
                    p ? "PACED  " : "UNPACED", p, (unsigned long long)mL, (unsigned long long)mH);
        for (int k = 0; k < 4; ++k) {
            if (L[k].empty() || H[k].empty()) continue;
            double D, pv = ksP(L[k], H[k], &D);
            auto med = [](std::vector<double> v) { std::sort(v.begin(), v.end()); return v[v.size() / 2]; };
            auto q = [](std::vector<double> v, double f) { std::sort(v.begin(), v.end()); return v[size_t(f * (v.size() - 1))]; };
            double dq = 0;
            for (double f : {0.1, 0.5, 0.9}) dq = std::max(dq, std::fabs(q(L[k], f) - q(H[k], f)));
            std::printf("   %-8s median offset LIGHT %8.1f us  HEAVY %8.1f us   max |quantile diff| (10/50/90%%) %7.2f us   KS D=%.3f p=%.2e\n",
                        names[k], med(L[k]), med(H[k]), dq, D, pv);
            if (p) {
                const double deadline = double(k + 1) * p;
                std::vector<double> lat;
                for (auto* v : {&L[k], &H[k]}) for (double x : *v) lat.push_back(x - deadline);
                std::sort(lat.begin(), lat.end());
                const double p99 = lat[lat.size() * 99 / 100];
                std::printf("            lateness after deadline: min %.1f us, p99 %.1f us, max %.1f us\n",
                            lat.front(), p99, lat.back());
                CHECK(lat.front() >= -1.0, names[k] << ": a round was sent BEFORE its deadline");
                // OS scheduling hiccups (ms-scale outliers) are reported, not
                // asserted; the typical round must start right at its deadline.
                CHECK(lat[lat.size() / 2] < 0.05 * p, names[k] << ": median lateness " << lat[lat.size() / 2] << " us");
                // With microsecond-precise timestamps a KS test also picks up
                // sub-microsecond effects (cache state after the spin); what we
                // bound is the SIZE of any workload-dependent shift.
                CHECK(dq < 5.0, names[k] << ": paced send-time quantiles differ by " << dq << " us");
            }
        }
        if (p) {
            // A miss (event E_time) means the QP was not ready by the deadline,
            // here only because of OS scheduling hiccups of a shared machine;
            // in such a round the send time is NOT protected.  Require a small
            // rate and report it - the deployment must measure its own rate.
            size_t rounds = 0; for (int k = 0; k < 4; ++k) rounds += L[k].size();
            const double rate = double(std::max(mL, mH)) / double(rounds);
            std::printf("   E_time rate (missed deadlines / rounds): %.4f\n", rate);
            CHECK(rate < 0.02, "deadline-miss rate " << rate << " too high (increase pace_round_us)");
        }
    }
    std::cout << (failures ? "FAILURES: " : "ALL PACING CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
