// privacy_audit.cpp - distribution-level checks that connect the code to the
// privacy theorem.  What a test CAN and CANNOT establish:
//
//   * It cannot prove  Pr[Obs(D)=o] <= e^{eps*} Pr[Obs(D')=o]  for all
//     workloads - that is the theorem's job (and its proof).
//   * It CAN check that the code samples from the distribution the theorem
//     analyses, and it CAN falsify the bound.
//
// For a fixed VRO and short adjacent workloads (D, D') this test
//   (1) computes the EXACT distribution of the contact trace under the model
//       of the proof (uniform initial position within V, sibling-cover
//       emission, Root transition T_V) by enumerating every outcome;
//   (2) checks max_o |ln P_D(o)/P_D'(o)| <= eps*  on the exact model;
//   (3) runs the REAL code many times and checks, with a chi-square
//       goodness-of-fit test, that its empirical outcome distribution equals
//       the exact one (both for D and D');
//   (5) NEGATIVE CONTROL: the same audit on a deliberately broken mechanism
//       (Root transition removed) must reject the GOF and give eps_LB > eps*,
//       showing the audit has the power to falsify.
//   (4) computes an empirical DP-audit lower bound
//         eps_LB = max_o ln( LCB[P_D(o)] / UCB[P_D'(o)] )
//       with simultaneous Wilson intervals; eps_LB > eps* would falsify the
//       implementation's privacy (eps_LB <= eps* is necessary, not sufficient).
//
// Level A drives the mechanism code (VroManager::coverShard/rootTransition).
// Level B drives the WHOLE pipeline (QueryProxy::runEpoch -> sealed batches
// -> ServerProxy) and reads the observation exactly as the adversary does:
// which shards receive an access batch in each epoch.
//
// Scope: a single VRO without merges.  Merge phases (stale Type A_rho,
// snapshot sweep, restored Type V, a second merge) are audited by
// test/merge_audit.cpp.
#include "Query_Proxy.h"
#include "Server_Proxy.h"
#include "RingORAM.h"

#include <algorithm>
#include <cmath>
#include <deque>
#include <iostream>
#include <map>
#include <memory>
#include <random>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

// ---------------------------------------------------------------- statistics
static double normSf(double z) { return 0.5 * std::erfc(z / std::sqrt(2.0)); }
static double chi2Sf(double x, double df) {            // Wilson-Hilferty
    if (df <= 0) return 1.0;
    double z = (std::cbrt(x / df) - (1 - 2 / (9 * df))) / std::sqrt(2 / (9 * df));
    return normSf(z);
}
static double invNormSf(double p) {                    // bisection, p in (0, 0.5)
    double lo = 0, hi = 40;
    for (int i = 0; i < 200; ++i) { double m = (lo + hi) / 2; (normSf(m) > p ? lo : hi) = m; }
    return lo;
}
static std::pair<double, double> wilson(double k, double n, double z) {
    double p = k / n, d = 1 + z * z / n, c = p + z * z / (2 * n);
    double h = z * std::sqrt(p * (1 - p) / n + z * z / (4 * n * n));
    return {std::max(0.0, (c - h) / d), std::min(1.0, (c + h) / d)};
}

// ---------------------------------------------------------------- exact model
// Observation of one access: (index in half A, index in half B), coded a*h+b.
struct Model {
    int M;            // |V|
    double r;
    double T(int s, int t) const { return (s == t ? r : 1.0) / (r + M - 1); }
    // Likelihood of one record's observation subsequence, uniform start.
    double lik(const std::vector<int>& obs) const {
        const int h = M / 2;
        std::vector<double> a(M, 1.0 / M), b(M);
        for (int o : obs) {
            int oa = o / h, ob = h + o % h;                  // shard indices in V
            for (int s = 0; s < M; ++s) a[s] *= (s == oa || s == ob) ? 1.0 / h : 0.0;
            for (int t = 0; t < M; ++t) { b[t] = 0; for (int s = 0; s < M; ++s) b[t] += a[s] * T(s, t); }
            a.swap(b);
        }
        double z = 0; for (double v : a) z += v; return z;
    }
    // workload = record id per access step
    double prob(const std::vector<int>& wl, const std::vector<int>& out) const {
        std::map<int, std::vector<int>> per;
        for (size_t i = 0; i < wl.size(); ++i) per[wl[i]].push_back(out[i]);
        double p = 1; for (auto& kv : per) p *= lik(kv.second); return p;
    }
};

static std::vector<int> decode(uint64_t code, int T, int K) {
    std::vector<int> o(T); for (int i = T - 1; i >= 0; --i) { o[i] = static_cast<int>(code % K); code /= K; } return o;
}
static uint64_t encode(const std::vector<int>& o, int K) { uint64_t c = 0; for (int v : o) c = c * K + v; return c; }

struct AuditResult { double eps_exact = 0, eps_lb = 0, eps_hat = 0, gof_p_D = 1, gof_p_D2 = 1; int bins = 0; };

static double gof(const std::vector<double>& P, const std::map<uint64_t, uint64_t>& cnt, uint64_t N, int* nb) {
    double stat = 0, pool_o = 0, pool_e = 0; int bins = 0;
    for (uint64_t c = 0; c < P.size(); ++c) {
        double e = P[c] * N, o = cnt.count(c) ? static_cast<double>(cnt.at(c)) : 0;
        if (e < 5) { pool_o += o; pool_e += e; continue; }
        stat += (o - e) * (o - e) / e; ++bins;
    }
    if (pool_e > 0) { stat += (pool_o - pool_e) * (pool_o - pool_e) / pool_e; ++bins; }
    if (nb) *nb = bins;
    return chi2Sf(stat, bins - 1);
}

static AuditResult audit(const Model& m, const std::vector<int>& D, const std::vector<int>& D2,
                         const std::map<uint64_t, uint64_t>& cD, const std::map<uint64_t, uint64_t>& cD2,
                         uint64_t N) {
    const int T = static_cast<int>(D.size()), K = (m.M / 2) * (m.M / 2);
    const uint64_t nout = static_cast<uint64_t>(std::pow(K, T));
    std::vector<double> PD(nout), PD2(nout);
    AuditResult R;
    double sum1 = 0, sum2 = 0;
    for (uint64_t c = 0; c < nout; ++c) {
        auto o = decode(c, T, K);
        PD[c] = m.prob(D, o); PD2[c] = m.prob(D2, o);
        sum1 += PD[c]; sum2 += PD2[c];
        R.eps_exact = std::max(R.eps_exact, std::fabs(std::log(PD[c] / PD2[c])));
    }
    CHECK(std::fabs(sum1 - 1) < 1e-9 && std::fabs(sum2 - 1) < 1e-9, "exact model does not normalise");
    R.gof_p_D = gof(PD, cD, N, &R.bins);
    R.gof_p_D2 = gof(PD2, cD2, N, nullptr);
    // simultaneous Wilson intervals over all outcomes and both directions
    const double z = invNormSf(0.001 / (4.0 * static_cast<double>(nout)));
    for (uint64_t c = 0; c < nout; ++c) {
        double k1 = cD.count(c) ? static_cast<double>(cD.at(c)) : 0, k2 = cD2.count(c) ? static_cast<double>(cD2.at(c)) : 0;
        auto w1 = wilson(k1, static_cast<double>(N), z), w2 = wilson(k2, static_cast<double>(N), z);
        if (w2.second > 0 && w1.first > 0) R.eps_lb = std::max(R.eps_lb, std::log(w1.first / w2.second));
        if (w1.second > 0 && w2.first > 0) R.eps_lb = std::max(R.eps_lb, std::log(w2.first / w1.second));
        if (k1 >= 1000 && k2 >= 1000) R.eps_hat = std::max(R.eps_hat, std::fabs(std::log(k1 / k2)));
    }
    return R;
}

static double epsStar(double r) { return std::log(r * r * (r * r + 2 * r - 1) / (r + 1)); }

static void report(const char* level, int M, const char* name, const AuditResult& R, double es) {
    std::cout << "  [" << level << "] |V|=" << M << " " << name << ": eps_exact=" << R.eps_exact
              << " eps_hat(cells>=1000)=" << R.eps_hat << " eps_LB(99.9%)=" << R.eps_lb
              << " eps*=" << es << "  GOF[" << R.bins << " bins] p(D)=" << R.gof_p_D << " p(D')=" << R.gof_p_D2 << "\n";
    CHECK(R.bins >= 20, level << " too few GOF bins - increase the sample");
    CHECK(R.eps_exact <= es + 1e-12, level << " exact log-ratio exceeds eps*");
    CHECK(R.eps_lb <= es, level << " empirical lower bound exceeds eps* - privacy FALSIFIED");
    CHECK(R.gof_p_D > 1e-4 && R.gof_p_D2 > 1e-4, level << " code distribution differs from the exact model");
}

// ---------------------------------------------------------------- level A
static void levelA(int M, const std::vector<int>& D, const std::vector<int>& D2, const char* name, uint64_t N,
                   bool broken = false) {
    DeFlexParams P; P.eps_root = 1.0; P.shard_capacity = 1000; P.alpha_load = 0.4;
    VroManager vm; vm.configure(P);
    std::vector<uint32_t> ids; for (int i = 0; i < M; ++i) ids.push_back(static_cast<uint32_t>(10 + i));
    vm.bootstrap(ids, 0);
    const uint32_t vid = vm.vroIdOfShard(ids[0]);
    const Vro& V = vm.vro(vid);
    CHECK(static_cast<int>(V.shards.size()) == M, "single VRO expected");
    const int h = M / 2, K = h * h;
    std::map<uint32_t, int> idx; for (int i = 0; i < M; ++i) idx[V.shards[i]] = i;
    std::mt19937_64 rng(2024);
    auto sample = [&](const std::vector<int>& wl, std::map<uint64_t, uint64_t>& cnt) {
        for (uint64_t n = 0; n < N; ++n) {
            std::map<int, uint32_t> pos;
            std::vector<int> o;
            for (int rec : wl) {
                if (!pos.count(rec)) pos[rec] = V.shards[rng() % M];          // (P2): uniform in V
                uint32_t s = pos[rec], c = vm.coverShard(vid, s, rng);
                int a = std::min(idx[s], idx[c]), b = std::max(idx[s], idx[c]);
                o.push_back(a * h + (b - h));
                pos[rec] = broken ? s : vm.rootTransition(vid, s, rng);   // broken: no remap
            }
            cnt[encode(o, K)]++;
        }
    };
    std::map<uint64_t, uint64_t> cD, cD2;
    sample(D, cD); sample(D2, cD2);
    Model m{M, rootR(P.eps_root)};
    if (broken) {
        AuditResult R = audit(m, D, D2, cD, cD2, N);
        std::cout << "  [negative control: remap removed] |V|=" << M << " " << name << ": eps_LB(99.9%)="
                  << R.eps_lb << " (eps*=" << epsStar(m.r) << ")  GOF p(D)=" << R.gof_p_D << "\n";
        CHECK(R.eps_lb > epsStar(m.r), "negative control: audit failed to falsify a broken mechanism");
        CHECK(R.gof_p_D < 1e-6, "negative control: GOF failed to detect a broken mechanism");
        return;
    }
    report("A mechanism", M, name, audit(m, D, D2, cD, cD2, N), epsStar(m.r));
}

// ---------------------------------------------------------------- level B
struct Shard { std::unique_ptr<RingORAM> oram; std::unique_ptr<ServerProxy> sp; };
class Transport : public ShardTransport {
public:
    std::map<uint32_t, Shard>* sm = nullptr;
    std::vector<std::pair<uint32_t, ProxyOp>> sent;
    void send(uint32_t s, ProxyOp op, const std::string& sealed) override {
        sent.push_back({s, op});
        q_[s].push_back(sm->at(s).sp->handleSealed(op, sealed));
    }
    ProxyOp recv(uint32_t s, std::string& sealed) override {
        auto r = q_[s].front(); q_[s].pop_front(); sealed = r.second; return r.first;
    }
    std::vector<uint32_t> shards() const override { std::vector<uint32_t> o; for (auto& kv : *sm) o.push_back(kv.first); return o; }
private:
    std::map<uint32_t, std::deque<std::pair<ProxyOp, std::string>>> q_;
};

static void levelB(int M, const std::vector<int>& D, const std::vector<int>& D2, const char* name, uint64_t N) {
    DeFlexParams P; P.eps_root = 1.0; P.shard_capacity = 1000; P.alpha_load = 0.4;
    P.sweep_per_epoch = 8; P.evict_every = 1000; P.eta = 0.5; P.kappa = 1;
    P.resolve_list_len = 4; P.q_max = 4; P.record_bytes = 16;
    ChannelKey key{}; key[0] = 9;
    const int h = M / 2, K = h * h;
    auto sample = [&](const std::vector<int>& wl, std::map<uint64_t, uint64_t>& cnt, uint64_t seed0) {
        for (uint64_t n = 0; n < N; ++n) {
            std::map<uint32_t, Shard> shards;
            Transport tr; tr.sm = &shards;
            QueryProxy qp;
            qp.configure(P, seed0 + n);
            qp.setChannelKey(key);
            qp.setTransport(&tr);
            std::vector<uint32_t> ids;
            for (int i = 0; i < M; ++i) {
                uint32_t id = static_cast<uint32_t>(i + 1); ids.push_back(id);
                Shard s; s.oram.reset(new RingORAM());
                s.sp.reset(new ServerProxy(id, 0, s.oram.get(), true, P.shard_capacity + 1));
                s.sp->setChannelKey(key); s.sp->setFixedValueBytes(P.record_bytes);
                shards[id] = std::move(s);
            }
            qp.bootstrapShards(ids);
            auto layout = qp.planInitialLayout({1, 2});                     // records x=1, y=2
            for (auto& p : layout) shards[p.shard].oram->access(p.key, OpType::INSERT, ServerProxy::frameStored("v"));
            qp.installInitialLayout(layout);
            const Vro& V = qp.vros().vro(qp.vros().vroIdOfShard(1));
            std::map<uint32_t, int> idx; for (int i = 0; i < M; ++i) idx[V.shards[i]] = i;
            std::vector<int> o;
            for (size_t t = 0; t < wl.size(); ++t) {
                EpochNode node; node.epoch_id = t;
                Txn tx; tx.client_id = 1; tx.txn_id = static_cast<uint32_t>(t);
                Query q; q.op = QueryOp::READ; q.obj_key = static_cast<uint32_t>(wl[t] + 1); q.received = q.last_one = true;
                tx.queries.push_back(q); node.txns.push_back(tx);
                tr.sent.clear();
                qp.runEpoch(node);
                std::vector<int> got;                                         // ADVERSARY VIEW:
                for (auto& sv : tr.sent) if (sv.second == ProxyOp::BATCH_EXEC) got.push_back(idx[sv.first]);
                std::sort(got.begin(), got.end());
                if (got.size() != 2 || got[0] >= h || got[1] < h) { CHECK(false, "unexpected batch pattern"); return; }
                o.push_back(got[0] * h + (got[1] - h));
            }
            cnt[encode(o, K)]++;
        }
    };
    std::map<uint64_t, uint64_t> cD, cD2;
    sample(D, cD, 1000000); sample(D2, cD2, 9000000);
    Model m{M, rootR(P.eps_root)};
    report("B pipeline ", M, name, audit(m, D, D2, cD, cD2, N), epsStar(m.r));
}

int main(int argc, char** argv) {
    const uint64_t NA = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 400000;
    const uint64_t NB = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 40000;
    // records: 0 = x, 1 = y.  Each pair differs in exactly one access (Def. 4.3).
    struct W { const char* name; std::vector<int> D, D2; };
    std::vector<W> ws = {
        {"xxxx vs xxyx", {0, 0, 0, 0}, {0, 0, 1, 0}},
        {"xxxx vs yxxx", {0, 0, 0, 0}, {1, 0, 0, 0}},
        {"xyxy vs xyyy", {0, 1, 0, 1}, {0, 1, 1, 1}},
    };
    std::cout << "privacy audit (eps_root = 1, eps* = " << epsStar(rootR(1.0)) << ")\n";
    std::vector<W> ws3 = {                                   // |V| = 8: 16 outcomes per step
        {"xxx vs xyx", {0, 0, 0}, {0, 1, 0}},
        {"xxx vs yxx", {0, 0, 0}, {1, 0, 0}},
        {"xyx vs xyy", {0, 1, 0}, {0, 1, 1}},
    };
    for (auto& w : ws)  levelA(4, w.D, w.D2, w.name, NA);
    for (auto& w : ws3) levelA(8, w.D, w.D2, w.name, NA);
    for (auto& w : ws) levelB(4, w.D, w.D2, w.name, NB);
    levelA(4, ws[0].D, ws[0].D2, ws[0].name, 100000, /*broken=*/true);   // fixed N: needs power
    std::cout << (failures ? "FAILURES: " : "ALL AUDIT CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
