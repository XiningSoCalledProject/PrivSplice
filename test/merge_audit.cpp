// merge_audit.cpp - exhaustive privacy audit ACROSS TWO MERGES.
//
// Lifecycle (driven through the real VroManager, eviction window W = 1):
//   epoch 0 : A = {1,2} (bootstrap) and B = {3,4} (IOO) ; x in A, y in B
//             end of epoch 0: merge A,B -> V1 = {1,2,3,4}  (snapshot {x,y})
//   epoch 1 : IOOs {5,6}, {7,8}; end of epoch 1: merge -> V2 (empty snapshot)
//   V1 sweep (|V1|C/b = 4 epochs), V2 sweep, then merge V1,V2 -> V (8 shards,
//   snapshot {x,y}), V sweep (8 epochs).
// The adversary's view is the sibling-pair trace of every slot that touches
// x or y (workload accesses and SWEEP accesses); padding / dummy slots are
// independent of the data and identical in law under D and D', so they are
// left out of the outcome.  The sweep order sigma is fixed by the PRP key, so
// the audit is conditioned on omega = (sigma, pi), as the proof is.
//
// For each adjacent pair (D, D') differing in ONE access - at epoch 1 (V1,
// x and y still stale: supports A and B), epoch 5 (V1 after its sweep:
// restored Type V), epoch 7 (V right after the second merge, stale halves) -
// the test
//   (1) enumerates EVERY outcome (about 10^6) and computes P_D, P_D' exactly
//       with per-record HMMs: uniform start on the initial VRO, emission
//       1/|half| when the record's shard is in the observed pair, transition
//       T_V (r on the diagonal, 1 elsewhere, / (r+|V|-1)) with the VRO the
//       record belongs to at that slot; merges do not move records;
//   (2) checks max_o |ln P_D/P_D'| <= eps*  (the theorem's bound);
//   (3) runs the real code N times and checks goodness of fit to the exact
//       distribution (the code implements the analysed mechanism, merges,
//       snapshot sweep and half structure included);
//   (4) computes the empirical DP lower bound eps_LB (must be <= eps*);
//   (5) NEGATIVE CONTROL: a broken merge whose halves are NOT the two merged
//       VROs (interleaved) must be caught (GOF rejects, eps_LB > eps*).
// It also asserts the structural invariants: halves of a merged VRO are its
// two parents (D2/D3), each snapshot record is swept exactly once per sweep,
// merges happen only at window ends between sweep-done VROs of equal size.
#include "Relocation.h"

#include <algorithm>
#include <cmath>
#include <iostream>
#include <map>
#include <random>
#include <set>
#include <vector>

static int failures = 0;
#define CHECK(c, msg) do { if (!(c)) { ++failures; std::cerr << "FAIL: " << msg << "\n"; } } while (0)

static double normSf(double z) { return 0.5 * std::erfc(z / std::sqrt(2.0)); }
static double chi2Sf(double x, double df) {
    if (df <= 0) return 1.0;
    double z = (std::cbrt(x / df) - (1 - 2 / (9 * df))) / std::sqrt(2 / (9 * df));
    return normSf(z);
}
static double invNormSf(double p) { double lo = 0, hi = 40; for (int i = 0; i < 200; ++i) { double m = (lo + hi) / 2; (normSf(m) > p ? lo : hi) = m; } return lo; }
static std::pair<double, double> wilson(double k, double n, double z) {
    double p = k / n, d = 1 + z * z / n, c = p + z * z / (2 * n);
    double h = z * std::sqrt(p * (1 - p) / n + z * z / (4 * n * n));
    return {std::max(0.0, (c - h) / d), std::min(1.0, (c + h) / d)};
}

// One observed slot: which record (0 = x, 1 = y), the VRO's shard list at
// that moment (halves = first / second half) and the epoch.
struct Touch { int rec; std::vector<uint32_t> shards; uint64_t epoch; bool sweep; };

// ------------------------------------------------------------- lifecycle
struct Lifecycle {
    DeFlexParams P;
    VroManager vm;
    uint64_t tag[2] = {0, 0};
    std::set<uint64_t> merge_epochs;
};

static DeFlexParams params() {
    DeFlexParams P;
    P.eps_root = 1.0; P.shard_capacity = 2; P.alpha_load = 0.5;
    P.sweep_per_epoch = 2; P.evict_every = 1; P.eta = 0.5; P.kappa = 1;
    P.resolve_list_len = 8; P.q_max = 1; P.record_bytes = 8;
    return P;
}

// Runs the lifecycle once, calling visit(touch, vm) at every slot that touches
// x or y, in slot order.  `wl` maps epoch -> record accessed by the workload.
template <class Visit>
static void runLifecycle(const std::map<uint64_t, int>& wl, Visit&& visit, uint64_t epochs,
                         std::vector<Touch>* schedule) {
    Lifecycle L; L.P = params();
    L.vm.configure(L.P);
    L.vm.bootstrap({1, 2}, 0);
    L.vm.activateIoo(3, 4, 0);
    L.tag[0] = L.vm.registerBootstrapRecord(1);      // handle of x (VRO A)
    L.tag[1] = L.vm.registerBootstrapRecord(3);      // handle of y (VRO B)
    std::map<uint32_t, uint64_t> swept_in;           // VRO id -> sweep touches of x/y
    for (uint64_t e = 0; e < epochs; ++e) {
        auto touch = [&](int rec, uint32_t vid, bool sweep) {
            Touch t{rec, L.vm.vro(vid).shards, e, sweep};
            if (schedule) schedule->push_back(t);
            visit(t, L.vm, vid);
            L.vm.noteSlot(vid);
        };
        auto w = wl.find(e);
        // A record always lies in the VRO that contains its initial shards.
        if (w != wl.end()) touch(w->second, L.vm.vroIdOfShard(w->second == 0 ? 1 : 3), false);
        for (const auto& it : L.vm.nextSweepItems()) {
            if (it.padding) { L.vm.noteSlot(it.vro_id); continue; }
            int rec = (it.tag == L.tag[0]) ? 0 : (it.tag == L.tag[1]) ? 1 : -1;
            CHECK(rec >= 0, "sweep item with unknown handle");
            swept_in[it.vro_id] += 1;
            touch(rec, it.vro_id, true);
        }
        if (e == 1) { L.vm.activateIoo(5, 6, e); L.vm.activateIoo(7, 8, e); }
        std::vector<uint32_t> before = L.vm.aliveIds();
        auto formed = L.vm.finishEvictionWindow(e);
        for (uint32_t id : formed) {
            const Vro& v = L.vm.vro(id);
            // halves must be exactly the two merged VROs
            std::set<uint32_t> h1(v.shards.begin(), v.shards.begin() + v.half());
            std::set<uint32_t> h2(v.shards.begin() + v.half(), v.shards.end());
            bool ok = false;
            for (uint32_t a : before) for (uint32_t b : before) {
                if (a == b) continue;
                const Vro& va = L.vm.vro(a); const Vro& vb = L.vm.vro(b);
                if (std::set<uint32_t>(va.shards.begin(), va.shards.end()) == h1 &&
                    std::set<uint32_t>(vb.shards.begin(), vb.shards.end()) == h2) {
                    ok = true;
                    CHECK(va.level == vb.level && va.sweep_done && vb.sweep_done, "merge of unequal or unswept VROs");
                }
            }
            CHECK(ok, "merged VRO's halves are not its two parents");
            L.merge_epochs.insert(e);
        }
    }
    for (auto& kv : swept_in) {
        const Vro& v = L.vm.vro(kv.first);
        CHECK(kv.second == 2 || v.snapshot_total == 0, "snapshot of VRO " << kv.first << " swept " << kv.second << " records, expected 2");
    }
    static bool printed = false;
    if (!printed && schedule) {
        printed = true;
        std::cout << "  lifecycle: merges at end of epochs";
        for (auto e : L.merge_epochs) std::cout << " " << e;
        std::cout << "; observed slots:";
        for (auto& t : *schedule) std::cout << " e" << t.epoch << (t.sweep ? "s" : "w") << (t.rec ? "y" : "x") << "/" << t.shards.size();
        std::cout << "\n";
    }
}

// ------------------------------------------------------------- exact model
struct Exact {
    double r;
    std::vector<Touch> sched;           // record field = who is touched under this workload
    std::vector<int> K;                 // options per slot = h*h
    uint64_t nout = 1;
    explicit Exact(double r_, std::vector<Touch> s) : r(r_), sched(std::move(s)) {
        for (auto& t : sched) { int h = static_cast<int>(t.shards.size() / 2); K.push_back(h * h); nout *= static_cast<uint64_t>(h * h); }
    }
    double prob(uint64_t code) const {
        std::vector<int> o(sched.size());
        for (int i = static_cast<int>(sched.size()) - 1; i >= 0; --i) { o[i] = static_cast<int>(code % K[i]); code /= K[i]; }
        double p = 1;
        for (int rec = 0; rec < 2; ++rec) {
            std::vector<double> a(9, 0.0), b(9);
            const std::vector<uint32_t> init = rec == 0 ? std::vector<uint32_t>{1, 2} : std::vector<uint32_t>{3, 4};
            for (uint32_t s : init) a[s] = 0.5;
            for (size_t i = 0; i < sched.size(); ++i) {
                if (sched[i].rec != rec) continue;
                const auto& V = sched[i].shards; const size_t h = V.size() / 2, M = V.size();
                const uint32_t sa = V[o[i] / h], sb = V[h + o[i] % h];
                for (uint32_t s = 1; s <= 8; ++s) a[s] *= (s == sa || s == sb) ? 1.0 / h : 0.0;
                std::fill(b.begin(), b.end(), 0.0);
                for (uint32_t s : V) for (uint32_t t : V) b[t] += a[s] * ((s == t) ? r : 1.0) / (r + M - 1);
                a.swap(b);
            }
            double z = 0; for (double v : a) z += v; p *= z;
        }
        return p;
    }
};

static double epsStar(double r) { return std::log(r * r * (r * r + 2 * r - 1) / (r + 1)); }

// ------------------------------------------------------------- sampling
// Runs N trials in lockstep through ONE lifecycle (the schedule is identical
// in every trial), each with its own positions.  Every observed slot is
// recorded as the unordered shard pair (a<b, indices into the VRO's shard
// list) coded a*M+b, so a broken mechanism that produces same-half pairs is
// representable.  Returns an N x S matrix (row-major).
static std::vector<uint8_t> sample(const std::map<uint64_t, int>& wl, uint64_t N, uint64_t epochs,
                                   uint64_t seed, bool broken, std::vector<Touch>* sched, size_t& S) {
    std::mt19937_64 rng(seed);
    std::vector<uint32_t> px(N), py(N);
    std::vector<std::vector<uint8_t>> cols;
    for (uint64_t n = 0; n < N; ++n) { px[n] = 1 + rng() % 2; py[n] = 3 + rng() % 2; }
    runLifecycle(wl, [&](const Touch& t, const VroManager& vm, uint32_t vid_hint) {
        std::vector<uint32_t>& pos = t.rec == 0 ? px : py;
        const auto& V = t.shards; const size_t M = V.size();
        std::map<uint32_t, size_t> idx; for (size_t i = 0; i < M; ++i) idx[V[i]] = i;
        cols.emplace_back(N);
        auto& col = cols.back();
        for (uint64_t n = 0; n < N; ++n) {
            const uint32_t s = pos[n];
            const uint32_t vid = vm.vroIdOfShard(s);
            if (vid != vid_hint) { CHECK(false, "record outside its VRO"); return; }
            uint32_t c;
            if (!broken) c = vm.coverShard(vid, s, rng);
            else {                                         // broken merge: interleaved halves
                std::vector<uint32_t> other;
                const size_t i = idx[s];
                for (size_t j = 0; j < M; ++j) if ((j % 2) != (i % 2)) other.push_back(V[j]);
                c = other[rng() % other.size()];
            }
            const size_t a = std::min(idx[s], idx[c]), b = std::max(idx[s], idx[c]);
            col[n] = static_cast<uint8_t>(a * M + b);
            pos[n] = vm.rootTransition(vid, s, rng);
        }
    }, epochs, sched);
    S = cols.size();
    std::vector<uint8_t> out(N * S);
    for (size_t j = 0; j < S; ++j) for (uint64_t n = 0; n < N; ++n) out[n * S + j] = cols[j][n];
    return out;
}

// Projection of an outcome onto a subset of slots, base-64 code.
static uint64_t project(const uint8_t* row, const std::vector<size_t>& G) {
    uint64_t c = 0; for (size_t j : G) c = c * 64 + row[j]; return c;
}

struct ProjResult { double gof_D = 1, gof_D2 = 1, eps_lb = 0, eps_exact = 0; int bins = 0; };
struct Result { double eps_exact = 0; uint64_t nout = 0; std::vector<ProjResult> proj; };

static double gofMap(const std::map<uint64_t, double>& P, const std::map<uint64_t, uint64_t>& cnt, uint64_t N, int* nb) {
    double stat = 0, po = 0, pe = 0; int bins = 0;
    std::set<uint64_t> keys; for (auto& kv : P) keys.insert(kv.first); for (auto& kv : cnt) keys.insert(kv.first);
    for (uint64_t k : keys) {
        double e = P.count(k) ? P.at(k) * N : 0, o = cnt.count(k) ? double(cnt.at(k)) : 0;
        if (e < 5) { po += o; pe += e; continue; }
        stat += (o - e) * (o - e) / e; ++bins;
    }
    if (pe > 0) { stat += (po - pe) * (po - pe) / pe; ++bins; }
    else if (po > 0) stat = INFINITY;                  // mass on impossible outcomes
    if (nb) *nb = bins;
    return std::isinf(stat) ? 0.0 : chi2Sf(stat, bins - 1);
}

static Result audit(const std::map<uint64_t, int>& D, const std::map<uint64_t, int>& D2, uint64_t N,
                    uint64_t epochs, bool broken, const std::vector<std::vector<size_t>>& projections) {
    std::vector<Touch> sD, sD2;
    size_t S = 0, S2 = 0;
    auto oD = sample(D, N, epochs, 11, broken, &sD, S);
    auto oD2 = sample(D2, N, epochs, 29, broken, &sD2, S2);
    const double r = rootR(1.0);
    Exact mD(r, sD), mD2(r, sD2);
    CHECK(mD.nout == mD2.nout && S == S2, "adjacent workloads must have the same public slot structure");
    Result R; R.nout = mD.nout;
    std::vector<std::map<uint64_t, double>> PD(projections.size()), PD2(projections.size());
    double s1 = 0, s2 = 0;
    std::vector<uint8_t> row(S);
    for (uint64_t c = 0; c < mD.nout; ++c) {
        const double p1 = mD.prob(c), p2 = mD2.prob(c);
        s1 += p1; s2 += p2;
        if (p1 > 0 || p2 > 0) R.eps_exact = std::max(R.eps_exact, (p1 > 0 && p2 > 0) ? std::fabs(std::log(p1 / p2)) : INFINITY);
        uint64_t cc = c;                                  // decode to pair codes
        for (int i = static_cast<int>(S) - 1; i >= 0; --i) {
            const size_t M = mD.sched[i].shards.size(), h = M / 2;
            const uint64_t o = cc % mD.K[i]; cc /= mD.K[i];
            row[i] = static_cast<uint8_t>((o / h) * M + (h + o % h));
        }
        for (size_t g = 0; g < projections.size(); ++g) {
            const uint64_t k = project(row.data(), projections[g]);
            PD[g][k] += p1; PD2[g][k] += p2;
        }
    }
    CHECK(std::fabs(s1 - 1) < 1e-9 && std::fabs(s2 - 1) < 1e-9, "exact model does not normalise");
    for (size_t g = 0; g < projections.size(); ++g) {
        std::map<uint64_t, uint64_t> c1, c2;
        for (uint64_t n = 0; n < N; ++n) { c1[project(&oD[n * S], projections[g])]++; c2[project(&oD2[n * S], projections[g])]++; }
        ProjResult pr;
        pr.gof_D = gofMap(PD[g], c1, N, &pr.bins);
        pr.gof_D2 = gofMap(PD2[g], c2, N, nullptr);
        for (auto& kv : PD[g]) {
            double q = PD2[g].count(kv.first) ? PD2[g][kv.first] : 0;
            if (kv.second > 0 && q > 0) pr.eps_exact = std::max(pr.eps_exact, std::fabs(std::log(kv.second / q)));
        }
        std::set<uint64_t> keys; for (auto& kv : c1) keys.insert(kv.first); for (auto& kv : c2) keys.insert(kv.first);
        const double z = invNormSf(0.001 / (4.0 * double(keys.size()) * double(projections.size())));
        for (uint64_t k : keys) {
            double k1 = c1.count(k) ? double(c1[k]) : 0, k2 = c2.count(k) ? double(c2[k]) : 0;
            auto w1 = wilson(k1, double(N), z), w2 = wilson(k2, double(N), z);
            if (w1.first > 0) pr.eps_lb = std::max(pr.eps_lb, std::log(w1.first / w2.second));
            if (w2.first > 0) pr.eps_lb = std::max(pr.eps_lb, std::log(w2.first / w1.second));
        }
        R.proj.push_back(pr);
    }
    return R;
}

int main(int argc, char** argv) {
    const uint64_t N = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 4000000;
    const uint64_t epochs = 15;
    const double es = epsStar(rootR(1.0));
    std::cout << "merge audit (eps_root = 1, eps* = " << es << ", N = " << N << " per workload)\n";
    const std::map<uint64_t, int> base = {{0, 0}, {1, 0}, {5, 0}, {7, 0}};   // x at epochs 0,1,5,7
    struct Case { const char* name; uint64_t epoch; };
    const Case cases[] = {
        {"epoch 1: V1 just merged, x,y stale (supports A / B)", 1},
        {"epoch 5: V1 after its snapshot sweep (restored)", 5},
        {"epoch 7: V = V1+V2 just merged, stale halves", 7},
    };
    // Projections of the 8-slot outcome (slot order printed above):
    //   V1 phase   : slots 1..4  (e1 access, V1 sweep of x and y, e5 access)
    //   across merge: slots 4..6 (last V1 access, first V access, V sweep of x)
    //   V phase    : slots 5..7
    const std::vector<std::vector<size_t>> proj = {{1, 2, 3, 4}, {4, 5, 6}, {5, 6, 7}};
    const char* pname[] = {"V1 phase    ", "across merge", "V phase     "};
    for (const auto& cs : cases) {
        auto D2 = base; D2[cs.epoch] = 1;
        Result R = audit(base, D2, N, epochs, false, proj);
        std::cout << "  [" << cs.name << "]\n      full outcome space " << R.nout << ": eps_exact=" << R.eps_exact
                  << " (eps*=" << es << ")\n";
        CHECK(R.eps_exact <= es + 1e-12, cs.name << ": exact log-ratio exceeds eps*");
        for (size_t g = 0; g < proj.size(); ++g) {
            const auto& p = R.proj[g];
            std::cout << "      " << pname[g] << ": GOF[" << p.bins << " bins] p(D)=" << p.gof_D << " p(D')=" << p.gof_D2
                      << "  eps_exact(proj)=" << p.eps_exact << "  eps_LB(99.9%)=" << p.eps_lb << "\n";
            CHECK(p.gof_D > 1e-4 && p.gof_D2 > 1e-4, cs.name << " / " << pname[g] << ": code distribution differs from the exact model");
            CHECK(p.eps_lb <= es, cs.name << " / " << pname[g] << ": empirical lower bound exceeds eps* - FALSIFIED");
            CHECK(p.bins >= 50, cs.name << " / " << pname[g] << ": too few GOF bins");
        }
    }
    {   // negative control
        auto D2 = base; D2[1] = 1;
        Result R = audit(base, D2, N / 4, epochs, true, proj);
        std::cout << "  [negative control: merged halves interleaved, not the two parents] V1-phase eps_LB(99.9%)="
                  << R.proj[0].eps_lb << " (eps*=" << es << "), GOF p(D)=" << R.proj[0].gof_D << "\n";
        CHECK(R.proj[0].eps_lb > es, "negative control: audit failed to falsify a broken merge");
        CHECK(R.proj[0].gof_D < 1e-6, "negative control: GOF failed to detect a broken merge");
    }
    std::cout << (failures ? "FAILURES: " : "ALL MERGE-AUDIT CHECKS PASSED ") << failures << "\n";
    return failures ? 1 : 0;
}
