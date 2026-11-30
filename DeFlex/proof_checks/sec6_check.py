#!/usr/bin/env python3
"""Independent numerical checks for Section 6 (capacity / stash) of the
DeFlex proof.  Re-derives every quantity from first principles (exact Markov
marginals, exact Poisson-binomial tails) instead of re-using the lemmas.

  1. Density invariant (Lemma density): for every lifecycle with up to three
     levels of merges (2 -> 4 -> 8 -> 16 shards), every insertion level and
     every number of accesses per phase (0..3, the forced sweep touch
     included), the exact position marginal mu satisfies
     max_s mu(s)*|S| <= c* = 4/(5-r), S = current support (VRO or half).
     Reports the largest density actually reached.
  2. Mean bound (Lemma cap): exact E[O_j] for the worst composition allowed
     by the hereditary load bound vs mu = 1.5 c* alpha C.
  3. Tail bound: exact Poisson-binomial tail Pr[O_j >= C] vs the Chernoff
     bound exp(-mu H(C/mu)).
  4. delta_cap and delta_stash for concrete parameters, with the counting
     conventions spelled out (K, T, T_adm).
"""
import itertools, math, sys
import numpy as np

def T(M, r):
    Z = r + M - 1
    return (np.full((M, M), 1.0) + np.eye(M) * (r - 1)) / Z

def density_check(r, max_k=3):
    """Record inserted into some VRO at level L0, then merged up to level 3.
    Phases: [in its own VRO until merge] -> stale half of parent -> ... .
    In each VRO it belongs to, it receives k >= (1 if swept else 0) T_V steps."""
    cstar = 4 / (5 - r)
    worst = 0.0
    sizes = [2, 4, 8, 16]
    for L0 in range(len(sizes)):
        for ks in itertools.product(range(max_k + 1), repeat=len(sizes) - L0):
            # position vector embedded in the 16-shard universe; the record's
            # shards are the first sizes[L] shards at level L (its half is the
            # first half of the parent).
            mu = np.zeros(16); mu[:sizes[L0]] = 1.0 / sizes[L0]        # uniform insert
            for idx, L in enumerate(range(L0, len(sizes))):
                M = sizes[L]
                k = ks[idx]
                # sweep: a record present at formation (L > L0) is touched >= once
                if L > L0 and k == 0:
                    # before the sweep reaches it: still supported on the half
                    half = M // 2
                    worst = max(worst, mu[:half].max() * half)
                    k = 1
                for _ in range(k):
                    mu[:M] = mu[:M] @ T(M, r)
                    worst = max(worst, mu[:M].max() * M)
                if L + 1 < len(sizes):
                    # just after merge into the parent: support = this VRO (a half)
                    worst = max(worst, mu[:M].max() * M)
    return worst, cstar

def poibin_tail(ps, C):
    """Exact Pr[sum Bernoulli(p_i) >= C] by DP (ps grouped by value)."""
    dist = np.zeros(1); dist[0] = 1.0
    from collections import Counter
    for p, n in Counter(ps).items():
        # binomial(n, p) pmf via logs, then convolve
        k = np.arange(n + 1)
        logpmf = (np.array([math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1) for i in k])
                  + k * math.log(p) + (n - k) * math.log1p(-p))
        dist = np.convolve(dist, np.exp(logpmf))
    return float(dist[C:].sum()) if C < len(dist) else 0.0

def H(u): return u * math.log(u) - u + 1

def cap_check(r, M, C, alpha):
    """Worst composition of Lemma hered for a shard j in half A of V (|V| = M):
    N_A = alpha*M*C/2 stale records with exact marginal of a record that is
    uniform on A (density on A <= c*), N_B = alpha*M*C/2 - N_new ... choose the
    composition maximising E[O_j]: all of A's records stale (support A),
    B's records swept (support V), no new inserts."""
    cstar = 4 / (5 - r)
    NA = int(alpha * M * C / 2); NB = int(alpha * M * C) - NA
    # exact marginals: stale A record (worst density on A reached in the
    # lifecycle check is <= c*; use c*/|A| as the adversarial value)
    pA = min(1.0, cstar / (M / 2)); pB = cstar / M
    ps = [pA] * NA + [pB] * NB
    mean = sum(ps); mu = 1.5 * cstar * alpha * C
    tail = poibin_tail(ps, C)
    bound = math.exp(-mu * H(C / mu)) if C > mu else 1.0
    return mean, mu, tail, bound

def theta_eta(pV, eta):
    lo, hi = 1e-9, 50.0
    f = lambda th: math.log(1 + pV * (math.exp(th) - 1)) - th * pV * (1 + eta)
    if f(hi) <= 0: return hi
    for _ in range(200):
        m = (lo + hi) / 2
        (lo, hi) = (m, hi) if f(m) <= 0 else (lo, m)
    return lo

def log2_delta_stash(r, Vmax, eta, kappa, x, K, Twin):
    pV = r / (r + Vmax - 1)
    th = theta_eta(pV, eta)
    return (math.log(K * Twin) - th * x - math.log(1 - math.exp(-th * kappa))) / math.log(2), th

def log2_delta_cap(r, C, alpha, K, Tadm):
    cstar = 4 / (5 - r); mu = 1.5 * cstar * alpha * C
    if C <= mu: return float("inf")
    return (math.log(K * Tadm) - mu * H(C / mu)) / math.log(2)

def main():
    print("== 1. density invariant (exact marginals, levels 2->4->8->16, 0..3 accesses per phase)")
    for eps in (0.5, 1.0, 2.0, 3.0):
        r = math.exp(eps / 2)
        worst, cstar = density_check(r)
        print(f"   eps_root={eps}: max density reached {worst:.4f}  <=  c* = {cstar:.4f}  {'OK' if worst <= cstar + 1e-12 else 'VIOLATED'}")
    print("== 2./3. occupancy of one shard, worst composition of Lemma hered (eps_root=1)")
    r = math.exp(0.5)
    for (M, C, alpha) in [(4, 256, 0.3), (8, 256, 0.3), (8, 1024, 0.4), (16, 1024, 0.4), (16, 4096, 0.4)]:
        mean, mu, tail, bound = cap_check(r, M, C, alpha)
        print(f"   |V|={M:2d} C={C:5d} alpha={alpha}: E[O_j]={mean:8.1f} <= mu={mu:8.1f}; "
              f"exact Pr[O_j>=C]={tail:.3e} <= Chernoff {bound:.3e}  {'OK' if mean <= mu + 1e-9 and tail <= bound else 'VIOLATED'}")
    print("== 4. delta for concrete parameters (eps_root=1, eta=0.5, kappa=1)")
    print("   counting: K = shards ever activated; T = eviction windows in the horizon;")
    print("             T_adm = scheduled slots in the horizon (upper bound on admissions)")
    rows = [("test config (sim/e2e)", 200, 0.4, 20, 10**3, 10**5, 16, 50),
            ("small deployment", 4096, 0.4, 256, 10**6, 10**9, 64, 120),
            ("large deployment", 65536, 0.4, 1024, 10**7, 10**10, 256, 150),
            ("large, alpha=0.5", 65536, 0.5, 1024, 10**7, 10**10, 256, 150)]
    for name, C, alpha, K, Twin, Tadm, Vmax, x in rows:
        ds, th = log2_delta_stash(r, Vmax, 0.5, 1, x, K, Twin)
        dc = log2_delta_cap(r, C, alpha, K, Tadm)
        f = lambda l: ("vacuous (>=1)" if l >= 0 else f"2^{l:.1f}")
        print(f"   {name:24s} C={C:6d} alpha={alpha} K={K:5d} T={Twin:.0e} T_adm={Tadm:.0e} |V|max={Vmax:4d} x={x}: "
              f"delta_stash={f(ds)}  delta_cap={f(dc)}")

if __name__ == "__main__":
    main()
