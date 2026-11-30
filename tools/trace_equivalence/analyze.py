#!/usr/bin/env python3
"""(M5) trace-equivalence analyzer.

usage: analyze.py ops.csv storage.csv [--alpha 0.001] [--target-effect 0.05] [--no-timing]

--no-timing drops the duration tests (structural trace only); the verdict
says so.  Timing must then be measured separately on the deployment, where
it includes network and storage latency.

ops.csv     : start_ns,end_ns,pattern[,key]     (driver.cpp)
storage.csv : t_ns,dir,bytes,bucket             (trace_log.h; relay.py gives bucket=-1)

Exit code / verdict
  0  NOT REJECTED   no test rejects, and every test can detect the target effect
  1  REJECTED       some test (or a deterministic check) separates a pattern
  2  INCONCLUSIVE   nothing rejected, but the sample is too small to detect
                    the target effect, or the trace has no bucket IDs
Passing is evidence at the stated level and power, not a proof.

Why no permutation test: with Bonferroni over k tests the per-test level is
alpha/k (e.g. 0.001/18 = 5.6e-5), while a permutation test with P
permutations cannot return p < 1/(P+1) (5.0e-4 for P = 2000) - it can never
reject.  All tests below use analytic p-values that reach any level:
  * discrete features : chi-square test of homogeneity (sparse cells pooled),
                        plus DETERMINISTIC checks (a value that occurs >= 5
                        times in one pattern and never in the other; constant
                        features with different constants) that fail outright;
  * duration          : two-sample Kolmogorov-Smirnov (asymptotic p);
  * bucket level      : per-window max bucket id (chi-square on pooled
                        quantile bins), ordered event signature (dir, bytes,
                        depth-free), and RE-ACCESS CORRELATION: overlap between
                        the buckets of a window on key k and the window of k's
                        previous access, compared with the overlap between
                        a random earlier window of the same pattern (a
                        missing remap shows up here).  Only interpretable when
                        the size features pass: if patterns read different
                        numbers of buckets, the previous window's size
                        confounds this test.
Power: every row prints the minimum detectable effect (MDE) at 80% power for
the per-test level - KS distance for durations, absolute difference of one
category probability for chi-square tests.  A test whose MDE exceeds
--target-effect makes the overall verdict INCONCLUSIVE instead of PASS.
"""
import bisect, csv, math, random, sys
from collections import Counter, defaultdict
from statistics import NormalDist

Z = NormalDist()

# ------------------------------------------------------------------ stats
def gammaincc(a, x):
    """Regularized upper incomplete gamma Q(a, x)."""
    if x <= 0: return 1.0
    gln = math.lgamma(a)
    if x < a + 1:
        ap, s, d = a, 1.0 / a, 1.0 / a
        for _ in range(10000):
            ap += 1; d *= x / ap; s += d
            if abs(d) < abs(s) * 1e-15: break
        return max(0.0, 1.0 - s * math.exp(-x + a * math.log(x) - gln))
    b = x + 1 - a; c = 1e300; d = 1 / b; h = d
    for i in range(1, 10000):
        an = -i * (i - a); b += 2
        d = an * d + b; d = 1e-300 if abs(d) < 1e-300 else d
        c = b + an / c; c = 1e-300 if abs(c) < 1e-300 else c
        d = 1 / d; de = d * c; h *= de
        if abs(de - 1) < 1e-15: break
    return math.exp(-x + a * math.log(x) - gln) * h

def chi2_homog(a, b, min_exp=5.0):
    """Two-sample chi-square homogeneity on categorical values -> (p, stat, df)."""
    ca, cb = Counter(a), Counter(b); na, nb = len(a), len(b); n = na + nb
    cats = sorted(set(ca) | set(cb), key=lambda k: -(ca[k] + cb[k]))
    bins, pool = [], [0, 0]
    for k in cats:
        tot = ca[k] + cb[k]
        if min(tot * na / n, tot * nb / n) >= min_exp: bins.append([ca[k], cb[k]])
        else: pool[0] += ca[k]; pool[1] += cb[k]
    if sum(pool):
        if bins and min(sum(pool) * na / n, sum(pool) * nb / n) < min_exp:
            bins[-1][0] += pool[0]; bins[-1][1] += pool[1]
        else: bins.append(pool)
    if len(bins) < 2: return 1.0, 0.0, 0
    stat = 0.0
    for x, y in bins:
        t = x + y
        for o, m in ((x, na), (y, nb)):
            e = t * m / n
            stat += (o - e) ** 2 / e
    df = len(bins) - 1
    return gammaincc(df / 2, stat / 2), stat, df

def ks(a, b):
    a, b = sorted(a), sorted(b); na, nb = len(a), len(b)
    i = j = 0; d = 0.0
    while i < na and j < nb:
        x = min(a[i], b[j])
        while i < na and a[i] <= x: i += 1
        while j < nb and b[j] <= x: j += 1
        d = max(d, abs(i / na - j / nb))
    en = math.sqrt(na * nb / (na + nb)); lam = (en + 0.12 + 0.11 / en) * d
    p = 2 * sum((-1) ** (k - 1) * math.exp(-2 * k * k * lam * lam) for k in range(1, 101))
    return min(max(p, 0.0), 1.0), d

def mde_ks(n, m, level):          # critical KS distance (~MDE)
    return math.sqrt(-math.log(level / 2) / 2) * math.sqrt((n + m) / (n * m))

def mde_prop(n, m, level, power=0.8):   # one category probability difference, worst case p=1/2
    return (Z.inv_cdf(1 - level / 2) + Z.inv_cdf(power)) * math.sqrt(0.25 * (1 / n + 1 / m))

def deterministic(a, b, level):
    """Hard failures that need no distributional assumption:
    (1) both samples constant with different constants;
    (2) a value occurring c times in total, ALL in one sample, where under H0
        (same distribution) that has probability frac^c; flagged only when
        K * frac^c < level (K = number of distinct values, Bonferroni), so a
        rare value seen a handful of times is NOT a failure."""
    sa, sb = set(a), set(b)
    if len(sa) == 1 and len(sb) == 1 and sa != sb:
        return f"constant {next(iter(sa))} vs {next(iter(sb))}"
    ca, cb = Counter(a), Counter(b)
    K = len(set(ca) | set(cb)); fa = len(a) / (len(a) + len(b))
    for cnt, other, frac, who in ((ca, cb, fa, "pattern"), (cb, ca, 1 - fa, "DUMMY")):
        for v, c in cnt.most_common():
            if other[v] == 0 and K * frac ** c < level:
                return f"value {v} seen {c}x only in {who}"
    return None

# ------------------------------------------------------------------ data
def load_ops(p):
    with open(p) as f:
        return [(int(r["start_ns"]), int(r["end_ns"]), r["pattern"], int(r.get("key") or -1))
                for r in csv.DictReader(f)]

def load_storage(p):
    with open(p) as f:
        rows = [(int(r["t_ns"]), r["dir"], int(r["bytes"]), int(r.get("bucket") or -1))
                for r in csv.DictReader(f)]
    rows.sort()
    return rows

def windows(ops, st):
    ts = [r[0] for r in st]
    out = []
    for s, e, pat, key in ops:
        ev = st[bisect.bisect_left(ts, s):bisect.bisect_right(ts, e)]
        bk = [x[3] for x in ev if x[3] >= 0]
        out.append({
            "pattern": pat, "key": key,
            "n_R": sum(1 for x in ev if x[1] == "R"), "n_W": sum(1 for x in ev if x[1] != "R"),
            "bytes_R": sum(x[2] for x in ev if x[1] == "R"), "bytes_W": sum(x[2] for x in ev if x[1] != "R"),
            "n_buckets": len(set(bk)), "max_bucket": max(bk) if bk else -1,
            "signature": "".join(f"{x[1]}{x[2]}." for x in ev), "buckets": frozenset(bk),
            "duration_ns": e - s})
    return out

def reaccess_overlaps(ws, rng, max_pairs=50000):
    """Overlap of a window on key k with the window of k's previous access,
    versus overlap with a random earlier window OF THE SAME PATTERN (so that
    patterns with different window sizes do not confound the baseline)."""
    last, same, rand_ = {}, defaultdict(list), defaultdict(list)
    seen = defaultdict(list)
    for i, w in enumerate(ws):
        p = w["pattern"]
        if w["key"] >= 0 and w["key"] in last:
            same[p].append(len(w["buckets"] & ws[last[w["key"]]]["buckets"]))
        if seen[p] and len(rand_[p]) < max_pairs:
            j = seen[p][rng.randrange(len(seen[p]))]
            if ws[j]["key"] != w["key"] or w["key"] < 0:
                rand_[p].append(len(w["buckets"] & ws[j]["buckets"]))
        seen[p].append(i)
        if w["key"] >= 0: last[w["key"]] = i
    return same, rand_

# ------------------------------------------------------------------ main
def main(argv):
    alpha, target = 0.001, 0.05
    args = list(argv[1:])
    no_timing = "--no-timing" in args
    if no_timing: args.remove("--no-timing")
    for flag in ("--alpha", "--target-effect"):
        if flag in args:
            k = args.index(flag); v = float(args[k + 1]); del args[k:k + 2]
            if flag == "--alpha": alpha = v
            else: target = v
    ws = windows(load_ops(args[0]), load_storage(args[1]))
    has_buckets = any(w["max_bucket"] >= 0 for w in ws)
    by = defaultdict(list)
    for w in ws: by[w["pattern"]].append(w)
    base = by.get("DUMMY")
    if not base: print("no DUMMY windows"); return 2
    others = [p for p in sorted(by) if p not in ("DUMMY", "FILL")]

    discrete = ["bytes_R", "bytes_W"]
    if has_buckets: discrete = ["n_R", "n_W"] + discrete + ["n_buckets", "signature"]
    rng = random.Random(7)
    same, rand_ = reaccess_overlaps(ws, rng) if has_buckets else ({}, {})
    reacc = [p for p in sorted(same) if p != "FILL" and len(same[p]) >= 20 and len(rand_.get(p, [])) >= 20]
    ntests = len(others) * (len(discrete) + (0 if no_timing else 1) + (1 if has_buckets else 0)) + len(reacc)
    level = alpha / max(ntests, 1)

    print("windows: " + ", ".join(f"{p}={len(v)}" for p, v in sorted(by.items())))
    print(f"mode: {'bucket-level (trace_log.h)' if has_buckets else 'TRANSPORT-LEVEL ONLY (no bucket ids; chunk counts ignored)'}")
    print(f"alpha={alpha}, {ntests} tests, per-test level {level:.2e} (Bonferroni); "
          f"target effect {target}; MDE at 80% power\n")
    print(f"{'pattern':<12}{'test':<16}{'n_pat':>7}{'n_ref':>7}{'stat':>11}{'p':>11}{'MDE':>8}  verdict")
    rejected = underpowered = False

    def row(pat, test, n1, n2, stat, p, mde, det=None):
        nonlocal rejected, underpowered
        if det: v = "FAIL (" + (det if len(det) <= 70 else det[:67] + "...") + ")"; rejected = True
        elif p < level: v = "REJECT"; rejected = True
        elif mde > target: v = "ok, underpowered"; underpowered = True
        else: v = "ok"
        print(f"{pat:<12}{test:<16}{n1:>7}{n2:>7}{stat:>11.4g}{p:>11.2e}{mde:>8.4f}  {v}")

    for p in others:
        cur = by[p]; n1, n2 = len(cur), len(base)
        for f in discrete:
            a = [w[f] for w in cur]; b = [w[f] for w in base]
            det = deterministic(a, b, level)
            pv, stat, _ = chi2_homog(a, b)
            row(p, f, n1, n2, stat, pv, mde_prop(n1, n2, level), det)
        if not no_timing:
            pv, d = ks([w["duration_ns"] for w in cur], [w["duration_ns"] for w in base])
            row(p, "duration(KS)", n1, n2, d, pv, mde_ks(n1, n2, level))
        if has_buckets:
            allmax = sorted(w["max_bucket"] for w in cur + base)
            edges = [allmax[int(len(allmax) * q / 20)] for q in range(1, 20)]
            binf = lambda x: bisect.bisect_right(edges, x)
            pv, stat, _ = chi2_homog([binf(w["max_bucket"]) for w in cur], [binf(w["max_bucket"]) for w in base])
            row(p, "max_bucket", n1, n2, stat, pv, mde_prop(n1, n2, level))
    for p in reacc:
        det = None
        base_r = rand_[p]
        if sum(same[p]) / len(same[p]) > 2 * max(1e-9, sum(base_r) / len(base_r)) + 1:
            det = "re-access overlap far above random"
        pv, stat, _ = chi2_homog(same[p], base_r)
        row(p, "reaccess_overlap", len(same[p]), len(base_r), stat, pv, mde_prop(len(same[p]), len(base_r), level), det)

    if rejected:
        print("\n(M5) REJECTED: some pattern is distinguishable"); return 1
    if not has_buckets:
        print("\n(M5) INCONCLUSIVE: no bucket ids - only byte totals and timing were tested "
              "(TCP chunks are not bucket I/O); instrument with trace_log.h"); return 2
    if underpowered:
        print(f"\n(M5) INCONCLUSIVE: nothing rejected, but some tests cannot detect an effect of {target} "
              f"at this sample size - collect more windows"); return 2
    print(f"\n(M5) NOT REJECTED at alpha={alpha}: no test separates any pattern from DUMMY, and every test "
          f"detects an effect >= {target} with 80% power" + (" [TIMING NOT TESTED: --no-timing]" if no_timing else ""))
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv))
