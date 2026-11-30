#!/usr/bin/env python3
"""Classify a DeFlex parameter set (proof v8.8, Def. 6.14) as
  (i)   COUNT-LEVEL GUARANTEED configuration  - delta_F computable, unconditional
  (ii)  FULL-TRACE CONDITIONAL configuration  - (i) + M5 measured + M6 enabled;
        the full-trace bound is conditional on nu_M5 and tau (no rigorous bounds)
  (iii) FUNCTIONAL-TEST configuration         - no (eps, delta) claim at all

usage: param_check.py --C 65536 --alpha 0.4 --eps-root 1 --eta 0.5 --kappa 1 \
        --x 150 --K 1024 --T 1e7 --Tadm 1e10 --Vmax 256 --Lq 4000 --qmax-batch 2000 \
        --b 60 --max-sweeping 8 [--target 40] [--pace-us 4000] [--m5-measured] [--bulk-bootstrap]

Counting conventions (proof Sec. 6): K = shards ever activated in the horizon,
T = eviction windows, T_adm = scheduled slots (accesses + sweep items).
L_q condition (proof eq. (Lq)): L_q >= max_t (Q_t + sum over ALL VROs sweeping at t
of min(b, remaining)); checked here with the sufficient form max Q_t + b * max S_t.
Exit code 0 = class (i) or (ii), 1 = class (iii).
"""
import argparse, math, sys
sys.path.insert(0, __import__("os").path.dirname(__file__))
from sec6_check import log2_delta_stash, log2_delta_cap

def min_C(r, alpha, K, Tadm, target):
    lo, hi = 2, 1 << 30
    if log2_delta_cap(r, hi, alpha, K, Tadm) > -target: return None
    while lo < hi:
        m = (lo + hi) // 2
        if log2_delta_cap(r, m, alpha, K, Tadm) <= -target: hi = m
        else: lo = m + 1
    return lo

def main():
    a = argparse.ArgumentParser()
    for k, v in [("--C", 65536), ("--alpha", 0.4), ("--eps-root", 1.0), ("--eta", 0.5), ("--kappa", 1),
                 ("--x", 150), ("--K", 1024), ("--T", 1e7), ("--Tadm", 1e10), ("--Vmax", 256),
                 ("--Lq", 4000), ("--qmax-batch", 2000), ("--b", 60), ("--max-sweeping", 8),
                 ("--target", 40), ("--pace-us", 0)]:
        a.add_argument(k, type=float, default=v)
    a.add_argument("--m5-measured", action="store_true")
    a.add_argument("--bulk-bootstrap", action="store_true")
    p = a.parse_args()
    r = math.exp(p.eps_root / 2)
    if r >= 5: print("A6 violated: r >= 5"); return 1
    if p.kappa < 1:
        print("kappa >= 1 is required by VRO-local eviction and the stash bound; kappa = %g is not covered" % p.kappa)
        print("=> (iii) FUNCTIONAL-TEST configuration: no (eps, delta) claim")
        return 1
    ds, _ = log2_delta_stash(r, int(p.Vmax), p.eta, int(p.kappa), p.x, p.K, p.T)
    dc = log2_delta_cap(r, int(p.C), p.alpha, p.K, p.Tadm)
    ok = True
    def line(name, good, detail, counts=True):
        nonlocal ok
        if counts: ok &= good
        print(f"  [{'ok ' if good else 'NO '}] {name:38s} {detail}")
    print("count-level conditions (i):")
    line("delta_stash <= 2^-target", ds <= -p.target, f"log2 delta_stash = {ds:.1f}")
    line("delta_cap   <= 2^-target", dc <= -p.target,
         "log2 delta_cap = " + ("vacuous (>= 0)" if dc >= 0 else f"{dc:.1f}"))
    mc = min_C(r, p.alpha, p.K, p.Tadm, p.target)
    print(f"        (minimum C for delta_cap <= 2^-{p.target:.0f} at alpha={p.alpha}: {mc if mc else 'none (alpha too high)'})")
    need = p.qmax_batch + p.b * p.max_sweeping
    line("L_q >= max Q_t + b * max S_t (eq. Lq)", p.Lq >= need, f"L_q = {p.Lq:.0f}, needed {need:.0f}")
    line("|V| C < 2^32 (handle counters)", p.Vmax * p.C < 2**32, f"|V|max*C = {p.Vmax*p.C:.0f}")
    line("(M7) bulk bootstrap", p.bulk_bootstrap, "deflexBulkBootstrap + padded TAG_ASSIGN")
    full = p.pace_us > 0 and p.m5_measured
    print("full-trace conditions (ii), on top of (i):")
    line("(M5) measured on the deployment ORAM", p.m5_measured, "nu_M5 = sum_j nu_j has NO rigorous bound", counts=False)
    line("(M6) QP pacing enabled", p.pace_us > 0, f"pace_round_us = {p.pace_us:.0f}; tau only measured", counts=False)
    if not ok:
        print("=> (iii) FUNCTIONAL-TEST configuration: no (eps, delta) claim")
    elif full:
        print("=> (ii) FULL-TRACE CONDITIONAL configuration: count-level bound is unconditional;"
              " full-trace bound holds only conditionally on nu_M5 and tau")
    else:
        print("=> (i) COUNT-LEVEL GUARANTEED configuration (no claim about physical traces / timing)")
    return 0 if ok else 1

if __name__ == "__main__":
    sys.exit(main())
