#!/usr/bin/env python3
"""How the eviction window W enters the DeFlex bounds (proof v8.8, Lemmas
queue / stash, Sec. 6), and the parameter class of a configuration with W.

  * Per-shard queue (Lemma queue): E[exp(theta (A_t - B_t(V)))] <= exp(-theta kappa)
    holds for ANY number n_{V,t} of slots scheduled in the window, because
    B_t(V) = ceil((1+eta) p_V n_{V,t}) + kappa grows with n_{V,t}.  So W does
    not change the per-window overflow probability.
  * delta_stash = K * T * exp(-theta x) / (1 - exp(-theta kappa)) with
    T = number of windows in the horizon = horizon_epochs / W:
    a LARGER W gives FEWER windows and a (slightly) SMALLER delta_stash.
  * What W does cost: the QP stash must hold every record extracted in the
    current window.  Lemma stash: global stash <= K x + max_t sum_V n_{V,t}
    except with prob. delta_stash, and sum_V n_{V,t} <= W * L_q (every
    scheduled slot of an epoch is in the Resolve list).  So the QP stash
    limit (memory, checkpoint size) grows linearly in W.
  * delta_cap, eq. (Lq), M7 are unchanged by W.

usage: param_check_w.py --W 10 --C 1154 --alpha 0.4 --eta 0.25 [--horizon-epochs 5e7]
       [--K 1024 --Vmax 256 --x 150 --kappa 1 --Lq 4000 --qmax-batch 2000 --b 60
        --max-sweeping 8 --Tadm 1e10 --eps-root 1 --record-bytes 64 --target 40]
       [--W-list 2,5,10,20]   (table over several W)
Exit code 0 = class (i), 1 = class (iii).
"""
import argparse, math, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sec6_check import log2_delta_stash, log2_delta_cap

def evaluate(p, W):
    r = math.exp(p.eps_root / 2)
    T = p.horizon_epochs / W
    ds, th = log2_delta_stash(r, int(p.Vmax), p.eta, int(p.kappa), p.x, p.K, T)
    dc = log2_delta_cap(r, int(p.C), p.alpha, p.K, p.Tadm)
    stash_records = p.K * p.x + W * p.Lq
    stash_mb = stash_records * (p.record_bytes + 16) / 1e6      # value + key/tag/leaf overhead
    need_lq = p.qmax_batch + p.b * p.max_sweeping
    ok = (ds <= -p.target and dc <= -p.target and p.Lq >= need_lq and p.kappa >= 1
          and p.Vmax * p.C < 2 ** 32 and r < 5)
    return dict(W=W, T=T, ds=ds, dc=dc, stash_records=stash_records, stash_mb=stash_mb, ok=ok, need_lq=need_lq, theta=th)

def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for k, v in [("--W", 5), ("--C", 65536), ("--alpha", 0.4), ("--eps-root", 1.0), ("--eta", 0.5), ("--kappa", 1),
                 ("--x", 150), ("--K", 1024), ("--horizon-epochs", 5e7), ("--Tadm", 1e10), ("--Vmax", 256),
                 ("--Lq", 4000), ("--qmax-batch", 2000), ("--b", 60), ("--max-sweeping", 8),
                 ("--record-bytes", 64), ("--target", 40)]:
        a.add_argument(k, type=float, default=v)
    a.add_argument("--W-list", default="")
    p = a.parse_args()
    Ws = [float(w) for w in p.W_list.split(",") if w] or [p.W]
    print(f"C={p.C:.0f} alpha={p.alpha} eta={p.eta} kappa={p.kappa:.0f} x={p.x:.0f} K={p.K:.0f} |V|max={p.Vmax:.0f} "
          f"horizon={p.horizon_epochs:.0e} epochs, L_q={p.Lq:.0f}")
    print(f"{'W':>4} {'windows T':>10} {'log2 d_stash':>13} {'log2 d_cap':>11} {'QP stash bound':>16} {'~memory':>9}  class")
    worst = 0
    for W in Ws:
        e = evaluate(p, W)
        dc = "vacuous" if e["dc"] >= 0 else f"{e['dc']:.1f}"
        print(f"{W:4.0f} {e['T']:10.1e} {e['ds']:13.1f} {dc:>11} {e['stash_records']:13.0f} rec {e['stash_mb']:7.1f}MB  "
              f"{'(i) count-level guaranteed' if e['ok'] else '(iii) functional test'}")
        worst = max(worst, 0 if e["ok"] else 1)
    if p.Lq < p.qmax_batch + p.b * p.max_sweeping:
        print(f"note: eq. (Lq) needs L_q >= {p.qmax_batch + p.b * p.max_sweeping:.0f}")
    print("W changes delta_stash only through the number of windows T (larger W -> fewer windows);\n"
          "its real cost is the QP stash bound K*x + W*L_q (memory, checkpoint size).")
    return worst

if __name__ == "__main__":
    sys.exit(main())
