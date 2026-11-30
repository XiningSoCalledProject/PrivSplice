#!/usr/bin/env python3
"""ε_Root sensitivity figure (2 x 4 panels), mean ± std over repetitions.
  plot_eps.py <all_summary.csv> <out dir>
Writes <out>/ycsb_eps.png / .pdf.  Series = (workload, E); closed-loop rows give
throughput / CPU / bytes / eviction internals, open-loop rows give latency at fixed load."""
import csv, sys, os, math, statistics as st
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

src, outd = sys.argv[1], sys.argv[2]
os.makedirs(outd, exist_ok=True)
rows = [r for r in csv.DictReader(open(src)) if r.get("eps_root", "") != ""]
if not rows: sys.exit("no rows with eps_root")

def fl(x):
    try: return float(x)
    except (TypeError, ValueError): return None

SURF, INK, INK2, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
PAL = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#6250d6"]   # fixed categorical order
MARK = ["o", "s", "^", "D", "v", "P"]
plt.rcParams.update({"font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.titlesize": 10, "axes.titleweight": "bold"})

series = sorted({(fl(r["theta"]), int(r["shards"])) for r in rows})
style = {s: (PAL[i % len(PAL)], MARK[i % len(MARK)], "-" if s[0] == 0 else "--") for i, s in enumerate(series)}
def label(s): return f"{'uniform' if s[0] == 0 else f'zipf {s[0]:g}'}, E={s[1]}"

def agg(mode, metric, rate=None):
    g = defaultdict(list)
    for r in rows:
        if r["mode"] != mode: continue
        if rate is not None and fl(r["rate"]) != rate: continue
        v = fl(r.get(metric))
        if v is None: continue
        g[(fl(r["theta"]), int(r["shards"]), fl(r["eps_root"]))].append(v)
    return {k: (st.mean(v), st.stdev(v) if len(v) > 1 else 0.0) for k, v in g.items()}

eps_all = sorted({fl(r["eps_root"]) for r in rows})
def estar(e):
    r = math.exp(e / 2); return math.log(r * r * (r * r + 2 * r - 1) / (r + 1))

def cpu_metric():
    return "cluster_cpu_ms_per_req" if any(fl(r.get("cluster_cpu_ms_per_req")) for r in rows) else "qp_cpu_ms_per_req"
rates = sorted({fl(r["rate"]) for r in rows if r["mode"] == "open"})
open_rate = rates[0] if rates else None

panels = [
    ("closed", "throughput_ops_s", 1e-3, "Max throughput (K ops/s)", "(a) Throughput, closed loop", None),
    ("open", "lat_p99_ms", 1, "p99 latency (ms)",
     f"(b) p99 latency @ {open_rate/1000:g}K req/s" if open_rate else "(b) p99 latency (open loop)", open_rate),
    ("closed", cpu_metric(), 1, "CPU ms / request", "(c) CPU per request", None),
    ("closed", "oram_bytes_per_req", 1e-3, "ORAM KB / request", "(d) Storage bytes per request", None),
    ("closed", "evict_writes_dummy_per_req", 1, "dummy eviction writes / req", "(e) Dummy eviction writes", None),
    ("closed", "evict_time_frac", 100, "% of epoch time", "(f) Eviction share of epoch time", None),
    ("closed", "stay_frac_measured", 1, "P(record stays on its shard)", "(g) Remap stay probability", None),
    ("closed", "qp_stash_mean", 1e-3, "QP stash (K records, mean)", "(h) QP stash size", None),
]
fig, axs = plt.subplots(2, 4, figsize=(15, 6.6), facecolor=SURF)
for ax, (mode, m, scale, ylab, title, rate) in zip(axs.flat, panels):
    ax.set_facecolor(SURF)
    d = agg(mode, m, rate)
    for s in series:
        pts = sorted((e, d[(s[0], s[1], e)]) for e in eps_all if (s[0], s[1], e) in d)
        if not pts: continue
        c, mk, ls = style[s]
        xs = [p[0] for p in pts]; ys = [p[1][0] * scale for p in pts]; es = [p[1][1] * scale for p in pts]
        ax.errorbar(xs, ys, yerr=es, color=c, marker=mk, ls=ls, lw=2, ms=6, mec=SURF, mew=1.2,
                    capsize=3, elinewidth=1, zorder=3, label=label(s))
        if m == "stay_frac_measured":      # theory r/(r+|V|-1) as a thin line
            th = agg(mode, "stay_prob_theory")
            tp = sorted((e, th[(s[0], s[1], e)][0]) for e in eps_all if (s[0], s[1], e) in th)
            ax.plot([p[0] for p in tp], [p[1] for p in tp], color=c, lw=0.8, ls=":", zorder=2)
    ax.set_title(title, loc="left", color=INK)
    ax.set_ylabel(ylab)
    ax.set_xticks(eps_all)
    ax.set_xticklabels([f"{e:g}\n({estar(e):.2f})" for e in eps_all], fontsize=8)
    ax.grid(axis="y", color=GRID, lw=0.8); ax.set_axisbelow(True)
    for sp in ("top", "right"): ax.spines[sp].set_visible(False)
    lo, hi = ax.get_ylim(); ax.set_ylim(0 if lo >= 0 else lo, hi * 1.08)
for ax in axs[1]: ax.set_xlabel("ε_Root   (ε* in parentheses)")
axs[1][2].text(0.02, 0.97, "markers: measured\ndotted: r/(r+|V|−1)", transform=axs[1][2].transAxes,
               va="top", fontsize=8, color=INK2)
h, l = axs[0][0].get_legend_handles_labels()
fig.legend(h, l, loc="upper center", ncol=len(series), frameon=False, fontsize=9, bbox_to_anchor=(0.5, 1.0))
fig.tight_layout(rect=(0, 0, 1, 0.95))
for ext in ("png", "pdf"):
    fig.savefig(f"{outd}/ycsb_eps.{ext}", dpi=200, facecolor=SURF)
print(f"wrote {outd}/ycsb_eps.png/.pdf")
