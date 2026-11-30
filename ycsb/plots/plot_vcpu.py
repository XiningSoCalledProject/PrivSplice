"""vCPU scaling on one machine: DeFlex (QP-SP over TCP) vs OasisDB (tuned).
For each (system, theta, vCPUs) the configuration with the highest throughput.
  python3 plot_vcpu.py results_vcpu/all_summary.csv [out_prefix]"""
import csv, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

path = sys.argv[1] if len(sys.argv) > 1 else "vcpu.csv"
out = sys.argv[2] if len(sys.argv) > 2 else "ycsb_vcpu"
BLUE, ORANGE = "#2a78d6", "#eb6834"
INK, INK2, GRID, SURF = "#0b0b0b", "#52514e", "#e6e5e1", "#fcfcfb"
plt.rcParams.update({"font.size": 10, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
                     "figure.facecolor": SURF, "axes.facecolor": SURF, "font.family": "DejaVu Sans"})
f = lambda r, k: float(r[k]) if r.get(k) not in (None, "") else 0.0
rows = [r for r in csv.DictReader(open(path)) if r.get("vcpus")]
V = sorted({int(f(r, "vcpus")) for r in rows})
SYS = [("deflex", "DeFlex", BLUE), ("oasisdb", "OasisDB", ORANGE)]
TH = [(0.99, "zipf 0.99", "-", "o"), (0.0, "uniform", "--", "s")]

def best(sys_, t, v):
    c = [r for r in rows if r["system"] == sys_ and round(f(r, "theta"), 2) == t and int(f(r, "vcpus")) == v]
    return max(c, key=lambda r: f(r, "throughput_ops_s")) if c else None

B = {(s, t, v): best(s, t, v) for s, _, _ in SYS for t, *_ in TH for v in V}
fig, ax = plt.subplots(2, 2, figsize=(11.5, 8.4))
fig.suptitle("vCPU scaling on one c7i.16xlarge (N vCPUs = N/2 cores x 2 hyper-threads; every process of a system pinned to them)",
             color=INK, fontsize=11.2, x=0.01, ha="left")
handles = [Line2D([], [], color=c, lw=2, label=n) for _, n, c in SYS] + \
          [Line2D([], [], color=INK2, lw=2, ls=ls, marker=m, label=tn) for _, tn, ls, m in TH]
fig.legend(handles=handles, loc="upper left", ncol=4, frameon=False, bbox_to_anchor=(0.005, 0.965))

def panel(a, key, scale, ylabel, title, logy=False, label_last=True, fmt="{:.0f}"):
    labels = []
    for s, n, c in SYS:
        for t, tn, ls, m in TH:
            ys = [key(B[(s, t, v)]) * scale if B[(s, t, v)] else None for v in V]
            a.plot(V, ys, color=c, ls=ls, marker=m, ms=7, lw=2, mec=SURF, mew=1.2, zorder=3)
            if label_last and ys[-1] is not None:
                labels.append(ys[-1])
    a.set_xscale("log", base=2); a.set_xticks(V); a.set_xticklabels([str(v) for v in V]); a.set_xlim(V[0] * 0.85, V[-1] * 1.45)
    if logy: a.set_yscale("log")
    a.set_xlabel("vCPUs"); a.set_ylabel(ylabel); a.set_title(title, loc="left", color=INK)
    if labels:   # value labels at the right end, pushed apart so they never overlap
        fig.canvas.draw()
        tr = a.transData
        pts = sorted((tr.transform((V[-1], y))[1], y) for y in labels)
        placed = []
        for py, y in pts:
            py2 = max(py, placed[-1] + 11 * fig.dpi / 72) if placed else py
            placed.append(py2)
            a.annotate(fmt.format(y), (V[-1], y), xytext=(8, (py2 - py) * 72 / fig.dpi - 3), textcoords="offset points",
                       fontsize=8.5, color=INK)
    a.grid(color=GRID); a.set_axisbelow(True)

panel(ax[0][0], lambda r: f(r, "throughput_ops_s"), 1e-3, "throughput (K ops/s)", "(a) Best throughput at each vCPU count")
ax[0][0].set_ylim(0, 200)
panel(ax[0][1], lambda r: f(r, "throughput_ops_s") / f(r, "vcpus"), 1e-3, "throughput per vCPU (K ops/s per vCPU)",
      "(b) Efficiency: throughput per vCPU", fmt="{:.1f}")
panel(ax[1][0], lambda r: f(r, "cluster_cpu_ms_per_req"), 1e3, "CPU time per request (µs)",
      "(c) Overhead: CPU per request (configs of (a))")
panel(ax[1][1], lambda r: f(r, "lat_p99_ms"), 1, "p99 latency (ms, log)", "(d) p99 latency of the configs of (a)", logy=True)
fig.text(0.01, 0.006,
         "DeFlex: Q=4096, W=10, E in {16,64}, K in {8192,16384}, QP<->SP over TCP to 8 local SP servers (inside the vCPU set).\n"
         "OasisDB (PathORAM): E in {8,16}, R=512, batch timeout 50 ms, K in {8192,16384}, keys/RPC in {1,8}; Redis, Executors, Batcher and client inside the vCPU set.\n"
         "Not yet included: DeFlex SP -> remote untrusted storage, client -> QP over the network.", color=INK2, fontsize=8.3)
fig.tight_layout(rect=(0, 0.075, 1, 0.93))
fig.savefig(out + ".png", dpi=160); fig.savefig(out + ".pdf")
print(f"{'sys':8} {'theta':5} " + " ".join(f"{v:>26}" for v in V))
for s, *_ in SYS:
    for t, *_ in TH:
        cells = []
        for v in V:
            r = B[(s, t, v)]
            cfg = f"E{r['shards']}K{int(f(r,'inflight'))//1024}k" + (f"kpr{r['keys_per_rpc']}" if r.get('keys_per_rpc') else "")
            cells.append(f"{f(r,'throughput_ops_s')/1e3:6.1f}K p99{f(r,'lat_p99_ms'):5.0f} {cfg:>11}")
        print(f"{s:8} {t:5} " + " ".join(f"{c:>26}" for c in cells))
