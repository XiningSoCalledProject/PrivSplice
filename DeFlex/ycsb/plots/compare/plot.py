import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from load import all9, all2

C = {"DeFlex": "#2a78d6", "OasisDB": "#eb6834", "Snoopy": "#1baf7a", "DP-ORAM": "#eda100"}   # validated categorical slots 1-4
M = {"DeFlex": "o", "OasisDB": "s", "Snoopy": "^", "DP-ORAM": "D"}
SYS = ["DeFlex", "OasisDB", "Snoopy", "DP-ORAM"]
INK, INK2, GRID = "#1f1f1e", "#5f5e5a", "#e4e3df"
plt.rcParams.update({
    "font.size": 8, "axes.labelsize": 8, "axes.titlesize": 8.5, "legend.fontsize": 7.5,
    "xtick.labelsize": 7.5, "ytick.labelsize": 7.5, "axes.edgecolor": INK2, "axes.labelcolor": INK,
    "xtick.color": INK2, "ytick.color": INK2, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.right": False, "lines.linewidth": 2,
    "pdf.fonttype": 42, "ps.fonttype": 42, "savefig.bbox": "tight", "savefig.pad_inches": 0.02,
})
a9, a2 = all9(), all2()
SYS = [s for s in SYS if (a9.sys == s).any()]   # DP-ORAM appears once its results exist


def save(fig, name):
    fig.savefig(f"out/{name}.pdf"); fig.savefig(f"out/{name}.png", dpi=220); plt.close(fig)


def pareto(d):
    """Configs not dominated in (higher throughput, lower p99)."""
    d = d.sort_values("throughput_ops_s", ascending=False)
    keep, best = [], np.inf
    for _, r in d.iterrows():
        if r.lat_p99_ms < best:
            keep.append(r); best = r.lat_p99_ms
    return pd.DataFrame(keep).sort_values("throughput_ops_s")


# Fig 1: throughput vs p99 latency (every config faded, Pareto frontier solid)
fig, axs = plt.subplots(1, 2, figsize=(7.0, 2.5), sharey=True)
for ax, th, ttl in zip(axs, [0, 0.99], ["Uniform (θ = 0)", "Zipfian (θ = 0.99)"]):
    t = a9[a9.theta == th]
    for s in SYS:
        d = t[t.sys == s]
        if d.empty: continue
        ax.scatter(d.throughput_ops_s / 1e3, d.lat_p99_ms, s=14, marker=M[s], color=C[s], alpha=0.25, lw=0)
        p = pareto(d)
        ax.plot(p.throughput_ops_s / 1e3, p.lat_p99_ms, color=C[s], marker=M[s], ms=4.5,
                mec="white", mew=0.8, label=s)
    ax.axhline(100, color=INK2, lw=0.8, ls=(0, (3, 3)))
    ax.text(2, 100 * 0.82, "p99 = 100 ms", color=INK2, fontsize=7, va="top")
    ax.set_yscale("log"); ax.set_xlim(0, 205); ax.set_title(ttl, loc="left", color=INK)
    ax.set_xlabel("Throughput (k ops/s)")
axs[0].set_ylabel("p99 latency (ms, log)")
axs[0].legend(loc="upper left", frameon=False)
save(fig, "fig1_throughput_latency")

# Fig 2: best throughput vs skew
fig, ax = plt.subplots(figsize=(3.4, 2.3))
ths = [0, 0.8, 0.9, 0.99]
for s in SYS:
    best = a9[a9.sys == s].groupby("theta").throughput_ops_s.max().reindex(ths) / 1e3
    ok = best.notna().values; xs = np.arange(len(ths))
    ax.plot(xs[ok], best.values[ok], color=C[s], marker=M[s], ms=5, mec="white", mew=0.8, label=s)
    last = best.values[ok][-1]
    ax.annotate(f"{last:.0f}k", (3, last), xytext=(5, 0), textcoords="offset points", va="center",
                fontsize=7, color=INK)
ax.set_xticks(range(len(ths)), ["0", "0.8", "0.9", "0.99"]); ax.set_xlim(-0.25, 3.6); ax.set_ylim(0, 215)
ax.set_xlabel("Zipfian skew θ"); ax.set_ylabel("Peak throughput (k ops/s)")
ax.legend(loc="lower left", frameon=False, ncol=3, bbox_to_anchor=(0, 1.0), borderaxespad=0.2)
save(fig, "fig2_peak_vs_skew")

# Fig 3: per-request cost at each system's peak-throughput config, theta = 0.99 (separate panels, no dual axis)
t = a9[a9.theta == 0.99]
pk = t.loc[t.groupby("sys").throughput_ops_s.idxmax()].set_index("sys").reindex(SYS)
metrics = [("server_cpu_ms_per_req", 1000, "Server CPU (µs / req)"),
           ("cluster_cpu_ms_per_req", 1000, "Cluster CPU (µs / req)"),
           ("cluster_nic_bytes_per_req", 1 / 1024, "Network (KB / req)")]
fig, axs = plt.subplots(1, 3, figsize=(7.0, 2.1))
x = np.arange(len(SYS))
for ax, (col, k, lab) in zip(axs, metrics):
    v = pk[col].values * k
    ax.bar(x, v, width=0.6, color=[C[s] for s in SYS], edgecolor="white", linewidth=2)
    for xi, vi in zip(x, v):
        ax.text(xi, vi, f"{vi:.0f}" if vi >= 10 else f"{vi:.2f}", ha="center", va="bottom", fontsize=7, color=INK)
    ax.set_xticks(x, SYS); ax.set_title(lab, loc="left", color=INK); ax.grid(axis="x", visible=False)
    ax.set_ylim(0, v.max() * 1.18)
save(fig, "fig3_cost_per_request")

# Fig 4: scale-out, 2 machines -> 9 machines (peak throughput)
fig, axs = plt.subplots(1, 2, figsize=(7.0, 2.2), sharey=True)
for ax, th, ttl in zip(axs, [0, 0.99], ["Uniform (θ = 0)", "Zipfian (θ = 0.99)"]):
    w = 0.36
    for i, s in enumerate(SYS):
        v2 = a2[(a2.sys == s) & (a2.theta == th)].throughput_ops_s.max() / 1e3
        if not np.isfinite(v2): v2 = 0
        v9 = a9[(a9.sys == s) & (a9.theta == th)].throughput_ops_s.max() / 1e3
        ax.bar(i - w / 2, v2, w, color=C[s], alpha=0.45, edgecolor="white", linewidth=2)
        ax.bar(i + w / 2, v9, w, color=C[s], edgecolor="white", linewidth=2)
        ax.text(i - w / 2, v2, f"{v2:.0f}", ha="center", va="bottom", fontsize=6.5, color=INK)
        ax.text(i + w / 2, v9, f"{v9:.0f}", ha="center", va="bottom", fontsize=6.5, color=INK)
    ax.set_xticks(range(len(SYS)), SYS); ax.grid(axis="x", visible=False); ax.set_title(ttl, loc="left", color=INK)
axs[0].set_ylabel("Peak throughput (k ops/s)"); axs[0].set_ylim(0, 225)
from matplotlib.patches import Patch
fig.legend(handles=[Patch(color=INK2, alpha=0.45, label="2 machines (1 server node)"),
                    Patch(color=INK2, label="9 machines (8 server nodes)")], loc="lower center",
           bbox_to_anchor=(0.5, 1.0), ncol=2, frameon=False)
save(fig, "fig4_scale_out")

# Fig 5: partition count (DeFlex shards E / OasisDB partitions / Snoopy subORAMs), theta = 0.99
fig, ax = plt.subplots(figsize=(3.4, 2.3))
Es = [8, 16, 32, 64]
for s in SYS:
    best = a9[(a9.sys == s) & (a9.theta == 0.99)].groupby("shards").throughput_ops_s.max().reindex(Es) / 1e3
    ax.plot(Es, best, color=C[s], marker=M[s], ms=5, mec="white", mew=0.8, label=s)
ax.set_xscale("log", base=2); ax.set_xticks(Es, [str(e) for e in Es]); ax.set_ylim(0, 215)
ax.set_xlabel("Shards / partitions / subORAMs"); ax.set_ylabel("Peak throughput (k ops/s)")
ax.legend(loc="lower left", frameon=False, ncol=3, bbox_to_anchor=(0, 1.0), borderaxespad=0.2)
save(fig, "fig5_partitions")

# tables
cols = ["sys", "cfg", "theta", "shards", "inflight", "throughput_ops_s", "lat_p50_ms", "lat_p99_ms",
        "server_cpu_ms_per_req", "cluster_cpu_ms_per_req", "cluster_nic_bytes_per_req", "max_util"]
peak = a9.loc[a9.groupby(["theta", "sys"]).throughput_ops_s.idxmax(), cols]
peak.to_csv("out/peak_per_system_9node.csv", index=False)
a9[cols + ["lbs"]].to_csv("out/all_runs_9node.csv", index=False)
print(peak.to_string(index=False))
