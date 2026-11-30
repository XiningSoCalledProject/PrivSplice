"""DeFlex vs OasisDB on one machine, compared at latency SLOs.
DeFlex: QP<->SP over TCP (8 local SP servers) = the fair configuration;
in-process runs only appear (hollow) in panel (d).
  python3 plot_slo.py deflex_all_summary.csv oasis_all_summary.csv [out_prefix]"""
import csv, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

dpath = sys.argv[1] if len(sys.argv) > 1 else "deflex.csv"
opath = sys.argv[2] if len(sys.argv) > 2 else "oasis.csv"
out = sys.argv[3] if len(sys.argv) > 3 else "ycsb_slo"
BLUE, ORANGE = "#2a78d6", "#eb6834"
INK, INK2, GRID, SURF = "#0b0b0b", "#52514e", "#e6e5e1", "#fcfcfb"
plt.rcParams.update({"font.size": 10, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
                     "figure.facecolor": SURF, "axes.facecolor": SURF, "font.family": "DejaVu Sans"})
f = lambda r, k: float(r[k]) if r.get(k) not in (None, "") else 0.0
th = lambda r: round(f(r, "theta"), 2)
D_all = [r for r in csv.DictReader(open(dpath)) if r["dedup"] == "1"]
D = [r for r in D_all if int(f(r, "sp_nodes")) > 0]          # over TCP
D_inp = [r for r in D_all if int(f(r, "sp_nodes")) == 0]      # in-process (reference only)
O = list(csv.DictReader(open(opath)))

def best_under(rs, t, slo):
    c = [r for r in rs if th(r) == t and f(r, "lat_p99_ms") <= slo]
    return max(c, key=lambda r: f(r, "throughput_ops_s")) if c else None

SLOS = (150, 250)
fig, ax = plt.subplots(2, 2, figsize=(11.5, 8.4))
fig.suptitle("YCSB-A, one c7i.16xlarge: DeFlex (QP-SP over TCP) vs OasisDB (PathORAM, tuned) - same official-YCSB traces",
             color=INK, fontsize=11.5, x=0.01, ha="left")
fig.legend(handles=[Patch(color=BLUE, label="DeFlex"), Patch(color=ORANGE, label="OasisDB")],
           loc="upper left", ncol=2, frameon=False, bbox_to_anchor=(0.005, 0.965))

# (a) max throughput under p99 SLO
a = ax[0][0]; w = 0.36; xt, xl = [], []
groups = [(t, s) for t in (0, 0.99) for s in SLOS]
for i, (t, s) in enumerate(groups):
    bd, bo = best_under(D, t, s), best_under(O, t, s)
    vd = f(bd, "throughput_ops_s") / 1e3 if bd else 0; vo = f(bo, "throughput_ops_s") / 1e3 if bo else 0
    a.bar(i - w / 2 - 0.01, vd, w, color=BLUE); a.bar(i + w / 2 + 0.01, vo, w, color=ORANGE)
    a.text(i - w / 2 - 0.01, vd + 3, f"{vd:.0f}K", ha="center", fontsize=8.5, color=INK)
    a.text(i + w / 2 + 0.01, vo + 3, f"{vo:.0f}K", ha="center", fontsize=8.5, color=INK)
    if vo: a.text(i, max(vd, vo) + 17, f"{vd / vo:.1f}×", ha="center", fontsize=10, weight="bold", color=INK)
    xt.append(i); xl.append(("uniform" if t == 0 else "zipf 0.99") + f"\np99 ≤ {s} ms")
a.set_xticks(xt); a.set_xticklabels(xl, fontsize=9); a.set_ylim(0, 215)
a.set_ylabel("max throughput meeting the SLO (K ops/s)")
a.set_title("(a) Max throughput under a p99-latency SLO", loc="left", color=INK)
a.grid(axis="y", color=GRID); a.set_axisbelow(True)

# (b) skew sensitivity, identical configs
b = ax[0][1]
def ratio(rs, keyf, k):
    v = {th(r): f(r, "throughput_ops_s") for r in rs if keyf(r) == k}
    return 100 * v[0.99] / v[0] if 0 in v and 0.99 in v else None
dk = lambda r: (r["shards"], r["inflight"])
ok = lambda r: (r["shards"], r["R"], r["timeout_ms"], r["inflight"], r.get("keys_per_rpc") or "1", r["tree_levels"])
items = [("DeFlex\nE64\nK8k", BLUE, ratio(D, dk, ("64", "8192"))),
         ("DeFlex\nE16\nK8k", BLUE, ratio(D, dk, ("16", "8192"))),
         ("OasisDB\nE16 R512\n50ms K16k\nkpr 8", ORANGE, ratio(O, ok, ("16", "512", "50", "16384", "8", "15"))),
         ("OasisDB\nE16 R512\n50ms K8k", ORANGE, ratio(O, ok, ("16", "512", "50", "8192", "1", "15"))),
         ("OasisDB\nE16 R256\n25ms K8k", ORANGE, ratio(O, ok, ("16", "256", "25", "8192", "1", "15"))),
         ("OasisDB\nE8 R512\n50ms K8k", ORANGE, ratio(O, ok, ("8", "512", "50", "8192", "1", "16")))]
items = [it for it in items if it[2] is not None]
for i, (n, c, v) in enumerate(items):
    b.bar(i, v, 0.62, color=c); b.text(i, v + 3, f"{v:.0f}%", ha="center", fontsize=9, color=INK)
b.axhline(100, color=INK2, lw=1, ls="--")
b.set_xticks(range(len(items))); b.set_xticklabels([it[0] for it in items], fontsize=8)
b.set_ylim(0, 160); b.set_ylabel("throughput at θ=0.99 / at θ=0 (%)")
b.set_title("(b) Skew sensitivity (same configuration)", loc="left", color=INK)
b.grid(axis="y", color=GRID); b.set_axisbelow(True)

# (c) CPU per request at the configs of (a), p99 <= 150 ms
c = ax[1][0]; xt, xl = [], []
for i, t in enumerate((0, 0.99)):
    bd, bo = best_under(D, t, 150), best_under(O, t, 150)
    vd, vo = f(bd, "cluster_cpu_ms_per_req") * 1000, f(bo, "cluster_cpu_ms_per_req") * 1000
    c.bar(i - w / 2 - 0.01, vd, w, color=BLUE); c.bar(i + w / 2 + 0.01, vo, w, color=ORANGE)
    c.text(i - w / 2 - 0.01, vd + 10, f"{vd:.0f}", ha="center", fontsize=9, color=INK)
    c.text(i + w / 2 + 0.01, vo + 10, f"{vo:.0f}", ha="center", fontsize=9, color=INK)
    c.text(i, max(vd, vo) + 55, f"{vo / vd:.1f}× less", ha="center", fontsize=10, weight="bold", color=INK)
    xt.append(i); xl.append("uniform" if t == 0 else "zipf 0.99")
c.set_xticks(xt); c.set_xticklabels(xl); c.set_ylim(0, 700)
c.set_ylabel("CPU time per request (µs, whole machine)")
c.set_title("(c) Overhead: CPU per request (configs of (a), p99 ≤ 150 ms)", loc="left", color=INK)
c.grid(axis="y", color=GRID); c.set_axisbelow(True)

# (d) throughput vs p99, theta = 0.99
d = ax[1][1]
for rs, col, mk, face in ((O, ORANGE, "s", ORANGE), (D_inp, BLUE, "o", "none"), (D, BLUE, "o", BLUE)):
    pts = [(f(r, "throughput_ops_s") / 1e3, f(r, "lat_p99_ms")) for r in rs if th(r) == 0.99]
    d.scatter([p[0] for p in pts], [p[1] for p in pts], s=48, marker=mk, facecolors=face, edgecolors=col,
              linewidths=1.6, zorder=3)
for s in SLOS:
    d.axhline(s, color=INK2, lw=0.8, ls=":"); d.text(2, s * 1.06, f"p99 = {s} ms", fontsize=8, color=INK2)
d.set_yscale("log"); d.set_xlim(0, 220)
d.set_xlabel("throughput (K ops/s)"); d.set_ylabel("p99 latency (ms, log)")
d.set_title("(d) All runs at θ=0.99 (lower right is better)", loc="left", color=INK)
d.grid(color=GRID); d.set_axisbelow(True)
d.legend(handles=[Line2D([], [], ls="", marker="o", color=BLUE, label="DeFlex (QP-SP over TCP)"),
                  Line2D([], [], ls="", marker="o", mfc="none", mec=BLUE, mew=1.6, label="DeFlex (in-process, reference)"),
                  Line2D([], [], ls="", marker="s", color=ORANGE, label="OasisDB")], frameon=False, loc="upper right", fontsize=8.5)

fig.text(0.01, 0.006,
         "DeFlex: epoch Q=4096, W=10, E in {16,64}, K in {4096..16384}; QP<->SP over TCP to 8 local SP servers.\n"
         "OasisDB (PathORAM): best of E in {8..64}, R in {64..1024}, batch timeout in {10..100} ms, K in {4096..16384}, "
         "keys/RPC in {1,8,32}, tree height L, L-1.\n"
         "Not yet included: DeFlex SP -> remote untrusted storage, client -> QP over the network (both would lower DeFlex).",
         color=INK2, fontsize=8.3)
fig.tight_layout(rect=(0, 0.075, 1, 0.93))
fig.savefig(out + ".png", dpi=160); fig.savefig(out + ".pdf")
for t in (0, 0.99):
    for s in SLOS:
        bd, bo = best_under(D, t, s), best_under(O, t, s)
        print(t, s, "D", bd["shards"], bd["inflight"], f(bd, "throughput_ops_s"), f(bd, "lat_p99_ms"), "| O",
              bo["shards"], bo["R"], bo["timeout_ms"], bo["inflight"], bo.get("keys_per_rpc"), f(bo, "throughput_ops_s"), f(bo, "lat_p99_ms"))
print([(it[0].replace("\n", " "), round(it[2])) for it in items])
