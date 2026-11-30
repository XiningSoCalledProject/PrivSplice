#!/usr/bin/env python3
"""Ring vs. batched Path ORAM sweep for DeFlex (uses build-path/deflex_bench_oram).

Every configuration is run with both backends on the same workload; the DeFlex
level (SP ops) is identical, only the physical cost differs.  Writes

    <out>/results_oram.csv     one row per (configuration, backend)
    <out>/results_oram.md      one comparison table per group
    <out>/fig_oram_<group>.png slot writes per useful op, Ring vs Path
    <out>/fig_oram_growth.png  slot writes per useful op over time
    <out>/runs/                raw CSV / logs

usage (from the DeFlex root):
    python3 pathoram/scripts/oram_sweep.py -j 6
    python3 pathoram/scripts/oram_sweep.py --quick -j 6
    python3 pathoram/scripts/oram_sweep.py --groups capacity,window --backends path

Groups
    capacity : (alpha, minimum C for delta_cap <= 2^-40)   bigger shards -> bigger batches
    window   : eviction window W                            bigger eviction batches
    eta      : eviction slack eta
    growth   : one long run, cost over time as shards are added
"""
import argparse, csv, json, os, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor, as_completed

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))

BASE = dict(C=364, alpha=0.3, b=60, W=5, eta=0.5, kappa=1, q=200, insert=0.1, write=0.3)

GROUPS = {
    "capacity": [dict(alpha=a, C=c) for a, c in ((0.2, 150), (0.25, 230), (0.3, 364), (0.35, 614), (0.4, 1154))],
    "window":   [dict(W=w) for w in (2, 5, 10, 20)],
    "eta":      [dict(eta=e) for e in (0.25, 0.5, 1.0)],
    "growth":   [dict(growth=True)],
}

def label(group, c):
    return {"capacity": f"α={c['alpha']:g}\nC={c['C']}", "window": f"W={c['W']}",
            "eta": f"η={c['eta']:g}", "growth": "growth"}[group]

def run(bench, cfg, backend, epochs, interval, seed, rundir):
    name = f"{backend}_C{cfg['C']}_a{cfg['alpha']}_W{cfg['W']}_eta{cfg['eta']}_b{cfg['b']}_q{cfg['q']}_e{epochs}_s{seed}"
    csvp, jsp, logp = (os.path.join(rundir, name + ext) for ext in (".csv", ".jsonl", ".log"))
    if os.path.exists(jsp): os.remove(jsp)
    cmd = [bench, "--oram", backend, "--C", str(cfg["C"]), "--alpha", str(cfg["alpha"]), "--b", str(cfg["b"]),
           "--W", str(cfg["W"]), "--eta", str(cfg["eta"]), "--kappa", str(cfg["kappa"]), "--q", str(cfg["q"]),
           "--insert", str(cfg["insert"]), "--write", str(cfg["write"]), "--epochs", str(epochs),
           "--interval", str(interval), "--seed", str(seed), "--csv", csvp, "--summary", jsp]
    t0 = time.time()
    with open(logp, "w") as lf:
        rc = subprocess.run(cmd, stdout=lf, stderr=subprocess.STDOUT).returncode
    res = json.loads(open(jsp).readline()) if os.path.exists(jsp) else None
    return dict(rc=rc, res=res, csv=csvp, log=logp, secs=time.time() - t0, name=name)

RING, PATH = "#2a78d6", "#eb6834"          # categorical slots 1, 2
INK, INK2, GRID = "#1f1f1e", "#5f5e58", "#e4e3dd"

def style(ax):
    ax.yaxis.grid(True, color=GRID, linewidth=0.8); ax.set_axisbelow(True)
    for s in ("top", "right"): ax.spines[s].set_visible(False)
    for s in ("left", "bottom"): ax.spines[s].set_color(GRID)
    ax.tick_params(colors=INK2, labelsize=8)

def plot_group(plt, group, rows, out):
    xs = list(range(len(rows)))
    fig, ax = plt.subplots(figsize=(max(5.5, 1.3 * len(rows) + 2.5), 3.8), dpi=160)
    w = 0.36
    for off, be, col in ((-w / 2, "ring", RING), (w / 2, "path", PATH)):
        vals = [r.get(f"{be}_slot_writes_per_useful", float("nan")) for r in rows]
        ax.bar([x + off for x in xs], vals, width=w - 0.03, color=col, label=f"{'RingORAM' if be == 'ring' else 'batched Path ORAM'}",
               edgecolor="white", linewidth=1.0)
    for x, r in zip(xs, rows):
        if r.get("ratio"):
            top = max(r.get("ring_slot_writes_per_useful", 0), r.get("path_slot_writes_per_useful", 0))
            ax.text(x, top * 1.02, f"{r['ratio']:.1f}× fewer", ha="center", va="bottom", fontsize=8, color=INK)
    tops = [max(r.get("ring_slot_writes_per_useful", 0), r.get("path_slot_writes_per_useful", 0)) for r in rows]
    if tops and max(tops) > 0: ax.set_ylim(0, max(tops) * 1.14)
    ax.set_xticks(xs); ax.set_xticklabels([r["xlabel"] for r in rows], fontsize=8, color=INK2)
    ax.set_ylabel("physical slot writes per useful op", fontsize=9, color=INK2)
    ax.set_title(f"Ring vs. batched Path ORAM — {group}", fontsize=10, color=INK, loc="left")
    style(ax)
    ax.legend(fontsize=8, frameon=False, loc="upper left", bbox_to_anchor=(1.0, 1.0))
    fig.tight_layout(); fig.savefig(os.path.join(out, f"fig_oram_{group}.png")); plt.close(fig)

def plot_growth(plt, csvs, out):
    fig, ax = plt.subplots(figsize=(6.2, 3.3), dpi=160)
    for be, col in (("ring", RING), ("path", PATH)):
        if be not in csvs or not os.path.exists(csvs[be]): continue
        rd = list(csv.DictReader(open(csvs[be])))
        ep = [int(r["epoch"]) for r in rd]; v = [float(r["slot_writes_per_useful"]) for r in rd]
        ax.plot(ep, v, color=col, linewidth=2, label="RingORAM" if be == "ring" else "batched Path ORAM")
        ax.text(ep[-1], v[-1], f"  {v[-1]:.0f}", va="center", fontsize=8, color=INK)
    ax.set_xlabel("epoch", fontsize=9, color=INK2); ax.set_ylabel("slot writes per useful op (interval)", fontsize=9, color=INK2)
    ax.set_title("Growth run — physical writes over time", fontsize=10, color=INK, loc="left")
    ax.set_ylim(bottom=0); style(ax); ax.legend(fontsize=8, frameon=False)
    fig.tight_layout(); fig.savefig(os.path.join(out, "fig_oram_growth.png")); plt.close(fig)

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bench", default=os.path.join(ROOT, "build-path", "deflex_bench_oram"))
    ap.add_argument("--out", default=os.path.join(ROOT, "oram_results"))
    ap.add_argument("--groups", default="capacity,window,eta,growth")
    ap.add_argument("--backends", default="ring,path")
    ap.add_argument("--epochs", type=int, default=400)
    ap.add_argument("--growth-epochs", type=int, default=1500)
    ap.add_argument("--q", type=int, default=200)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("-j", "--jobs", type=int, default=max(1, min(8, (os.cpu_count() or 2) - 1)))
    ap.add_argument("--quick", action="store_true", help="150 epochs, q=100, growth 400 epochs")
    a = ap.parse_args()
    if a.quick: a.epochs, a.q, a.growth_epochs = 150, 100, 400
    if not os.path.exists(a.bench):
        sys.exit(f"not found: {a.bench}\n  build: cmake -S pathoram -B build-path && cmake --build build-path -j8")
    backends = [b for b in a.backends.split(",") if b]
    groups = [g for g in a.groups.split(",") if g]
    for g in groups:
        if g not in GROUPS: sys.exit(f"unknown group {g}")
    os.makedirs(os.path.join(a.out, "runs"), exist_ok=True)

    members, jobs = [], {}
    for g in groups:
        for c0 in GROUPS[g]:
            cfg = dict(BASE); cfg.update({k: v for k, v in c0.items() if k in BASE}); cfg["q"] = a.q
            ep = a.growth_epochs if c0.get("growth") else a.epochs
            iv = max(1, ep // 50) if c0.get("growth") else max(1, ep // 4)
            members.append((g, c0, cfg, ep))
            for be in backends:
                jobs.setdefault((tuple(sorted(cfg.items())), ep, be), (cfg, be, ep, iv))
    print(f"{len(jobs)} runs, {a.jobs} in parallel -> {a.out}  (RingORAM runs are the slow ones)")
    results, t0 = {}, time.time()
    with ThreadPoolExecutor(max_workers=a.jobs) as ex:
        fut = {ex.submit(run, a.bench, cfg, be, ep, iv, a.seed, os.path.join(a.out, "runs")): k for k, (cfg, be, ep, iv) in jobs.items()}
        for i, f in enumerate(as_completed(fut), 1):
            r = f.result(); results[fut[f]] = r
            st = "ok" if r["rc"] == 0 and r["res"] else f"FAILED rc={r['rc']} (see {r['log']})"
            extra = f"slot writes/useful {r['res']['slot_writes_per_useful']:.0f}" if r["res"] else ""
            print(f"  [{i}/{len(jobs)}] {r['name']}  {r['secs']:.0f}s  {extra}  {st}", flush=True)
    print(f"done in {time.time() - t0:.0f}s")

    table = []
    for g, c0, cfg, ep in members:
        row = dict(group=g, xlabel=label(g, cfg), epochs=ep, **cfg)
        for be in backends:
            r = results[(tuple(sorted(cfg.items())), ep, be)]
            row[f"{be}_csv"] = r["csv"]
            if r["res"] and r["rc"] == 0:
                for k in ("amp", "shards", "sp_ops", "slot_writes_per_sp_op", "slot_writes_per_useful", "slot_reads_per_useful",
                          "critical_read_rtts_per_epoch", "critical_write_rtts_per_epoch", "peak_stash"):
                    row[f"{be}_{k}"] = r["res"][k]
        if "ring_slot_writes_per_useful" in row and "path_slot_writes_per_useful" in row:
            row["ratio"] = row["ring_slot_writes_per_useful"] / max(1e-9, row["path_slot_writes_per_useful"])
            row["same_sp_ops"] = row["ring_sp_ops"] == row["path_sp_ops"]
        table.append(row)

    keys = sorted({k for r in table for k in r})
    with open(os.path.join(a.out, "results_oram.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys); w.writeheader(); w.writerows(table)

    def fmt(r, k, f="{:.0f}"):
        return f.format(r[k]) if k in r else "—"
    with open(os.path.join(a.out, "results_oram.md"), "w") as f:
        f.write(f"# Ring vs. batched Path ORAM\n\nq={a.q}, {a.epochs} epochs per run (growth {a.growth_epochs}). "
                "Per useful client op unless noted; critical-path RTTs = per epoch, max over shards.\n")
        for g in groups:
            f.write(f"\n## {g}\n\n| config | DeFlex amp | shards | slot writes/useful Ring | Path | Ring/Path | "
                    "crit. read RTTs/epoch Ring | Path (+write) | slot writes/SP op Ring | Path | Path peak stash | same SP ops |\n|"
                    + "---|" * 12 + "\n")
            for r in [t for t in table if t["group"] == g]:
                amp = r.get("path_amp", r.get("ring_amp"))
                f.write(f"| {r['xlabel'].replace(chr(10), ' ')} | {('%.2f×' % amp) if amp else '—'} "
                        f"| {fmt(r, 'path_shards') if 'path_shards' in r else fmt(r, 'ring_shards')} "
                        f"| {fmt(r, 'ring_slot_writes_per_useful')} | {fmt(r, 'path_slot_writes_per_useful')} "
                        f"| {fmt(r, 'ratio', '{:.2f}×')} | {fmt(r, 'ring_critical_read_rtts_per_epoch', '{:.1f}')} "
                        f"| {fmt(r, 'path_critical_read_rtts_per_epoch', '{:.1f}')} (+{fmt(r, 'path_critical_write_rtts_per_epoch', '{:.1f}')}) "
                        f"| {fmt(r, 'ring_slot_writes_per_sp_op', '{:.1f}')} | {fmt(r, 'path_slot_writes_per_sp_op', '{:.1f}')} "
                        f"| {fmt(r, 'path_peak_stash')} | {r.get('same_sp_ops', '—')} |\n")
    try:
        import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
    except ImportError:
        plt = None; print("matplotlib not installed - no figures")
    if plt:
        for g in groups:
            rows = [t for t in table if t["group"] == g]
            if g == "growth": plot_growth(plt, {be: rows[0].get(f"{be}_csv") for be in backends}, a.out)
            else: plot_group(plt, g, rows, a.out)
    print(open(os.path.join(a.out, "results_oram.md")).read())
    bad = [k for k, r in results.items() if not (r["res"] and r["rc"] == 0)]
    if bad: print(f"WARNING: {len(bad)} run(s) failed; see {a.out}/runs/*.log")
    return 1 if bad else 0

if __name__ == "__main__":
    sys.exit(main())
