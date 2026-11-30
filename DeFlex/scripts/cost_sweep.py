#!/usr/bin/env python3
"""DeFlex cost sweep: runs build/deflex_bench over parameter groups, classifies
every configuration with proof_checks/param_check.py, and writes

    <out>/results.csv        one row per configuration (all metrics)
    <out>/results.md         one table per group
    <out>/fig_<group>.png    SP ops per useful op, stacked by source
    <out>/fig_growth_*.png   amplification / shards over time (growth run)
    <out>/runs/              raw per-run CSV and logs

usage (from the DeFlex root):
    python3 scripts/cost_sweep.py                      # all groups, full size
    python3 scripts/cost_sweep.py --quick              # small, ~2-3 min smoke run
    python3 scripts/cost_sweep.py --groups eviction,capacity -j 6
    python3 scripts/cost_sweep.py --seeds 3            # 3 seeds per config (mean, min, max)

Groups
    eviction  : eta x kappa                    (eviction padding vs stash bound)
    capacity  : (alpha, minimum C for delta_cap <= 2^-40)
    sweep     : sweep rate b
    workload  : read/write mix, insert rate, Zipf skew
    growth    : one long run, amplification as the database grows
Plots need matplotlib (pip install matplotlib); everything else is stdlib.
"""
import argparse, csv, json, os, re, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor, as_completed

# L_q = q + b * MAX_SWEEPING (eq. Lq).  A run whose concurrently sweeping VROs
# exceed this aborts (correctly: the public Resolve bound would be violated).
MAX_SWEEPING = 16
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

BASE = dict(C=364, alpha=0.3, b=60, W=5, eta=0.5, kappa=1, eps=1.0,
            q=200, insert=0.1, write=0.3, zipf=0.0)

def groups(quick):
    g = {}
    g["eviction"] = [dict(eta=e, kappa=k) for k in (1, 2) for e in (0.25, 0.5, 1.0)]
    g["capacity"] = [dict(alpha=a, C=c) for a, c in ((0.2, 150), (0.25, 230), (0.3, 364), (0.35, 614), (0.4, 1154))]
    g["sweep"] = [dict(b=b) for b in (30, 60, 120, 240)]
    g["workload"] = [
        dict(label="read-heavy", insert=0.05, write=0.05),
        dict(label="balanced", insert=0.1, write=0.3),
        dict(label="write-heavy", insert=0.1, write=0.9),
        dict(label="fast-growth", insert=0.3, write=0.3),
        dict(label="zipf-0.99", insert=0.1, write=0.3, zipf=0.99),
    ]
    g["growth"] = [dict(label="growth", growth=True)]
    return g

# label of a configuration inside its group (x-axis tick)
def xlabel(group, cfg):
    if "label" in cfg and group != "growth":
        return cfg["label"]
    if group == "eviction":
        return f"η={cfg['eta']:g}, κ={cfg['kappa']}"
    if group == "capacity":
        return f"α={cfg['alpha']:g}\nC={cfg['C']}"
    if group == "sweep":
        return f"b={cfg['b']}"
    return "growth"

def classify(cfg):
    cmd = [sys.executable, os.path.join(ROOT, "proof_checks", "param_check.py"),
           "--C", str(cfg["C"]), "--alpha", str(cfg["alpha"]), "--eta", str(cfg["eta"]),
           "--kappa", str(cfg["kappa"]), "--b", str(cfg["b"]), "--eps-root", str(cfg["eps"]),
           "--bulk-bootstrap"]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=60).stdout
    except Exception as ex:                       # numpy missing etc.
        return "?", str(ex)
    m = re.search(r"=> \((i+)\)", out)
    ds = re.search(r"log2 delta_stash = (-?[\d.]+)", out)
    dc = re.search(r"log2 delta_cap = (-?[\d.]+|vacuous)", out)
    return (m.group(1) if m else "?"), f"stash 2^{ds.group(1) if ds else '?'}, cap 2^{dc.group(1) if dc else '?'}"

def run_one(bench, cfg, epochs, interval, seed, rundir):
    name = "_".join(f"{k}{cfg[k]}" for k in ("C", "alpha", "b", "eta", "kappa", "q", "insert", "write", "zipf")) + f"_e{epochs}_s{seed}"
    csvp = os.path.join(rundir, name + ".csv")
    jsp = os.path.join(rundir, name + ".jsonl")
    logp = os.path.join(rundir, name + ".log")
    if os.path.exists(jsp):
        os.remove(jsp)
    cmd = [bench, "--C", str(cfg["C"]), "--alpha", str(cfg["alpha"]), "--b", str(cfg["b"]),
           "--W", str(cfg["W"]), "--eta", str(cfg["eta"]), "--kappa", str(cfg["kappa"]), "--eps", str(cfg["eps"]),
           "--q", str(cfg["q"]), "--insert", str(cfg["insert"]), "--write", str(cfg["write"]),
           "--zipf", str(cfg["zipf"]), "--epochs", str(epochs), "--interval", str(interval),
           "--seed", str(seed), "--max-sweeping", str(MAX_SWEEPING), "--csv", csvp, "--summary", jsp]
    t0 = time.time()
    with open(logp, "w") as lf:
        rc = subprocess.run(cmd, stdout=lf, stderr=subprocess.STDOUT).returncode
    res = None
    if os.path.exists(jsp):
        with open(jsp) as f:
            res = json.loads(f.readline())
    return dict(rc=rc, res=res, csv=csvp, log=logp, secs=time.time() - t0)

COMPONENTS = [("pu_access", "real access (incl. cover)"),
              ("pu_sweep_record", "sweep: records"),
              ("pu_sweep_pad", "sweep: padding"),
              ("pu_evict_real", "eviction: real"),
              ("pu_evict_pad", "eviction: padding")]
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4"]   # categorical slots 1-5, fixed order
INK, INK2, GRID = "#1f1f1e", "#5f5e58", "#e4e3dd"

def plot_group(plt, group, rows, out):
    fig, ax = plt.subplots(figsize=(max(5.5, 1.25 * len(rows) + 2.5), 4.0), dpi=160)
    xs = list(range(len(rows)))
    bottom = [0.0] * len(rows)
    for (key, lab), col in zip(COMPONENTS, SERIES):
        vals = [r[key] for r in rows]
        ax.bar(xs, vals, bottom=bottom, width=0.62, color=col, label=lab, edgecolor="white", linewidth=1.5)
        bottom = [b + v for b, v in zip(bottom, vals)]
    for x, r in zip(xs, rows):
        ax.text(x, r["amp"] + 0.12, f"{r['amp']:.2f}×", ha="center", va="bottom", fontsize=8.5, color=INK)
    ax.set_xticks(xs)
    ax.set_xticklabels([r["xlabel"] + ("" if r["cls"] in ("i", "ii") else "\n(no ε,δ claim)") for r in rows], fontsize=8, color=INK2)
    ax.set_ylabel("SP ops per useful client op", fontsize=9, color=INK2)
    ax.set_title(f"DeFlex write amplification by source — {group}", fontsize=10, color=INK, loc="left")
    ax.set_ylim(0, max(r["amp"] for r in rows) * 1.15)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8); ax.set_axisbelow(True)
    for s in ("top", "right"): ax.spines[s].set_visible(False)
    for s in ("left", "bottom"): ax.spines[s].set_color(GRID)
    ax.tick_params(colors=INK2, labelsize=8)
    ax.legend(fontsize=7.5, frameon=False, loc="upper left", bbox_to_anchor=(1.0, 1.0))
    fig.tight_layout()
    fig.savefig(os.path.join(out, f"fig_{group}.png")); plt.close(fig)

def plot_growth(plt, csvp, out):
    with open(csvp) as f:
        rd = list(csv.DictReader(f))
    if not rd: return
    ep = [int(r["epoch"]) for r in rd]
    for col, ylab, fname in (("amplification", "SP ops per useful op (interval)", "fig_growth_amplification.png"),
                             ("shards", "shards", "fig_growth_shards.png"),
                             ("slot_writes_per_useful", "physical slot writes per useful op", "fig_growth_slot_writes.png")):
        fig, ax = plt.subplots(figsize=(6.0, 3.2), dpi=160)
        ax.plot(ep, [float(r[col]) for r in rd], color=SERIES[0], linewidth=2)
        ax.set_xlabel("epoch", fontsize=9, color=INK2); ax.set_ylabel(ylab, fontsize=9, color=INK2)
        ax.set_title(f"Growth run — {ylab}", fontsize=10, color=INK, loc="left")
        ax.yaxis.grid(True, color=GRID, linewidth=0.8); ax.set_axisbelow(True)
        for s in ("top", "right"): ax.spines[s].set_visible(False)
        for s in ("left", "bottom"): ax.spines[s].set_color(GRID)
        ax.tick_params(colors=INK2, labelsize=8)
        if col != "shards": ax.set_ylim(bottom=0)
        fig.tight_layout(); fig.savefig(os.path.join(out, fname)); plt.close(fig)

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bench", default=os.path.join(ROOT, "build", "deflex_bench"))
    ap.add_argument("--out", default=os.path.join(ROOT, "cost_results"))
    ap.add_argument("--groups", default="eviction,capacity,sweep,workload,growth")
    ap.add_argument("--epochs", type=int, default=400)
    ap.add_argument("--growth-epochs", type=int, default=1500)
    ap.add_argument("--q", type=int, default=200)
    ap.add_argument("--seeds", type=int, default=1)
    ap.add_argument("-j", "--jobs", type=int, default=max(1, min(8, (os.cpu_count() or 2) - 1)))
    ap.add_argument("--quick", action="store_true", help="150 epochs, q=100, growth 400 epochs")
    a = ap.parse_args()
    if a.quick:
        a.epochs, a.q, a.growth_epochs = 150, 100, 400
    if not os.path.exists(a.bench):
        sys.exit(f"bench binary not found: {a.bench}\n  build it: cmake --build build -j8 --target deflex_bench")
    os.makedirs(os.path.join(a.out, "runs"), exist_ok=True)
    G = groups(a.quick)
    wanted = [g for g in a.groups.split(",") if g]
    for g in wanted:
        if g not in G: sys.exit(f"unknown group {g}; choose from {','.join(G)}")

    # Expand to jobs; identical configurations are run once and shared.
    jobs, members = {}, []
    for g in wanted:
        for cfg0 in G[g]:
            cfg = dict(BASE); cfg.update({k: v for k, v in cfg0.items() if k in BASE}); cfg["q"] = a.q
            growth = cfg0.get("growth", False)
            epochs = a.growth_epochs if growth else a.epochs
            interval = max(1, epochs // 60) if growth else max(1, epochs // 8)
            for s in range(1, a.seeds + 1):
                key = (tuple(sorted(cfg.items())), epochs, s)
                jobs.setdefault(key, (cfg, epochs, interval, s))
            members.append((g, cfg0, cfg, epochs))
    print(f"{len(jobs)} runs ({len(members)} configurations x {a.seeds} seed(s)), {a.jobs} in parallel -> {a.out}")

    results = {}
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=a.jobs) as ex:
        fut = {ex.submit(run_one, a.bench, cfg, ep, iv, s, os.path.join(a.out, "runs")): key
               for key, (cfg, ep, iv, s) in jobs.items()}
        done = 0
        for f in as_completed(fut):
            key = fut[f]
            r = f.result(); results[key] = r; done += 1
            st = "ok" if r["rc"] == 0 and r["res"] else f"FAILED rc={r['rc']} (see {r['log']})"
            amp = f"amp {r['res']['amp']:.2f}x" if r["res"] else ""
            print(f"  [{done}/{len(jobs)}] {os.path.basename(r['csv'])[:-4]}  {r['secs']:.0f}s  {amp}  {st}", flush=True)
    print(f"all runs finished in {time.time() - t0:.0f}s")

    METRICS = ["amp", "amp_no_sweep", "amp_sweep", "evict_per_slot", "sweep_slots_per_useful"] + [k for k, _ in COMPONENTS] + [
        "slot_writes_per_access", "slot_writes_per_useful", "slot_reads_per_useful", "bytes_per_useful",
        "shards", "merges", "max_sweeping"]
    table = []
    for g, cfg0, cfg, epochs in members:
        rs = [results[(tuple(sorted(cfg.items())), epochs, s)] for s in range(1, a.seeds + 1)]
        ok = [r["res"] for r in rs if r["res"] and r["rc"] == 0]
        cls, why = classify(cfg)
        row = dict(group=g, xlabel=xlabel(g, cfg0), cls=cls, bounds=why, runs_ok=len(ok), seeds=a.seeds, epochs=epochs,
                   **{k: cfg[k] for k in ("C", "alpha", "b", "W", "eta", "kappa", "q", "insert", "write", "zipf")})
        for m in METRICS:
            vals = [float(x[m]) for x in ok]
            row[m] = sum(vals) / len(vals) if vals else float("nan")
            row[m + "_min"] = min(vals) if vals else float("nan")
            row[m + "_max"] = max(vals) if vals else float("nan")
        row["growth_csv"] = rs[0]["csv"]
        table.append(row)

    with open(os.path.join(a.out, "results.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(table[0].keys())); w.writeheader(); w.writerows(table)

    with open(os.path.join(a.out, "results.md"), "w") as f:
        f.write(f"# DeFlex cost sweep\n\nq={a.q} queries/epoch, {a.epochs} epochs per run "
                f"(growth: {a.growth_epochs}), {a.seeds} seed(s). Values are per useful client op.\n"
                "Class: (i) count-level guaranteed, (iii) functional test only (param_check.py).\n")
        for g in wanted:
            rows = [r for r in table if r["group"] == g]
            f.write(f"\n## {g}\n\n| config | class | SP amp | sweep share (incl. its eviction) | no sweep | access | sweep rec | sweep pad | evict real | evict pad "
                    "| slot writes/access | slot writes/useful | shards | merges |\n|" + "---|" * 14 + "\n")
            for r in rows:
                if r["runs_ok"] == 0:
                    f.write(f"| {r['xlabel'].replace(chr(10), ' ')} | ({r['cls']}) | FAILED (see runs/*.log) |" + " |" * 11 + "\n")
                    continue
                f.write(f"| {r['xlabel'].replace(chr(10), ' ')} | ({r['cls']}) | {r['amp']:.2f}× | {r['amp_sweep']:.2f}× ({100*r['amp_sweep']/r['amp']:.0f}%) | {r['amp_no_sweep']:.2f}× "
                        f"| {r['pu_access']:.2f} | {r['pu_sweep_record']:.2f} | {r['pu_sweep_pad']:.2f} "
                        f"| {r['pu_evict_real']:.2f} | {r['pu_evict_pad']:.2f} | {r['slot_writes_per_access']:.1f} "
                        f"| {r['slot_writes_per_useful']:.0f} | {r['shards']:.0f} | {r['merges']:.0f} |\n")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed - skipped figures (python3 -m pip install --user matplotlib)")
        plt = None
    if plt:
        for g in wanted:
            rows = [r for r in table if r["group"] == g]
            rows = [r for r in rows if r["runs_ok"] > 0]
            if not rows:
                continue
            if g == "growth":
                plot_growth(plt, rows[0]["growth_csv"], a.out)
            else:
                plot_group(plt, g, rows, a.out)
    print(f"\nwrote {a.out}/results.csv, results.md" + (" and figures" if plt else ""))
    with open(os.path.join(a.out, "results.md")) as f:
        print(f.read())
    bad = [r for r in table if r["runs_ok"] < r["seeds"]]
    if bad:
        print(f"WARNING: {len(bad)} configuration(s) had failed runs; see runs/*.log")
        return 1
    return 0

if __name__ == "__main__":
    sys.exit(main())
