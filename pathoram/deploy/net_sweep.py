#!/usr/bin/env python3
"""Network sweep for DeFlex on batched Path ORAM (one machine, emulated network).

For every (RTT, q) pair it runs pathoram/deploy/run_local.sh (storage + SPs + QP
as separate processes, emulated QP<->SP and SP<->storage links), parses the
QP summary, and writes

    <out>/results_net.csv     one row per (RTT, q)
    <out>/results_net.md      tables
    <out>/fig_net_latency.png p50 epoch latency vs RTT (one line per q), with the
                              RingORAM NETWORK-ONLY LOWER BOUND for comparison
    <out>/fig_net_throughput.png  throughput vs RTT (one line per q)
    <out>/logs/               per-run logs

RingORAM lower bound (estimate, not a measurement): the in-process benchmark
(build-path/deflex_bench_oram --oram ring, same parameters) gives the number of
storage round trips on the critical path per epoch, R_ring.  Its epoch latency
is at least (R_ring + 3) * RTT: R_ring sequential storage round trips plus the
three QP<->SP rounds (Resolve, access, commit), ignoring all computation.

usage (from the DeFlex root):
    python3 pathoram/deploy/net_sweep.py
    python3 pathoram/deploy/net_sweep.py --rtts 0,0.2,1,5 --qs 100,200,500,1000 --epochs 150
    python3 pathoram/deploy/net_sweep.py --quick          # 2 RTTs x 2 q, 40 epochs
"""
import argparse, csv, json, math, os, re, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))

PAT = {
    "mean": r"epoch latency .*?: mean ([\d.]+) ms",
    "p50": r"epoch latency .*?p50 ([\d.]+)",
    "p90": r"epoch latency .*?p90 ([\d.]+)",
    "p99": r"epoch latency .*?p99 ([\d.]+)",
    "max": r"epoch latency .*?max ([\d.]+) ms",
    "p50_plain": r"epochs without eviction p50 ([\d.]+) ms",
    "p50_evict": r"with eviction p50 ([\d.]+) ms",
    "throughput": r"throughput: ([\d.]+) client queries/s",
    "checked": r"correctness: (\d+) returned values checked",
    "wrong": r"checked, (\d+) wrong",
    "shards": r"^shards (\d+), merges",
    "amp": r"DeFlex amplification ([\d.]+)x",
}

def parse(text):
    out = {}
    for k, p in PAT.items():
        m = re.search(p, text, re.M)
        out[k] = float(m.group(1)) if m else float("nan")
    out["ok"] = "NET RUN OK" in text
    return out

def max_shards_for(a, q):
    """Shards the run will need (initial + IOO activations), with headroom."""
    qmax = min(q, math.ceil(q * a.insert + 6 * math.sqrt(q * a.insert * (1 - a.insert)) + 1))
    per_ioo = math.floor(a.alpha * 2 * a.C)
    need = a.init_shards + 2 * math.ceil((a.epochs * q * a.insert + qmax) / per_ioo) + 4
    return int(min(a.max_shards_cap, max(need, a.init_shards + 4)))

def ring_rtts(a, q, logdir):
    bench = os.path.join(ROOT, a.build_path, "deflex_bench_oram")
    if not os.path.exists(bench):
        print(f"  (no {bench}: RingORAM lower bound skipped)")
        return None
    js = os.path.join(logdir, f"ring_q{q}.jsonl")
    if os.path.exists(js): os.remove(js)
    cmd = [bench, "--oram", "ring", "--C", str(a.C), "--alpha", str(a.alpha), "--eta", str(a.eta), "--W", str(a.W),
           "--b", str(a.b), "--q", str(q), "--insert", str(a.insert), "--write", str(a.write),
           "--epochs", str(a.epochs), "--interval", str(a.epochs), "--csv", os.devnull, "--summary", js]
    with open(os.path.join(logdir, f"ring_q{q}.log"), "w") as lf:
        subprocess.run(cmd, stdout=lf, stderr=subprocess.STDOUT)
    if not os.path.exists(js): return None
    return json.loads(open(js).readline())["critical_read_rtts_per_epoch"]

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rtts", default="0,0.2,1,5", help="emulated RTTs in ms (both links)")
    ap.add_argument("--qs", default="100,200,500,1000", help="queries per epoch")
    ap.add_argument("--gbps", type=float, default=25)
    ap.add_argument("--epochs", type=int, default=150)
    ap.add_argument("--C", type=int, default=1154)
    ap.add_argument("--alpha", type=float, default=0.4)
    ap.add_argument("--eta", type=float, default=0.25)
    ap.add_argument("--W", type=int, default=10)
    ap.add_argument("--b", type=int, default=60)
    ap.add_argument("--insert", type=float, default=0.1)
    ap.add_argument("--write", type=float, default=0.3)
    ap.add_argument("--init-shards", type=int, default=8)
    ap.add_argument("--max-shards-cap", type=int, default=60, help="never start more SPs than this (CPU cores)")
    ap.add_argument("--build-net", default="build-net")
    ap.add_argument("--build-path", default="build-path")
    ap.add_argument("--out", default=os.path.join(ROOT, "net_results"))
    ap.add_argument("--no-ring", action="store_true", help="skip the RingORAM lower bound")
    ap.add_argument("--quick", action="store_true")
    a = ap.parse_args()
    if a.quick: a.rtts, a.qs, a.epochs = "0,1", "100,200", 40
    rtts = [float(x) for x in a.rtts.split(",")]
    qs = [int(x) for x in a.qs.split(",")]
    logdir = os.path.join(a.out, "logs"); os.makedirs(logdir, exist_ok=True)
    runner = os.path.join(HERE, "run_local.sh")

    ring = {}
    if not a.no_ring:
        print("RingORAM critical-path round trips (in-process benchmark, same parameters):")
        for q in qs:
            ring[q] = ring_rtts(a, q, logdir)
            print(f"  q={q}: {ring[q]}")

    rows, t0 = [], time.time()
    for q in qs:
        ms = max_shards_for(a, q)
        for r in rtts:
            tag = f"rtt{r:g}_q{q}"
            env = dict(os.environ, BUILD=a.build_net, MAX_SHARDS=str(ms), LOGDIR=os.path.join(logdir, tag),
                       QP_SP_RTT_MS=str(r), SP_ST_RTT_MS=str(r),
                       QP_SP_GBPS=str(a.gbps if r > 0 else 0), SP_ST_GBPS=str(a.gbps if r > 0 else 0))
            cmd = [runner, "--C", str(a.C), "--alpha", str(a.alpha), "--eta", str(a.eta), "--W", str(a.W), "--b", str(a.b),
                   "--q", str(q), "--insert", str(a.insert), "--write", str(a.write), "--epochs", str(a.epochs),
                   "--csv", os.path.join(logdir, tag + ".csv")]
            t = time.time()
            p = subprocess.run(cmd, env=env, cwd=ROOT, capture_output=True, text=True)
            res = parse(p.stdout + p.stderr)
            row = dict(rtt_ms=r, q=q, max_shards=ms, secs=round(time.time() - t, 1), **res)
            if q in ring and ring[q] is not None:
                row["ring_rtts_per_epoch"] = ring[q]
                row["ring_lower_bound_ms"] = (ring[q] + 3) * r
            rows.append(row)
            print(f"  RTT {r:g} ms, q={q:4d} ({ms} SPs): p50 {res['p50']:.2f} ms, throughput {res['throughput']:.0f} q/s, "
                  f"{'ok' if res['ok'] and res['wrong'] == 0 else 'FAILED (see ' + os.path.join(logdir, tag) + ')'}", flush=True)
    print(f"done in {time.time() - t0:.0f} s")

    keys = sorted({k for r in rows for k in r})
    with open(os.path.join(a.out, "results_net.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys); w.writeheader(); w.writerows(rows)
    with open(os.path.join(a.out, "results_net.md"), "w") as f:
        f.write(f"# DeFlex over an emulated network (batched Path ORAM)\n\nC={a.C} alpha={a.alpha} eta={a.eta} W={a.W} b={a.b}, "
                f"{a.epochs} epochs, {a.gbps:g} Gbit/s per link. Latency = one epoch (ms).\n\n"
                "| RTT (ms) | q | shards | p50 | p50 no evict | p50 evict | p99 | throughput (q/s) | RingORAM lower bound (ms, est.) | correct |\n"
                "|---|---|---|---|---|---|---|---|---|---|\n")
        for r in rows:
            lb = f"{r['ring_lower_bound_ms']:.1f}" if "ring_lower_bound_ms" in r else "—"
            f.write(f"| {r['rtt_ms']:g} | {r['q']} | {r['shards']:.0f} | {r['p50']:.2f} | {r['p50_plain']:.2f} | {r['p50_evict']:.2f} "
                    f"| {r['p99']:.2f} | {r['throughput']:.0f} | {lb} | {'yes' if r['ok'] and r['wrong'] == 0 else 'NO'} |\n")
    try:
        import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
    except ImportError:
        plt = None; print("matplotlib not installed - no figures")
    if plt:
        cols = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#6250d6"]
        INK, INK2, GRID = "#1f1f1e", "#5f5e58", "#e4e3dd"
        def style(ax):
            ax.yaxis.grid(True, color=GRID, linewidth=0.8); ax.set_axisbelow(True)
            for s in ("top", "right"): ax.spines[s].set_visible(False)
            for s in ("left", "bottom"): ax.spines[s].set_color(GRID)
            ax.tick_params(colors=INK2, labelsize=8)
        xs = sorted(set(rtts))
        # latency
        fig, ax = plt.subplots(figsize=(6.4, 3.8), dpi=160)
        for i, q in enumerate(qs):
            pts = sorted((r["rtt_ms"], r["p50"]) for r in rows if r["q"] == q)
            ax.plot([p[0] for p in pts], [p[1] for p in pts], marker="o", markersize=5, linewidth=2, color=cols[i % 6], label=f"Path ORAM, q={q}")
        ring_q = 200 if 200 in ring else (qs[0] if qs else None)
        if ring_q is not None and ring.get(ring_q):
            lb = [(ring[ring_q] + 3) * x for x in xs if x > 0]
            ax.plot([x for x in xs if x > 0], lb, linestyle="--", marker="s", markersize=5, linewidth=2, color=INK2, label=f"RingORAM lower bound (est.), q={ring_q}")
        ax.set_yscale("log"); ax.set_xlabel("emulated round-trip time (ms)", fontsize=9, color=INK2)
        ax.set_ylabel("p50 epoch latency (ms, log)", fontsize=9, color=INK2)
        ax.set_title("Epoch latency vs. network RTT", fontsize=10, color=INK, loc="left"); style(ax)
        ax.legend(fontsize=7.5, frameon=False, loc="upper left", bbox_to_anchor=(1.0, 1.0))
        fig.tight_layout(); fig.savefig(os.path.join(a.out, "fig_net_latency.png")); plt.close(fig)
        # throughput
        fig, ax = plt.subplots(figsize=(6.4, 3.8), dpi=160)
        for i, q in enumerate(qs):
            pts = sorted((r["rtt_ms"], r["throughput"]) for r in rows if r["q"] == q)
            ax.plot([p[0] for p in pts], [p[1] for p in pts], marker="o", markersize=5, linewidth=2, color=cols[i % 6], label=f"q={q}")
            ax.text(pts[-1][0], pts[-1][1], f"  {pts[-1][1]:.0f}", va="center", fontsize=7.5, color=INK)
        ax.set_xlabel("emulated round-trip time (ms)", fontsize=9, color=INK2); ax.set_ylabel("client queries / s", fontsize=9, color=INK2)
        ax.set_ylim(bottom=0); ax.set_title("Throughput vs. network RTT (batched Path ORAM)", fontsize=10, color=INK, loc="left"); style(ax)
        ax.legend(fontsize=7.5, frameon=False, loc="upper left", bbox_to_anchor=(1.0, 1.0))
        fig.tight_layout(); fig.savefig(os.path.join(a.out, "fig_net_throughput.png")); plt.close(fig)
    print(open(os.path.join(a.out, "results_net.md")).read())
    return 0 if all(r["ok"] and r["wrong"] == 0 for r in rows) else 1

if __name__ == "__main__":
    sys.exit(main())
