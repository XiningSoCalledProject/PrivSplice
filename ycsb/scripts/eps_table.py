#!/usr/bin/env python3
"""ε_Root sensitivity table: mean and std over repetitions (seeds).
  eps_table.py <all_summary.csv> <out.csv>
One row per (mode, rate, theta, shards, in_place, eps_root); rows without eps_root are ignored.
(in_place: 1 = v8.9 in-place retention, 0 = v8.8; runs from before the flag existed count as 0.)"""
import csv, sys, statistics as st
from collections import defaultdict

METRICS = ["throughput_ops_s", "lat_mean_ms", "lat_p50_ms", "lat_p99_ms", "epoch_exec_mean_ms",
           "cluster_cpu_ms_per_req", "qp_cpu_ms_per_req", "oram_bytes_per_req", "cluster_nic_bytes_per_req",
           "sp_ops_per_req", "evict_writes_real_per_req", "evict_writes_dummy_per_req", "evict_dummy_frac",
           "evict_bytes_per_req", "evict_time_frac", "evict_time_ms_per_epoch", "qp_stash_mean", "qp_stash_max",
           "occ_max_frac", "stay_frac_measured", "stay_prob_theory", "retain_frac",
           "oram_slot_writes_per_req", "access_writes_real_per_req", "access_writes_dummy_per_req",
           "sweep_slots_per_req", "sweep_records_per_req"]

def f(x):
    try: return float(x)
    except (TypeError, ValueError): return None

rows = [r for r in csv.DictReader(open(sys.argv[1])) if r.get("eps_root", "") != ""]
g = defaultdict(list)
for r in rows:
    k = (r["mode"], r["rate"] if r["mode"] == "open" else "", r["theta"], r["shards"], r.get("in_place") or "0",
         float(r["eps_root"]))
    g[k].append(r)
out = []
for k in sorted(g, key=lambda k: (k[0], f(k[1]) or 0, float(k[2]), int(k[3]), k[4], k[5])):
    rs = g[k]
    o = {"mode": k[0], "rate": k[1], "theta": k[2], "shards": k[3], "in_place": k[4], "eps_root": k[5],
         "r": rs[0]["r"], "eps_star": rs[0]["eps_star"], "reps": len(rs)}
    for m in METRICS:
        v = [f(r.get(m)) for r in rs]; v = [x for x in v if x is not None]
        o[m] = round(st.mean(v), 6) if v else ""
        o[m + "_std"] = round(st.stdev(v), 6) if len(v) > 1 else (0 if v else "")
    out.append(o)
if out:
    with open(sys.argv[2], "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(out[0])); w.writeheader(); w.writerows(out)
    print(f"{len(out)} configurations -> {sys.argv[2]}")
    # short console view
    print(f"{'mode':6} {'theta':>5} {'E':>3} {'epsR':>4} {'eps*':>5} {'tput':>9} {'p99':>7} {'cpu/req':>8} {'B/req':>8} {'evDummy/req':>11} {'evict%':>6} {'stay':>5} {'inpl':>4} {'retain':>6}")
    for o in out:
        cpu = o["cluster_cpu_ms_per_req"] if o["cluster_cpu_ms_per_req"] != "" else o["qp_cpu_ms_per_req"]
        print(f"{o['mode'][:6]:6} {o['theta']:>5} {o['shards']:>3} {o['eps_root']:>4} {float(o['eps_star']):5.2f} "
              f"{o['throughput_ops_s'] or 0:9.0f} {o['lat_p99_ms'] or 0:7.1f} {cpu or 0:8.4f} {o['oram_bytes_per_req'] or 0:8.0f} "
              f"{o['evict_writes_dummy_per_req'] or 0:11.3f} {100*(o['evict_time_frac'] or 0):6.1f} {o['stay_frac_measured'] or 0:5.3f} {o['in_place']:>4} {o['retain_frac'] or 0:6.3f}")
