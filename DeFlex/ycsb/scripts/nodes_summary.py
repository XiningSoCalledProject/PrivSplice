#!/usr/bin/env python3
"""Turn <out>_nodes_start.txt / _end.txt into per-machine CPU seconds and NIC
bytes for the measurement window, and add per-request totals to the summary.

  nodes_summary.py <out prefix> [--completed N] [--hz 100]

Writes <out>_nodes.csv (one row per machine) and, if <out>_summary.csv exists
(ycsb_deflex), <out>_summary_full.csv = summary + cluster-wide overhead columns:
  cluster_cpu_s, cluster_cpu_ms_per_req, server_cpu_ms_per_req (all but 'local'),
  cluster_nic_bytes_per_req (rx+tx summed over machines / 2 = bytes on the wire)
For a baseline run, pass --completed (the number of requests it completed).
"""
import csv, sys, argparse

ap = argparse.ArgumentParser()
ap.add_argument("out"); ap.add_argument("--completed", type=float); ap.add_argument("--hz", type=float, default=100.0)
a = ap.parse_args()

def load(p):
    d = {}
    for line in open(p):
        f = line.split()
        if len(f) < 6 or f[2] == "0": continue
        d[f[0]] = tuple(int(float(x)) for x in f[2:6])   # float(): older snapshots from mawk ("4.5e+09")
    return d

s, e = load(a.out + "_nodes_start.txt"), load(a.out + "_nodes_end.txt")
rows = []
for h in s:
    if h not in e: continue
    b0, t0, r0, x0 = s[h]; b1, t1, r1, x1 = e[h]
    rows.append(dict(host=h, cpu_s=(b1 - b0) / a.hz, util=(b1 - b0) / max(1, t1 - t0), rx=r1 - r0, tx=x1 - x0))
with open(a.out + "_nodes.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["host", "cpu_s", "util", "rx", "tx"]); w.writeheader(); w.writerows(rows)

completed = a.completed
summ = None
try:
    summ = list(csv.DictReader(open(a.out + "_summary.csv")))[0]
    completed = completed or float(summ["completed"])
except FileNotFoundError:
    pass
if not completed:
    sys.exit("need --completed (no _summary.csv)")
cpu = sum(r["cpu_s"] for r in rows)
srv = sum(r["cpu_s"] for r in rows if r["host"] != "local")
wire = sum(r["rx"] + r["tx"] for r in rows) / 2.0
import os
extra = dict(cluster_cpu_s=cpu, cluster_cpu_ms_per_req=1000 * cpu / completed,
             server_cpu_ms_per_req=1000 * srv / completed, cluster_nic_bytes_per_req=wire / completed,
             max_util=max((r["util"] for r in rows), default=0),
             vcpus=float(os.environ.get("VCPUS") or os.cpu_count() or 0))
print(" ".join(f"{k}={v:.4g}" for k, v in extra.items()))
for r in rows:
    print(f"  {r['host']:>16}  cpu {r['cpu_s']:8.1f} s  util {100*r['util']:5.1f}%  rx {r['rx']/1e6:9.1f} MB  tx {r['tx']/1e6:9.1f} MB")
if summ is not None:
    summ.update({k: f"{v:.6g}" for k, v in extra.items()})
    with open(a.out + "_summary_full.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(summ.keys())); w.writeheader(); w.writerow(summ)
