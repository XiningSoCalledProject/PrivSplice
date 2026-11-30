#!/usr/bin/env python3
"""Merge <dir>/<glob> (default *_summary_full.csv) into <dir>/all_summary.csv.
Columns are the union over all files (older runs may lack newer columns, e.g.
'vcpus'); missing values are left empty.
  merge_summaries.py <dir> [glob]"""
import csv, glob, sys
d = sys.argv[1]; pat = sys.argv[2] if len(sys.argv) > 2 else "*_summary_full.csv"
rows = []
for p in sorted(glob.glob(f"{d}/{pat}")):
    rows += list(csv.DictReader(open(p)))
if rows:
    keys = []
    for r in rows:
        for k in r:
            if k not in keys: keys.append(k)
    with open(f"{d}/all_summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys, restval=""); w.writeheader(); w.writerows(rows)
    print(f"{len(rows)} runs -> {d}/all_summary.csv")
