import csv, glob, os, re, sys
for d in sys.argv[1:]:
    rows = []
    for p in glob.glob(d + "/*_r*_summary.csv"):
        n = os.path.basename(p)[:-12]
        m = re.match(r"(.+?)_f(\d+)_ip1\.0_r(\d+)$", n)
        if not m: continue
        r = next(csv.DictReader(open(p)))
        g = lambda *ks: float(next((r[k] for k in ks if r.get(k)), "nan"))
        rows.append((m.group(1), int(m.group(3)), g("throughput_ops_s"), g("lat_p50_ms"), g("lat_p99_ms"), g("lat_max_ms"), g("final_keys", "end_records")))
    if not rows: continue
    print(f"\n== {os.path.basename(d)} (100% insert) ==")
    print(f"{'system':<15}{'rate':>8}{'ops/s':>9}{'p50 ms':>10}{'p99 ms':>11}{'max ms':>11}{'keys':>13}")
    for x in sorted(rows):
        print(f"{x[0]:<15}{x[1]:>8}{x[2]:>9.0f}{x[3]:>10.1f}{x[4]:>11.1f}{x[5]:>11.1f}{x[6]:>13,.0f}")
