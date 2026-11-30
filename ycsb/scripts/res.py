import csv, glob, os, re, sys
d = sys.argv[1]; rows = []
for p in sorted(glob.glob(d + "/*_summary.csv")):
    n = os.path.basename(p)[:-12]
    m = re.match(r"(?:sym_)?(.+?)(?:_1srv)?(?:_s\d+)?_f\d+_ip([\d.]+)_", n)
    if not m: continue
    r = next(csv.DictReader(open(p)))
    v = lambda *ks: float(next((r[k] for k in ks if r.get(k)), "nan"))
    rows.append((-float(m.group(2)), m.group(1), v("throughput_ops_s"), v("lat_mean_ms"), v("lat_p50_ms"), v("lat_p95_ms"), v("lat_p99_ms"), v("lat_max_ms"), r.get("final_shards", "") or r.get("shards", ""), v("final_keys", "end_records")))
rows.sort()
for x in rows:
    print(f"{-x[0]:.0%} {x[1]:<22}{x[2]:>7.0f} mean{x[3]:>9.1f} p50{x[4]:>8.1f} p95{x[5]:>9.1f} p99{x[6]:>9.1f} max{x[7]:>9.1f} shards {x[8]} keys {x[9]:,.0f}")
