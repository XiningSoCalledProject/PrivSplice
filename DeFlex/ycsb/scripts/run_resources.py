#!/usr/bin/env python3
"""run_resources.py — CPU / memory per run from cluster_monitor.sh samples (11/08/26).

    python3 ycsb/scripts/run_resources.py ~/ycsb_data/grow_9node_50M ~/ycsb_data/monitor.csv

Run boundaries come from <dir>/logs/stages.log ("### <system> ip=<ip> <rt>   <date>" up to the next
"###" line), so a run's span includes its load / start-up.  Writes
  <dir>/resources_summary.csv      one row per run
  <dir>/resources/<run>.csv        per sample: t (s since run start), server memory, active servers, cores
Columns (servers = the 8 nodes, system memory = RSS of deflex_sp_server + oramExecutor + redis-server):
  server_cores_mean     mean busy cores summed over all servers
  qp_cores_mean         mean busy cores on the QP
  cpu_core_s_per_kreq   (servers + QP) busy core-seconds per 1000 completed requests
  server_mem_gb_mean / _peak   system memory summed over servers
  active_servers_mean   servers holding > 512 MB of system memory (activated), time-averaged
  server_hours          active servers x hours  (what an elastic deployment pays for)
"""
import calendar, csv, glob, os, re, sys, time
from collections import defaultdict

d, mon = sys.argv[1], sys.argv[2]
ACTIVE_MB = float(os.environ.get("ACTIVE_MB", 512))
stage_re = re.compile(r"^### (\S+)(?: \((\d+) shards\))? ip=(\S+) (\S+)\s+(.+?)\s*$")
any_re = re.compile(r"^### .*?\s{2,}(\w{3} \w{3}\s+\d+ \d\d:\d\d:\d\d \w+ \d{4})\s*$")
def ts(s):   # `date` output of this machine: "Sun Nov  8 20:55:56 UTC 2026" (EC2) or a local zone name
    p = re.sub(r"\s+", " ", s.strip()).split(" ")
    st = time.strptime(" ".join(p[:4] + p[5:]), "%a %b %d %H:%M:%S %Y")
    return calendar.timegm(st) if p[4] in ("UTC", "GMT") else time.mktime(st)

marks = []   # (t, kind, info)
for line in open(os.path.join(d, "logs", "stages.log")):
    m = stage_re.match(line.rstrip("\n"))
    if m and not m.group(1) in ("trace", "done"):
        marks.append((ts(m.group(5)), "run", (m.group(1), m.group(2), m.group(3), m.group(4))))
    else:
        m2 = any_re.match(line.rstrip("\n"))
        if m2: marks.append((ts(m2.group(1)), "other", None))
marks.sort(key=lambda x: x[0])

rows = defaultdict(list)   # host -> samples
for r in csv.DictReader(open(mon)):
    try:
        rows[r["host"]].append({k: (float(v) if k != "host" else v) for k, v in r.items()})
    except ValueError:
        continue
hosts = [h for h in rows if h != "qp"]
tmax = max((s["ts"] for h in rows for s in rows[h]), default=0)

def summary_for(sysname, shards, ip, rt):
    pat = f"{sysname}_s{shards}_f*_ip{ip}_{rt}_summary.csv" if shards else f"{sysname}_f*_ip{ip}_{rt}_summary.csv"
    fs = sorted(glob.glob(os.path.join(d, pat)))
    return fs[-1] if fs else None

os.makedirs(os.path.join(d, "resources"), exist_ok=True)
out = []
for i, (t0, kind, info) in enumerate(marks):
    if kind != "run": continue
    t1 = marks[i + 1][0] if i + 1 < len(marks) else tmax
    sysname, shards, ip, rt = info
    sf = summary_for(sysname, shards, ip, rt)
    if not sf: continue                               # run not finished (or no summary)
    tag = os.path.basename(sf)[:-len("_summary.csv")]
    srow = next(csv.DictReader(open(sf)))
    done = float(srow.get("completed") or 0)
    win = {h: [s for s in rows[h] if t0 <= s["ts"] <= t1] for h in rows}
    if not win.get("qp") or len(win["qp"]) < 2: continue
    def cores(h):
        w = win.get(h, [])
        if len(w) < 2: return 0.0, 0.0
        db = w[-1]["busy_jiffies"] - w[0]["busy_jiffies"]; dt = w[-1]["total_jiffies"] - w[0]["total_jiffies"]
        return (db / dt * w[-1]["ncpu"] if dt > 0 else 0.0), db / 100.0      # mean busy cores, core-seconds
    srv = [cores(h) for h in hosts]; qp = cores("qp")
    core_s = sum(c[1] for c in srv) + qp[1]
    # per-sample timeline (samples of one round share a ts)
    by_ts = defaultdict(dict)
    for h in hosts:
        for s in win[h]: by_ts[s["ts"]][h] = s
    tl, mem, act = [], [], []
    prev = {}
    for t in sorted(by_ts):
        m = sum(s["rss_sp_mb"] + s["rss_oram_exec_mb"] + s["rss_redis_mb"] for s in by_ts[t].values()) / 1024
        a = sum(1 for s in by_ts[t].values() if s["rss_sp_mb"] + s["rss_oram_exec_mb"] + s["rss_redis_mb"] > ACTIVE_MB)
        c = 0.0
        for h, s in by_ts[t].items():
            if h in prev and s["total_jiffies"] > prev[h]["total_jiffies"]:
                c += (s["busy_jiffies"] - prev[h]["busy_jiffies"]) / (s["total_jiffies"] - prev[h]["total_jiffies"]) * s["ncpu"]
            prev[h] = s
        mem.append(m); act.append(a); tl.append((t - t0, m, a, c))
    span = t1 - t0
    with open(os.path.join(d, "resources", tag + ".csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(["t_s", "server_mem_gb", "active_servers", "server_cores"])
        for r in tl: w.writerow([f"{r[0]:.0f}", f"{r[1]:.2f}", r[2], f"{r[3]:.2f}"])
    out.append({"run": tag, "span_s": f"{span:.0f}", "completed": int(done),
                "server_cores_mean": f"{sum(c[0] for c in srv):.2f}", "qp_cores_mean": f"{qp[0]:.2f}",
                "cpu_core_s_per_kreq": f"{core_s / done * 1000:.3f}" if done else "",
                "server_mem_gb_mean": f"{sum(mem) / len(mem):.2f}" if mem else "", "server_mem_gb_peak": f"{max(mem):.2f}" if mem else "",
                "active_servers_mean": f"{sum(act) / len(act):.2f}" if act else "",
                "server_hours": f"{sum(act) / len(act) * span / 3600:.2f}" if act else ""})
if out:
    p = os.path.join(d, "resources_summary.csv")
    with open(p, "w", newline="") as f:
        w = csv.DictWriter(f, list(out[0])); w.writeheader(); w.writerows(out)
    print(f"wrote {p} ({len(out)} runs) and {d}/resources/<run>.csv")
    for r in out:
        print(f"  {r['run']:<48} cores srv {r['server_cores_mean']:>6} qp {r['qp_cores_mean']:>5}  "
              f"core-s/kreq {r['cpu_core_s_per_kreq']:>7}  mem {r['server_mem_gb_mean']:>6}/{r['server_mem_gb_peak']:>6} GB  "
              f"servers {r['active_servers_mean']:>4}  server-h {r['server_hours']}")
else:
    print("no finished run inside the monitored time range yet")
