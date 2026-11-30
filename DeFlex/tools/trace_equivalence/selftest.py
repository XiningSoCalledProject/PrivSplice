#!/usr/bin/env python3
"""End-to-end self-test of the (M5) pipeline: driver.cpp + reference tree
ORAM (ref/) + trace_log.h + analyze.py.  Needs a C++17 compiler ($CXX, default c++).

case            ORAM / input                               expected verdict
correct         reference ORAM, structural tests only       0 NOT REJECTED
naive_insert    INSERT touches no path                      1 REJECTED
no_remap        block keeps its leaf                        1 REJECTED
rare_extra      10% of INSERTs read one extra bucket        1 REJECTED
small_sample    correct ORAM, 600 windows                   2 INCONCLUSIVE (underpowered)
transport_only  correct ORAM, bucket ids removed            2 INCONCLUSIVE (no bucket level)
timing (info)   correct ORAM incl. timing tests             printed, not asserted: the
                reference ORAM's in-process timing is NOT constant (e.g. INSERT grows a
                hash map), which the KS test may detect - timing has to be measured on
                the real deployment."""
import csv, os, subprocess, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))

def run(cmd, env=None):
    return subprocess.run(cmd, capture_output=True, text=True, env=env)

def main():
    tmp = tempfile.mkdtemp(prefix="m5_selftest_")
    drv = os.path.join(tmp, "driver")
    r = run([os.environ.get("CXX", "c++"), "-O2", "-std=c++17", "-I" + os.path.join(HERE, "ref"), "-I" + HERE,
             os.path.join(HERE, "driver.cpp"), "-o", drv])
    if r.returncode: print(r.stderr); return 1
    def trace(mode, trials):
        env = dict(os.environ, REF_LEAK=mode)
        ops, st = os.path.join(tmp, f"ops_{mode}_{trials}.csv"), os.path.join(tmp, f"st_{mode}_{trials}.csv")
        run([drv, ops, st, str(trials), "64", "1000"], env)
        return ops, st
    def analyze(ops, st, *extra):
        r = run([sys.executable, os.path.join(HERE, "analyze.py"), ops, st, *extra])
        return r.returncode, r.stdout.strip().splitlines()[-1]
    ok = True
    ops, st = trace("none", 24000)
    nob = os.path.join(tmp, "st_nobucket.csv")
    with open(st) as fi, open(nob, "w", newline="") as fo:
        rd = csv.DictReader(fi); w = csv.writer(fo); w.writerow(["t_ns", "dir", "bytes", "bucket"])
        for row in rd: w.writerow([row["t_ns"], row["dir"], row["bytes"], -1])
    cases = [("correct", (ops, st, "--no-timing"), 0),
             ("naive_insert", trace("naive_insert", 24000) + ("--no-timing",), 1),
             ("no_remap", trace("no_remap", 24000) + ("--no-timing",), 1),
             ("rare_extra", trace("rare_extra", 24000) + ("--no-timing",), 1),
             ("small_sample", trace("none", 600) + ("--no-timing",), 2),
             ("transport_only", (ops, nob, "--no-timing"), 2)]
    for name, args, want in cases:
        code, last = analyze(*args)
        good = code == want; ok &= good
        print(f"{name:<15} exit={code} expected={want} {'OK   ' if good else 'WRONG'} | {last}")
    code, last = analyze(ops, st)
    print(f"{'timing (info)':<15} exit={code} (not asserted)  | {last}")
    print("SELFTEST", "PASSED" if ok else "FAILED")
    return 0 if ok else 1

if __name__ == "__main__":
    sys.exit(main())
