"""LAB, never merged. counts.py DIR CLICKBENCH: instructions under cachegrind as the speed gate counts them, base and new.
DIR has base and new (wcol), bench-base and bench-new (native_bench), and sf (TPC-H)."""
import json, os, re, subprocess, sys
from concurrent.futures import ThreadPoolExecutor
D, CLICK = sys.argv[1], sys.argv[2]
GRIND = ["valgrind", "--tool=cachegrind", "--cache-sim=no", "--vex-guest-chase=no", "--cachegrind-out-file=/dev/null"]
ENV = {"PATH": os.environ["PATH"], "MIMALLOC_PURGE_DELAY": "-1", "GLIBC_TUNABLES": f"glibc.cpu.x86_rep_stosb_threshold={2 ** 40}"}
HINTS = json.dumps({"hashReducers": 4, "targetGroupBytes": 65536})
TABLES = "customer lineitem nation orders part partsupp region supplier".split()
def refs(args, given=None):
    ran = subprocess.run([*GRIND, *args], input=given, capture_output=True, text=True, env=ENV)
    found = re.search(r"I\s+refs:\s+([\d,]+)", ran.stderr)
    assert ran.returncode == 0 and found, ran.stderr[-600:]
    return int(found[1].replace(",", "")), ran.stdout
def click(build, line):
    count, out = refs([f"{D}/bench-{build}", "data/hits_subset_500k.parquet", "--nodes", "1", "--instructions", "--hints", HINTS], line)
    return count, json.loads(out)["status"]
def tpch(build, sql):
    files = [x for t in TABLES for x in ("--source", f"{t}={D}/sf/{t}.parquet")]
    count, out = refs([f"{D}/wcol-{build}", *files, "--threads", "1", "--memory", str(4 << 30), "--row-cap", "0", sql])
    return count, json.loads(out)["rows"]
queries = [l.strip().rstrip(";") for l in open(f"{D}/queries.sql") if l.strip()]
assert len(queries) == 22
jobs = [(f"TPC-H Q{i}", tpch, q) for i, q in enumerate(queries, 1)]
jobs += [("ClickBench " + json.loads(l)["name"], click, l) for l in open(CLICK) if l.strip()]
with ThreadPoolExecutor(os.cpu_count()) as pool:
    ran = [(name, [pool.submit(of, build, q) for build in ("base", "new")]) for name, of, q in jobs]
    for name, both in ran:
        (base, was), (new, now) = [one.result() for one in both]
        print(f"{name:16} {base:14,} {new:14,} {100 * (new - base) / base:+8.3f}%  {'same answer' if was == now else 'NOT THE SAME'}{'  <-- past 0.05%' if new > base * 1.0005 else ''}", flush=True)
