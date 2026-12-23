"""Before and after, on one machine, alternating run by run: ab.py <before python> <after python> <parquet> [rounds]"""
import json, statistics, subprocess, sys

ONE = r'''
import json, os, sys, time
import polars, pyarrow, wcol
path, job, threads = sys.argv[1], sys.argv[2], int(sys.argv[3])
JOBS = {
    "load": "SELECT UserID, EventTime, RegionID, ResolutionWidth FROM hits",
    "text": "SELECT URL, UserID FROM hits",
    "region": "SELECT UserID, EventTime, RegionID, ResolutionWidth FROM hits WHERE RegionID = 229",
    "group": "SELECT UserID, COUNT(*) AS n FROM hits GROUP BY UserID",
}
def run():
    if job == "polars":
        return polars.scan_parquet(path).select("UserID", "EventTime", "RegionID", "ResolutionWidth").collect(engine="streaming")
    return polars.DataFrame(wcol.query({"hits": path}, JOBS[job], threads=threads))
run()
out = []
for _ in range(3):
    c, t = time.process_time(), time.perf_counter()
    frame = run()
    out.append(((time.perf_counter() - t) * 1e3, (time.process_time() - c) * 1e3))
digest = None if job == "polars" else [frame.height] + [str(frame[c].hash(1).sum()) for c in frame.columns]
print(json.dumps([min(o[0] for o in out), min(o[1] for o in out), digest]))
'''
before, after, path = sys.argv[1:4]
rounds = int(sys.argv[4]) if len(sys.argv) > 4 else 5
def one(python, job, threads):
    ran = subprocess.run([python, "-c", ONE, path, job, str(threads)], capture_output=True, text=True)
    if ran.returncode:
        sys.exit(ran.stderr)
    return json.loads(ran.stdout)
print("| job | threads | before wall / CPU ms | after wall / CPU ms | wall change | CPU change |\n|---|--:|--:|--:|--:|--:|")
mid = lambda runs, at: statistics.median(run[at] for run in runs)
for job, threads in [("load", 1), ("load", 2), ("load", 4), ("text", 4), ("region", 4), ("group", 4)]:
    b, a = [], []
    for r in range(rounds):
        for which, runs in ([(before, b), (after, a)] if r % 2 == 0 else [(after, a), (before, b)]):
            runs.append(one(which, job, threads))
    if any(run[2] != b[0][2] for run in b + a):
        sys.exit(f"{job}: the answers differ")
    w, c = mid(a, 0) / mid(b, 0) - 1, mid(a, 1) / mid(b, 1) - 1
    print(f"| {job} | {threads} | {mid(b,0):.0f} / {mid(b,1):.0f} | {mid(a,0):.0f} / {mid(a,1):.0f} | {w:+.0%} | {c:+.0%} |", flush=True)
p = [one(after, "polars", 4) for _ in range(rounds)]
print(f"\nPolars streaming, load: {mid(p,0):.0f} / {mid(p,1):.0f} ms. All answers equal before and after.")
