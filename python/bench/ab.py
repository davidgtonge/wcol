"""Builds on one machine, alternating run by run: ab.py <parquet> <rounds> <python>..., the first the one the rest are compared with"""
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
path, rounds, builds = sys.argv[1], int(sys.argv[2]), sys.argv[3:]
def one(python, job, threads):
    ran = subprocess.run([python, "-c", ONE, path, job, str(threads)], capture_output=True, text=True)
    if ran.returncode:
        sys.exit(ran.stderr)
    return json.loads(ran.stdout)
names = [build.split("/")[-3] for build in builds]
print("| job | threads | " + " | ".join(names) + " |\n|---|--:|" + "--:|" * len(names))
mid = lambda runs, at: statistics.median(run[at] for run in runs)
for job, threads in [("load", 1), ("load", 2), ("load", 4), ("text", 4), ("region", 4), ("group", 4)]:
    runs = {build: [] for build in builds}
    for r in range(rounds):
        for build in builds[r % len(builds):] + builds[:r % len(builds)]:
            runs[build].append(one(build, job, threads))
    every = [run for of in runs.values() for run in of]
    if any(run[2] != every[0][2] for run in every):
        sys.exit(f"{job}: the answers differ")
    first = mid(runs[builds[0]], 0)
    cells = [f"{mid(of,0):.0f} / {mid(of,1):.0f} ({mid(of,0)/first-1:+.0%})" for of in runs.values()]
    print(f"| {job} | {threads} | " + " | ".join(cells) + " |", flush=True)
p = [one(builds[-1], "polars", 4) for _ in range(rounds)]
print(f"\nWall / CPU ms. Polars streaming, load: {mid(p,0):.0f} / {mid(p,1):.0f}. Every build's answers are equal.")
