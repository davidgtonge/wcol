"""LAB, never merged. window_ab.py BINS HITS: each window query on main's build and the branch's, in turn."""
import hashlib, json, os, resource, statistics, subprocess, sys, time
bins, hits = sys.argv[1:3]
here = os.path.dirname(os.path.abspath(__file__))
sql = {q["id"]: q["sql"] for q in json.load(open(f"{here}/windows.json"))}
types = "EventDate=DATE,EventTime=TIMESTAMP_S,ClientEventTime=TIMESTAMP_S,LocalEventTime=TIMESTAMP_S"
plans = [
    (3, 8192, 3, ["aac9_q035", "da7c_q001", "da7c_q047", "aac9_q040"]),
    (4, 12288, 2, ["aac9_q035", "da7c_q047"]),
    (3, 800, 2, ["da7c_q001", "da7c_q047", "aac9_q040"]),
]
lines = ["| Threads | MiB | Query | main s | branch s | ratio | main CPU s | branch CPU s | same rows |", "| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |"]


def cpu():
    used = resource.getrusage(resource.RUSAGE_CHILDREN)
    return used.ru_utime + used.ru_stime


def run(build, query, threads, mib):
    before, start = cpu(), time.time()
    ran = subprocess.run([f"{bins}/{build}", hits, sql[query], "--threads", str(threads), "--memory", str(mib << 20), "--types", types, "--row-cap", "0"], capture_output=True, timeout=900)
    wall = time.time() - start
    if ran.returncode:
        print(build, query, "FAILED", ran.stderr[-300:], flush=True)
    return wall, cpu() - before, hashlib.sha256(b"\n".join(sorted(ran.stdout.splitlines()))).hexdigest()[:12] if ran.returncode == 0 else "failed"


for threads, mib, rounds, queries in plans:
    for query in queries:
        got = {"main": [], "branch": []}
        for at in range(rounds):
            for build in (("main", "branch") if at % 2 == 0 else ("branch", "main")):
                got[build].append(run(build, query, threads, mib))
        wall, used = ({b: statistics.median(r[n] for r in rs) for b, rs in got.items()} for n in (0, 1))
        rows = {r[2] for rs in got.values() for r in rs}
        print(threads, mib, query, {b: [(round(r[0], 1), round(r[1], 1), r[2]) for r in rs] for b, rs in got.items()}, flush=True)
        lines.append(f"| {threads} | {mib} | {query} | {wall['main']:.1f} | {wall['branch']:.1f} | {wall['branch'] / wall['main']:.2f} | {used['main']:.1f} | {used['branch']:.1f} | {'yes' if len(rows) == 1 and 'failed' not in rows else rows} |")
print("\n".join(lines))
with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
    out.write("\n".join(lines) + "\n")
