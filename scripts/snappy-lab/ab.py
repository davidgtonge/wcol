"""A/B of two native_bench builds on full hits (experiment, not for merge): processes alternate
A, B, A, B, ..., each running one query `--runs RUNS` (footer read and planning outside the
timing), page cache warm. Writes one JSON line per query: each process's run times and CPU
times (ms), and whether both answers agree; prints the best and median run of each side.

Env: HITS, A, B (native_bench paths), WCOL_QUERIES (the queries' TSV), QUERIES
(comma-separated), ROUNDS (3), RUNS (5), THREADS (4), MEM_GIB (12), OUT.
"""
import json, os, statistics, subprocess

HITS, OUT = os.environ["HITS"], os.environ["OUT"]
THREADS = os.environ.get("THREADS", "4")
MEM = str(int(os.environ.get("MEM_GIB", "12")) * 2**30)
ROUNDS, RUNS = int(os.environ.get("ROUNDS", "3")), os.environ.get("RUNS", "5")
SIDES = {"A": os.environ["A"], "B": os.environ["B"]}

queries = dict(l.rstrip("\n").split("\t", 1) for l in open(os.environ["WCOL_QUERIES"]) if "\t" in l)
out = open(OUT, "a")
for name in os.environ["QUERIES"].split(","):
    sql = queries[name].strip().rstrip(";")
    rec = {"name": name, "A": [], "B": []}
    answers = {}
    for _ in range(ROUNDS):
        for side, binary in SIDES.items():
            args = [binary, HITS, "--runs", RUNS, "--nodes", THREADS, "--threads", THREADS, "--memory", MEM]
            p = subprocess.run(args, input=json.dumps({"name": name, "sql": sql}) + "\n", capture_output=True,
                               text=True, timeout=1800)
            lines = [l for l in p.stdout.split("\n") if l.startswith("{")]
            rep = json.loads(lines[-1]) if lines else {"status": "failed", "why": p.stderr[-300:]}
            answers.setdefault(side, json.dumps(rep.get("answer"), sort_keys=True))
            rec[side].append([{"ms": r.get("ms"), "cpu_ms": r.get("cpu_ms")} for r in rep.get("runs", [])]
                             or {"status": rep.get("status"), "why": rep.get("why")})
    rec["same_answer"] = answers.get("A") == answers.get("B")
    out.write(json.dumps(rec) + "\n")
    out.flush()
    ms = {s: [r["ms"] for proc in rec[s] if isinstance(proc, list) for r in proc] for s in SIDES}
    show = {s: (min(v), statistics.median(v)) if v else None for s, v in ms.items()}
    ratio = show["A"][1] / show["B"][1] if show["A"] and show["B"] else None
    print(name, show, "median A/B", ratio and round(ratio, 3), "same answer", rec["same_answer"], flush=True)
