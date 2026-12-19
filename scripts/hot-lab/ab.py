"""A/B of two native_bench builds, or of one under two environments (experiment, not for
merge): processes alternate A, B, A, B, ..., each running a query `--cold --runs RUNS`, so
each process's first run reads and parses the footer and every run plans. Page cache warm.
Writes one JSON line per query: each process's runs (ms, footer_ms, plan_ms, user/sys, faults).

Env: HITS, A, B (native_bench paths), A_ENV, B_ENV (JSON objects of extra environment),
WCOL_QUERIES, QUERIES (comma-separated), ROUNDS (3), RUNS (5), OUT.
"""
import json, os, subprocess

HITS, OUT = os.environ["HITS"], os.environ["OUT"]
THREADS = os.environ.get("THREADS", "4")
MEM = str(int(os.environ.get("MEM_GIB", "12")) * 2**30)
ROUNDS, RUNS = int(os.environ.get("ROUNDS", "3")), os.environ.get("RUNS", "5")
SIDES = {k: (os.environ[k], json.loads(os.environ.get(f"{k}_ENV", "{}"))) for k in ("A", "B")}

wq = dict(l.rstrip("\n").split("\t", 1) for l in open(os.environ["WCOL_QUERIES"]) if "\t" in l)
out = open(OUT, "a")
for name in os.environ["QUERIES"].split(","):
    sql = wq[name].strip().rstrip(";")
    rec = {"name": name, "A": [], "B": []}
    answers = {}
    for _ in range(ROUNDS):
        for side, (binary, extra) in SIDES.items():
            args = [binary, HITS, "--cold", "--runs", RUNS, "--nodes", THREADS, "--threads", THREADS, "--memory", MEM]
            p = subprocess.run(args, input=json.dumps({"name": name, "sql": sql}) + "\n", capture_output=True,
                               text=True, timeout=900, env={**os.environ, **extra})
            line = [l for l in p.stdout.split("\n") if l.startswith("{")]
            rep = json.loads(line[-1]) if line else {"status": "failed", "why": p.stderr[-300:]}
            answers.setdefault(side, json.dumps(rep.pop("answer", None), sort_keys=True))
            rec[side].append([{k: r.get(k) for k in ("ms", "footer_ms", "plan_ms", "rusage")} for r in rep.get("runs", [])]
                             or rep)
    rec["same_answer"] = answers.get("A") == answers.get("B")
    out.write(json.dumps(rec) + "\n")
    out.flush()
    best = lambda side, key: min((r[key] for proc in rec[side] if isinstance(proc, list) for r in proc[1:]), default=None)
    print(name, {s: (best(s, "ms"), best(s, "plan_ms")) for s in ("A", "B")}, rec["same_answer"], flush=True)
