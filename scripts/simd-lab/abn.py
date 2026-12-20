"""A/B/C/... of native_bench builds on full hits (experiment, not for merge). For each query, each
round runs every build once, in a rotated order, each process running the query `--runs RUNS`
(footer read and planning outside the timing), page cache warm. Writes one JSON line per query:
each process's run times and CPU times (ms), and whether every build's answer is the same; prints
each build's best and median run, and its median against the first build's.

Env: HITS, SIDES ("label=path,label=path,..."; the first is the baseline), WCOL_QUERIES (the
queries' TSV), QUERIES (comma-separated; default the 43 ClickBench queries), ROUNDS (3), RUNS (3),
THREADS (4), MEM_GIB (12), OUT.
"""
import json, os, shutil, statistics, subprocess

HITS, OUT = os.environ["HITS"], os.environ["OUT"]
THREADS = os.environ.get("THREADS", "4")
MEM = str(int(os.environ.get("MEM_GIB", "12")) * 2**30)
ROUNDS, RUNS = int(os.environ.get("ROUNDS", "3")), os.environ.get("RUNS", "3")
SIDES = dict(s.split("=", 1) for s in os.environ["SIDES"].split(","))
LABELS = list(SIDES)
SPILL = os.environ.get("TMPDIR", "/tmp")

queries = dict(l.rstrip("\n").split("\t", 1) for l in open(os.environ["WCOL_QUERIES"]) if "\t" in l)
names = os.environ.get("QUERIES") or ",".join(f"Q{k}" for k in range(43))
out = open(OUT, "a")
for name in names.split(","):
    sql = queries[name].strip().rstrip(";")
    rec = {"name": name, **{s: [] for s in LABELS}}
    answers = {}
    for r in range(ROUNDS):
        for side in LABELS[r % len(LABELS):] + LABELS[: r % len(LABELS)]:
            args = [SIDES[side], HITS, "--runs", RUNS, "--nodes", THREADS, "--threads", THREADS, "--memory", MEM]
            p = subprocess.run(args, input=json.dumps({"name": name, "sql": sql}) + "\n", capture_output=True,
                               text=True, timeout=1800)
            for entry in os.listdir(SPILL):
                shutil.rmtree(os.path.join(SPILL, entry), ignore_errors=True)
            lines = [l for l in p.stdout.split("\n") if l.startswith("{")]
            rep = json.loads(lines[-1]) if lines else {"status": "failed", "why": p.stderr[-300:]}
            answers.setdefault(side, json.dumps(rep.get("answer"), sort_keys=True))
            rec[side].append([{"ms": x.get("ms"), "cpu_ms": x.get("cpu_ms")} for x in rep.get("runs", [])]
                             or {"status": rep.get("status"), "why": rep.get("why")})
    rec["same_answer"] = len(set(answers.values())) == 1
    out.write(json.dumps(rec) + "\n")
    out.flush()
    ms = {s: [x["ms"] for proc in rec[s] if isinstance(proc, list) for x in proc] for s in LABELS}
    med = {s: statistics.median(v) if v else None for s, v in ms.items()}
    base = med[LABELS[0]]
    show = " ".join(f"{s} {min(ms[s]):.0f}/{med[s]:.0f}" + (f" ({base / med[s]:.3f}x)" if base and med[s] else "")
                    for s in LABELS if ms[s])
    print(name, show, "same answer", rec["same_answer"], flush=True)
