"""LAB, never merged. tpch.py DIR DUCKDB RUNS NAME=WCOL...: TPC-H's 22 queries over DIR's Parquet files.

Each program has 4 threads and 12 GiB, and its time is a whole process's. The programs take turns,
run by run. The median run counts. Every answer is compared with DuckDB's, which is not timed.
"""
import json, math, os, statistics, subprocess, sys, time

folder, duckdb, runs = sys.argv[1], sys.argv[2], int(sys.argv[3])
wcol = dict(one.split("=", 1) for one in sys.argv[4:])
TABLES = "lineitem orders customer part partsupp supplier nation region".split()
THREADS, BYTES = 4, 12 << 30
queries = [line.strip().rstrip(";") for line in open(f"{folder}/tpch_queries.sql") if line.strip()]
assert len(queries) == 22
VIEWS = "".join(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{folder}/{t}.parquet');\n" for t in TABLES)
SOURCES = [x for t in TABLES for x in ("--source", f"{t}={folder}/{t}.parquet")]


def near(a, b):
    try:
        return a == b or abs(float(a) - float(b)) <= 1e-9 * max(1, abs(float(a)))
    except (TypeError, ValueError):
        return str(a).removesuffix(" 00:00:00") == str(b).removesuffix(" 00:00:00")


def same(a, b):
    return len(a) == len(b) and all(len(x) == len(y) and all(map(near, x, y)) for x, y in zip(a, b))


def duck(sql):
    script = f"SET memory_limit='12GiB'; SET threads={THREADS};\n{VIEWS}.mode json\n.once {folder}/answer.json\n{sql};\n"
    ran = subprocess.run([duckdb], input=script, capture_output=True, text=True, timeout=900)
    if ran.returncode:
        raise SystemExit(f"duckdb: {ran.returncode}: {(ran.stderr or ran.stdout)[-400:]}")
    text = open(f"{folder}/answer.json").read().strip()
    return [list(row.values()) for row in json.loads(text or "[]")]


def ours(program, sql):
    began = time.perf_counter()
    ran = subprocess.run([program, *SOURCES, "--threads", str(THREADS), "--memory", str(BYTES), "--row-cap", "0", sql], capture_output=True, text=True, timeout=900)
    ms = (time.perf_counter() - began) * 1000
    return (ms, json.loads(ran.stdout)["rows"]) if ran.returncode == 0 else (None, f"exit {ran.returncode}: {ran.stderr.strip()[-160:]}")


total, bad = {n: 0.0 for n in wcol}, []
name = os.path.basename(folder.rstrip("/"))
print(f"ROW,{name},query," + ",".join(f"{n}_ms,{n}_answer" for n in wcol), flush=True)
for q, sql in enumerate(queries, 1):
    want, times, verdicts = duck(sql), {n: [] for n in wcol}, {n: set() for n in wcol}
    for _ in range(runs):
        for n, program in wcol.items():
            ms, rows = ours(program, sql)
            verdict = "failed" if ms is None else "match" if same(want, rows) else "set" if same(sorted(want, key=str), sorted(rows, key=str)) else "differs"
            verdicts[n].add(verdict)
            times[n].append(ms or math.nan)
            if verdict != "match":
                bad.append(f"{n} Q{q} {verdict} {str(rows)[:200]}")
    cells = [f"Q{q}"]
    for n in wcol:
        ms = statistics.median(times[n]); total[n] += ms
        cells += [f"{ms:.1f}", "+".join(sorted(verdicts[n]))]
    print(f"ROW,{name}," + ",".join(cells), flush=True)
print(f"RESULT {name}: totals " + ", ".join(f"{n} {ms / 1000:.2f} s" for n, ms in total.items()))
print("RESULT not the same:", bad or "none")
