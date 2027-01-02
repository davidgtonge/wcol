"""LAB, never merged. tpch.py DIR DUCKDB RUNS NAME=WCOL...: TPC-H's 22 queries over DIR's Parquet files.

Each engine has 4 threads and 12 GiB. DuckDB runs a query RUNS times in one process, with its
Parquet footers kept, and its time is its own timer's, without its start. WCOL runs as a new
process each time, and its time is the whole process's. The engines take turns, query by query, in
an order that moves on by one. The fastest run counts. Every answer is compared with DuckDB's.
"""
import atexit, http.client, json, math, os, re, subprocess, sys, time

folder, duckdb, runs = sys.argv[1], sys.argv[2], int(sys.argv[3])
wcol = dict(one.split("=", 1) for one in sys.argv[4:])
TABLES = "lineitem orders customer part partsupp supplier nation region".split()
GIB = int(os.environ.get("LAB_GIB", "12"))
THREADS, BYTES = 4, GIB << 30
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
    script = f"SET memory_limit='{GIB}GiB'; SET threads={THREADS}; SET parquet_metadata_cache=true;\n{VIEWS}.mode json\n.once {folder}/answer.json\n{sql};\n.timer on\n" + f".output /dev/null\n{sql};\n" * runs
    ran = subprocess.run([duckdb], input=script, capture_output=True, text=True, timeout=900)
    times = [float(t) * 1000 for t in re.findall(r"real (\d+\.\d+)", ran.stdout + ran.stderr)]
    if ran.returncode or len(times) != runs:
        raise SystemExit(f"duckdb: {ran.returncode}, {len(times)} times: {(ran.stderr or ran.stdout)[-400:]}")
    text = open(f"{folder}/answer.json").read().strip()
    return min(times), [list(row.values()) for row in json.loads(text or "[]")]


def duck_process(sql):
    """DuckDB as WCOL is run: a new process for each query, its start and its views counted."""
    best = math.inf
    for _ in range(runs):
        began = time.perf_counter()
        subprocess.run([duckdb, "-json", "-c", f"SET memory_limit='{GIB}GiB'; SET threads={THREADS}; {VIEWS}{sql};"], capture_output=True, text=True, timeout=900, check=True)
        best = min(best, (time.perf_counter() - began) * 1000)
    return best, None


SERVER = []


def served(program, sql):
    """WCOL as DuckDB is run: wcol-server stays open, a query runs once untimed, then RUNS times."""
    if not SERVER:
        args = [program, *SOURCES, "--listen", "127.0.0.1:8099", "--at-once", "1", "--heavy", str(1 << 50), "--threads", str(THREADS), "--memory", str(BYTES), "--row-cap", "0", "--time-limit", "900"]
        SERVER.append(subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=open("server.err", "w")))
        atexit.register(SERVER[0].terminate)
        for _ in range(100):
            time.sleep(0.1)
            try:
                http.client.HTTPConnection("127.0.0.1", 8099, timeout=5).connect(); break
            except OSError:
                pass
    to, best, rows = http.client.HTTPConnection("127.0.0.1", 8099, timeout=900), math.inf, None
    for at in range(runs + 1):
        began = time.perf_counter()
        to.request("POST", "/query", sql.encode()); got = to.getresponse(); body = got.read()
        if got.status != 200:
            return None, f"status {got.status}: {body[:160]}"
        if at:
            best = min(best, (time.perf_counter() - began) * 1000)
    return best, json.loads(body)["rows"]


NODE = []


def in_node(script, sql):
    """WCOL inside Node.js as DuckDB is run: one connection stays open, as `served`."""
    if not NODE:
        NODE.append(subprocess.Popen(["node", script, folder, str(THREADS), str(BYTES)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
        atexit.register(NODE[0].terminate)
    NODE[0].stdin.write(json.dumps({"sql": sql, "runs": runs}) + "\n"); NODE[0].stdin.flush()
    got = json.loads(NODE[0].stdout.readline())
    return (None, got["failed"]) if "failed" in got else (got["ms"], got["rows"])


def ours(program, sql):
    if program == "duckdb":
        return duck_process(sql)
    if program.endswith("node.mjs"):
        return in_node(program, sql)
    if program.endswith("server"):
        return served(program, sql)
    best, rows = math.inf, None
    for _ in range(runs):
        began = time.perf_counter()
        ran = subprocess.run([program, *SOURCES, "--threads", str(THREADS), "--memory", str(BYTES), "--row-cap", "0", sql], capture_output=True, text=True, timeout=900)
        best = min(best, (time.perf_counter() - began) * 1000)
        if ran.returncode:
            return None, f"exit {ran.returncode}: {ran.stderr.strip()[-160:]}"
        rows = json.loads(ran.stdout)["rows"]
    return best, rows


total, ratios, bad = {"duckdb": 0.0} | {n: 0.0 for n in wcol}, {n: [] for n in wcol}, []
name = os.path.basename(folder.rstrip("/"))
print(f"ROW,{name},query,duckdb_ms," + ",".join(f"{n}_ms,{n}_answer" for n in wcol), flush=True)
for q, sql in enumerate(queries, 1):
    engines = ["duckdb", *wcol]; engines = engines[q % len(engines):] + engines[: q % len(engines)]
    got = {e: duck(sql) if e == "duckdb" else ours(wcol[e], sql) for e in engines}
    ms, want = got["duckdb"]; total["duckdb"] += ms; cells = [f"Q{q}", f"{ms:.1f}"]
    for n in wcol:
        mine, rows = got[n]
        rows = want if wcol[n] == "duckdb" else rows
        verdict = "failed" if mine is None else "match" if same(want, rows) else "set" if same(sorted(want, key=str), sorted(rows, key=str)) else "differs"
        if verdict != "match":
            bad.append(f"{n} Q{q} {verdict} {rows if mine is None else str(rows[:1])[:120] + ' / ' + str(want[:1])[:120]}")
        if mine is not None:
            total[n] += mine; ratios[n].append((mine + 10) / (ms + 10))
        cells += [f"{mine:.1f}" if mine is not None else "", verdict]
    print(f"ROW,{name}," + ",".join(cells), flush=True)
for n in wcol:
    r = ratios[n]
    print(f"RESULT {name}: {n} over duckdb, geometric mean {math.exp(sum(map(math.log, r)) / len(r)):.3f} of {len(r)}, faster on {sum(x < 1 for x in r)}; totals {n} {total[n] / 1000:.2f} s, duckdb {total['duckdb'] / 1000:.2f} s")
print("RESULT not the same:", bad or "none")
