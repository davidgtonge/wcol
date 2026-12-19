"""Hot-run lab (experiment, not for merge): ClickBench's protocol for ClickHouse (a server, as
clickhouse-parquet), DuckDB (a CLI process per try, as duckdb-parquet) and WCOL, on one runner,
interleaved by query. Before each query's first try the page cache is dropped (and the
ClickHouse server restarted), as ClickBench does. Writes one JSON line per query.

WCOL runs through native_bench twice over:
- **one process for the three tries, a server's view.** Its counted run (untimed, counting
  every allocation) is try 1, from a cold page cache; its two timed runs are tries 2 and 3, each
  taking the footer from the process's cache and planning.
- **a process per try, for tries 2 and 3.** With `--footer-cache 0` its one timed run reads and
  parses the footer and plans, as a fresh process would, after the process's own counted run.

Env: HITS, NB (native_bench), CH (dir with ./clickhouse, config.yaml, queries.sql), DUCK_DIR
(dir with hits.db and queries.sql), DUCKDB (CLI), WCOL_QUERIES (tsv), OUT (jsonl), ONLY (Q names,
comma-separated), THREADS, MEM_GIB.
"""
import json, os, re, subprocess, time

HITS = os.environ["HITS"]
OUT = os.environ["OUT"]
CH = os.environ["CH"]
DUCK_DIR = os.environ["DUCK_DIR"]
DUCKDB = os.environ.get("DUCKDB", "duckdb")
NB = os.environ["NB"]
THREADS = os.environ.get("THREADS", "4")
MEM = str(int(os.environ.get("MEM_GIB", "12")) * 2**30)
ONLY = set(filter(None, os.environ.get("ONLY", "").split(",")))
TIMEOUT = 900


def drop_caches():
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True, check=True)


def run(cmd, stdin="", cwd=None, timeout=TIMEOUT):
    t = time.perf_counter()
    try:
        p = subprocess.run(cmd, input=stdin, capture_output=True, text=True, cwd=cwd, timeout=timeout)
        return p.returncode, p.stdout, p.stderr, time.perf_counter() - t
    except subprocess.TimeoutExpired:
        return 124, "", "timeout", time.perf_counter() - t


# ---- ClickHouse server, as ClickBench's clickhouse-parquet entry runs it.
def ch(*args, **kw):
    return run(["./clickhouse", *args], cwd=CH, **kw)


def ch_alive():
    return ch("client", "--query", "SELECT 1", timeout=10)[0] == 0


def ch_stop():
    pid_file = os.path.join(CH, "server-data/clickhouse.pid")
    if os.path.exists(pid_file):
        pid = int(open(pid_file).read().strip() or 0)
        subprocess.run(["kill", str(pid)], capture_output=True)
        for _ in range(120):
            if subprocess.run(["kill", "-0", str(pid)], capture_output=True).returncode != 0:
                break
            time.sleep(0.5)
        else:
            subprocess.run(["kill", "-9", str(pid)], capture_output=True)
        if os.path.exists(pid_file):
            os.remove(pid_file)
    for _ in range(120):
        if not ch_alive():
            break
        time.sleep(0.5)


def ch_restart():
    ch_stop()
    drop_caches()
    subprocess.run("setsid nohup ./clickhouse server --config-file=config.yaml --pid-file=server-data/clickhouse.pid "
                   "> server-data/stdout.log 2>&1 < /dev/null &", shell=True, cwd=CH)
    for _ in range(600):
        if ch_alive():
            return
        time.sleep(0.2)
    raise RuntimeError("clickhouse did not start")


def ch_try(sql):
    code, out, err, wall = ch("client", "--time", "--format=Pretty", stdin=sql)
    last = err.strip().split("\n")[-1] if err.strip() else ""
    try:
        return (float(last) if code == 0 else None), wall, (None if code == 0 else err[-300:])
    except ValueError:
        return None, wall, err[-300:]


def clickhouse(sql):
    ch_restart()
    tries = [ch_try(sql) for _ in range(3)]
    ch_stop()  # the other engines get the machine to themselves
    return {"tries": [t for t, _, _ in tries], "wall": [w for _, w, _ in tries], "errors": [e for _, _, e in tries if e][:2]}


# ---- DuckDB, a process per try, as ClickBench's duckdb-parquet entry runs it.
def duck_try(sql):
    code, out, err, wall = run([DUCKDB, "-no-agent", "hits.db", "-c", "SET parquet_metadata_cache=true",
                                "-c", ".timer on", "-c", sql], cwd=DUCK_DIR)
    times = re.findall(r"Run Time \(s\): real ([\d.]+)", out)
    return (float(times[-1]) if code == 0 and times else None), wall, (None if code == 0 else (err or out)[-300:])


def duckdb(sql):
    drop_caches()
    tries = [duck_try(sql) for _ in range(3)]
    return {"tries": [t for t, _, _ in tries], "wall": [w for _, w, _ in tries], "errors": [e for _, _, e in tries if e][:2]}


# ---- WCOL: one process for three tries (a server's), then two processes of one try each.
def nb_process(name, sql, runs, flags=()):
    args = [NB, HITS, "--runs", str(runs), "--nodes", THREADS, "--threads", THREADS, "--memory", MEM, *flags]
    code, out, err, wall = run(args, stdin=json.dumps({"name": name, "sql": sql}) + "\n")
    lines = [l for l in out.split("\n") if l.startswith("{")]
    report = json.loads(lines[-1]) if lines else {"status": "failed", "why": err[-300:]}
    report.pop("answer", None)
    report["process_wall_ms"] = wall * 1000
    report["exit"] = code
    return report


def wcol(name, sql):
    drop_caches()
    server = nb_process(name, sql, 2)
    per_try = [nb_process(name, sql, 1, ["--footer-cache", "0"]) for _ in range(2)]
    return {"server": server, "per_try": per_try}


def main():
    wq = dict(l.rstrip("\n").split("\t", 1) for l in open(os.environ["WCOL_QUERIES"]) if "\t" in l)
    chq = open(os.path.join(CH, "queries.sql")).read().strip().split("\n")
    dq = open(os.path.join(DUCK_DIR, "queries.sql")).read().strip().split("\n")
    out = open(OUT, "a")
    for i in range(43):
        name = f"Q{i}"
        if ONLY and name not in ONLY:
            continue
        line = {
            "name": name,
            "clickhouse": clickhouse(chq[i]),
            "duckdb": duckdb(dq[i]),
            "wcol": wcol(name, wq[name].strip().rstrip(";")),
        }
        out.write(json.dumps(line) + "\n")
        out.flush()
        ms = lambda report: [r.get("ms") for r in report.get("runs", [])] or report.get("why", report.get("status"))
        brief = {"clickhouse": line["clickhouse"]["tries"], "duckdb": line["duckdb"]["tries"],
                 "wcol": ms(line["wcol"]["server"]), "wcol_per_try": [ms(p) for p in line["wcol"]["per_try"]]}
        print(name, json.dumps(brief), flush=True)


if __name__ == "__main__":
    main()
