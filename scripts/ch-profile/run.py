"""ClickHouse against WCOL and DuckDB, hot, under perf (experiment, not for merge).

ClickHouse runs as ClickBench's clickhouse-parquet entry does (one server, File(Parquet), default
settings); WCOL as CI's bench runs it (native_bench, 4 threads, 4 nodes, 12 GiB); DuckDB as
ClickBench's duckdb-parquet entry. Engines run one after another, never at once.

Per query and engine:
- perf stat, two event sets: core (cycles, instructions, branch misses) and memory (cache and
  TLB misses). ClickHouse is counted system-wide (`-a`) around one client call, its server
  already warm; WCOL and DuckDB per process, as the difference of a process that runs the query
  once and one that runs it three times, so start-up, footer and planning cancel.
- perf record (no call graphs: WCOL has no frame pointers), samples by function: a compact table of sample counts by DSO and symbol and, for
  WCOL, the innermost inlined function and source file (addr2line on the line tables).
- ClickHouse's own: query_log (read rows, ProfileEvents), processors_profile_log (time by
  processor), trace_log (its CPU profiler, folded stacks), EXPLAIN PIPELINE and actions.
Then Q17: ClickHouse's ten groups, and their exact counts from full scans in both ClickHouse
(its GROUP BY top-k off) and DuckDB.

Env: HITS, NB, CH, DUCK_DIR, DUCKDB, WCOL_QUERIES, OUT (dir), QUERIES, optional NB_BASE (a
second native_bench, profiled the same way under the name "wcol_base"), ENGINES, WCOL_PRELOADS.
"""
import collections, json, os, re, subprocess, sys, time

# Absolute: perf stat writes its counts here from ClickHouse and DuckDB working directories too.
HITS, OUT = os.environ["HITS"], os.path.abspath(os.environ["OUT"])
NB, NB_BASE = os.environ.get("NB"), os.environ.get("NB_BASE")
CH, DUCK_DIR, DUCKDB = os.environ.get("CH"), os.environ.get("DUCK_DIR"), os.environ.get("DUCKDB")
QUERIES = os.environ["QUERIES"].split(",")
ENGINES = set(os.environ.get("ENGINES", "clickhouse,wcol,duckdb,q17").split(","))
# The branch's native_bench again under each allocator preloaded in place of glibc's malloc:
# "name=path,..." (WCOL_PRELOADS).
PRELOADS = [tuple(p.split("=", 1)) for p in os.environ.get("WCOL_PRELOADS", "").split(",") if "=" in p]
THREADS, MEM = "4", str(12 * 2**30)
ROWS = 99_997_497
CORE = "cycles,instructions,cycles:u,instructions:u,branch-misses,task-clock,page-faults,context-switches"
MEMORY = "cache-references,cache-misses,L1-dcache-loads,L1-dcache-load-misses,dTLB-loads,dTLB-load-misses,LLC-loads,LLC-load-misses"
FREQ = "499"

os.makedirs(OUT, exist_ok=True)
log = open(os.path.join(OUT, "results.jsonl"), "a")


def emit(record):
    log.write(json.dumps(record) + "\n")
    log.flush()
    print(json.dumps(record)[:400], flush=True)


def run(cmd, stdin="", cwd=None, timeout=1800, env=None):
    t = time.perf_counter()
    try:
        p = subprocess.run(cmd, input=stdin, capture_output=True, text=True, cwd=cwd, timeout=timeout, env=env)
        return p.returncode, p.stdout, p.stderr, time.perf_counter() - t
    except subprocess.TimeoutExpired:
        return 124, "", "timeout", time.perf_counter() - t


def parse_stat(path):
    """perf stat -x, output: {event: value}; unsupported events are left out."""
    counts = {}
    for line in open(path):
        parts = line.strip().split(",")
        if len(parts) < 3 or line.startswith("#"):
            continue
        try:
            counts[parts[2]] = float(parts[0])
        except ValueError:
            pass
    return counts


def stat(tag, events, cmd, system_wide=False, **kw):
    path = os.path.join(OUT, f"stat-{tag}.csv")
    perf = ["perf", "stat", "-x,", "-o", path, "-e", events] + (["-a"] if system_wide else []) + ["--"]
    code, out, err, wall = run(perf + cmd, **kw)
    return (parse_stat(path) if os.path.exists(path) else {}), code, out, err, wall


def record(tag, cmd, system_wide=False, **kw):
    data = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), f"{tag}.data")
    perf = ["perf", "record", "-F", FREQ, "-o", data] + (["-a"] if system_wide else []) + ["--"]
    code, out, err, wall = run(perf + cmd, **kw)
    return data, code, out, err, wall


# ---- perf samples, folded to a table.
MMAP = re.compile(r"PERF_RECORD_MMAP2?\s+(\d+)/\d+:\s+\[0x([0-9a-f]+)\(0x([0-9a-f]+)\)\s+@\s+(0x[0-9a-f]+|\d+)[^\]]*\]:\s+\S+\s+(\S+)")
SAMPLE = re.compile(r"^\s*(\d+)/(\d+)\s+([0-9a-f]+)\s+(.*?)\s+\(([^()]*)\)\s*$")


def load_segments(binary):
    segs = []
    _, out, _, _ = run(["readelf", "-lW", binary])
    for line in out.split("\n"):
        f = line.split()
        if f[:1] == ["LOAD"]:
            off, vaddr, filesz = int(f[1], 16), int(f[2], 16), int(f[4], 16)
            segs.append((off, vaddr, filesz))
    return segs


def addr2line(binary, addrs):
    """{vaddr: (innermost function, innermost file)} from the binary's line tables."""
    if not addrs:
        return {}
    p = subprocess.run(["addr2line", "-e", binary, "-a", "-f", "-i", "-C"], input="\n".join(hex(a) for a in addrs) + "\n",
                       capture_output=True, text=True)
    found, cur, lines = {}, None, []
    for line in p.stdout.split("\n") + ["0xend"]:
        if line.startswith("0x"):
            if cur is not None:
                fn = lines[0] if lines else "??"
                fl = lines[1].rsplit(":", 1)[0] if len(lines) > 1 else "??"
                found[cur] = (fn, fl)
            cur, lines = (int(line, 16) if line != "0xend" else None), []
        elif line:
            lines.append(line)
    return found


def fold_samples(data, tag, pid=None, binary=None):
    """Sample counts by (dso, symbol, innermost function, innermost file), written as a TSV."""
    p = subprocess.Popen(["perf", "script", "-i", data, "-G", "--show-mmap-events", "-F", "pid,tid,ip,sym,dso"],
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace")
    maps, samples = collections.defaultdict(list), collections.Counter()
    base = os.path.basename(binary) if binary else None
    head = open(os.path.join(OUT, f"script-head-{tag}.txt"), "w")
    for i, line in enumerate(p.stdout):
        if i < 60 or (i < 2000 and "MMAP" in line and base and base in line):
            head.write(line)
        m = MMAP.search(line)
        if m:
            if base and m.group(5).endswith("/" + base):
                maps[int(m.group(1))].append((int(m.group(2), 16), int(m.group(3), 16), int(m.group(4), 0)))
            continue
        m = SAMPLE.match(line)
        if not m:
            continue
        spid, ip, sym, dso = int(m.group(1)), int(m.group(3), 16), m.group(4), m.group(5)
        if pid is not None and spid != pid:
            continue
        samples[(spid, ip, sym, dso)] += 1
    p.wait()
    head.close()
    segs = load_segments(binary) if binary else []
    vaddr_of = {}
    for (spid, ip, sym, dso) in samples:
        if base and dso.endswith("/" + base):
            for start, length, pgoff in maps.get(spid, []):
                if start <= ip < start + length:
                    off = ip - start + pgoff
                    for soff, svaddr, size in segs:
                        if soff <= off < soff + size:
                            vaddr_of[ip] = off - soff + svaddr
                    break
    lines = addr2line(binary, sorted(set(vaddr_of.values()))) if binary else {}
    table = collections.Counter()
    for (spid, ip, sym, dso), n in samples.items():
        fn, fl = lines.get(vaddr_of.get(ip), ("", ""))
        table[(os.path.basename(dso), sym, fn, fl)] += n
    path = os.path.join(OUT, f"samples-{tag}.tsv")
    with open(path, "w") as f:
        for (dso, sym, fn, fl), n in table.most_common():
            f.write(f"{n}\t{dso}\t{sym[:300]}\t{fn[:300]}\t{fl}\n")
    os.remove(data)
    return sum(table.values())


# ---- ClickHouse server.
def ch(*args, **kw):
    return run(["./clickhouse", *args], cwd=CH, **kw)


def ch_pid():
    return int(open(os.path.join(CH, "server-data/clickhouse.pid")).read().strip())


def ch_start():
    if subprocess.run(["./clickhouse", "client", "--query", "SELECT 1"], cwd=CH, capture_output=True).returncode == 0:
        return
    subprocess.run("setsid nohup ./clickhouse server --config-file=config.yaml --pid-file=server-data/clickhouse.pid "
                   "> server-data/stdout.log 2>&1 < /dev/null &", shell=True, cwd=CH)
    for _ in range(600):
        if ch("client", "--query", "SELECT 1", timeout=10)[0] == 0:
            return
        time.sleep(0.2)
    raise RuntimeError("clickhouse did not start")


def ch_stop():
    pid = ch_pid()
    subprocess.run(["kill", str(pid)])
    for _ in range(240):
        if subprocess.run(["kill", "-0", str(pid)], capture_output=True).returncode != 0:
            return
        time.sleep(0.5)
    subprocess.run(["kill", "-9", str(pid)])


def client(qid, settings=(), fmt="TSV"):
    return ["./clickhouse", "client", "--time", f"--format={fmt}", f"--query_id={qid}", *settings]


def ch_time(err):
    try:
        return float(err.strip().split("\n")[-1])
    except (ValueError, IndexError):
        return None


def ch_json(sql):
    code, out, err, _ = ch("client", "--format=JSONEachRow", stdin=sql)
    return [json.loads(l) for l in out.split("\n") if l.strip()] if code == 0 else [{"error": err[-500:]}]


def clickhouse(name, sql, settings=()):
    rec = {"engine": "clickhouse", "name": name, "settings": list(settings)}
    stamp = f"{name}-{int(time.time() * 1000)}"
    for i in range(2):  # warm: page cache, metadata and condition caches, thread pools
        ch("client", "--format=Null", f"--query_id={stamp}-warm{i}", *settings, stdin=sql)
    tries = []
    for i in range(3):
        code, out, err, wall = run(client(f"{stamp}-try{i}", settings), stdin=sql, cwd=CH)
        tries.append(ch_time(err) if code == 0 else None)
        if code:
            rec["error"] = err[-500:]
    rec["tries"] = tries
    rec["hot"] = min([t for t in tries[1:] if t is not None], default=None)
    rec["core"], _, _, err, rec["core_wall"] = stat(f"{name}-ch-core", CORE, client(f"{stamp}-core", settings), True, stdin=sql, cwd=CH)
    rec["memory"], *_ = stat(f"{name}-ch-memory", MEMORY, client(f"{stamp}-memory", settings), True, stdin=sql, cwd=CH)
    data, *_ = record(f"{name}-ch", client(f"{stamp}-record", settings), True, stdin=sql, cwd=CH)
    rec["samples"] = fold_samples(data, f"{name}-ch", pid=ch_pid())
    trace = [*settings, "--query_profiler_cpu_time_period_ns=4000000", "--query_profiler_real_time_period_ns=0",
             "--metrics_perf_events_enabled=1", "--log_processors_profiles=1"]
    code, _, err, _ = run(client(f"{stamp}-trace", trace), stdin=sql, cwd=CH)
    rec["trace_time"] = ch_time(err)
    ch("client", "--query", "SYSTEM FLUSH LOGS")
    rec["query_log"] = ch_json(
        "SELECT query_id, query_duration_ms, read_rows, read_bytes, result_rows, memory_usage, ProfileEvents "
        f"FROM system.query_log WHERE type = 'QueryFinish' AND query_id LIKE '{stamp}-%' ORDER BY event_time_microseconds")
    rec["processors"] = ch_json(
        "SELECT name, count() AS n, sum(elapsed_us) AS elapsed_us, sum(input_wait_elapsed_us) AS input_wait_us, "
        "sum(output_wait_elapsed_us) AS output_wait_us, sum(input_rows) AS input_rows, sum(output_rows) AS output_rows "
        f"FROM system.processors_profile_log WHERE query_id = '{stamp}-trace' GROUP BY name ORDER BY elapsed_us DESC")
    stacks = ch_json(
        "SELECT count() AS c, arrayStringConcat(arrayMap(x -> substring(demangle(addressToSymbol(x)), 1, 200), "
        "arrayReverse(trace)), ';') AS s FROM system.trace_log "
        f"WHERE query_id = '{stamp}-trace' AND trace_type = 'CPU' GROUP BY s ORDER BY c DESC "
        "SETTINGS allow_introspection_functions = 1")
    with open(os.path.join(OUT, f"stacks-{name}-ch.txt"), "w") as f:
        for row in stacks:
            f.write(f"{row.get('s', row)} {row.get('c', '')}\n")
    for kind in ("PIPELINE", "actions = 1"):
        code, out, err, _ = ch("client", *settings, stdin=f"EXPLAIN {kind} {sql}")
        with open(os.path.join(OUT, f"explain-{name}-{kind.split()[0].lower()}.txt"), "w") as f:
            f.write(out or err)
    emit(rec)


# ---- WCOL: native_bench, counters as a difference of a 1-run and a 3-run process.
def nb_cmd(binary, runs):
    return [binary, HITS, "--runs", str(runs), "--nodes", THREADS, "--threads", THREADS, "--memory", MEM]


def nb_report(out):
    lines = [l for l in out.split("\n") if l.startswith("{")]
    return json.loads(lines[-1]) if lines else None


def wcol(engine, binary, name, sql, preload=None):
    q = json.dumps({"name": name, "sql": sql}) + "\n"
    rec = {"engine": engine, "name": name, "preload": preload}
    env = {**os.environ, "LD_PRELOAD": preload} if preload else None
    one, _, out1, err1, wall1 = stat(f"{name}-{engine}-core1", CORE, nb_cmd(binary, 1), stdin=q, env=env)
    three, _, out3, err3, wall3 = stat(f"{name}-{engine}-core3", CORE, nb_cmd(binary, 3), stdin=q, env=env)
    rec["core"] = {k: (three[k] - one[k]) / 2 for k in three if k in one}
    rec["core_wall"] = (wall3 - wall1) / 2
    report = nb_report(out3) or {"why": err3[-500:]}
    answer = report.pop("answer", None)
    rec["runs"] = report.get("runs")
    rec["hot"] = min((r["ms"] for r in report.get("runs") or []), default=None)
    rec["status"] = report.get("status"), report.get("why")
    if name == "Q17":
        rec["answer"] = answer
    rec["memory"], *_ = stat(f"{name}-{engine}-memory", MEMORY, nb_cmd(binary, 1), stdin=q, env=env)
    data, *_ = record(f"{name}-{engine}", nb_cmd(binary, 2), stdin=q, env=env)
    rec["samples"] = fold_samples(data, f"{name}-{engine}", binary=binary)
    emit(rec)


# ---- DuckDB, as ClickBench's duckdb-parquet entry; counters as a difference too.
def duck_cmd(sql, times):
    cmd = [DUCKDB, "-no-agent", "hits.db", "-c", "SET parquet_metadata_cache=true", "-c", ".timer on"]
    for _ in range(times):
        cmd += ["-c", sql]
    return cmd


def duckdb(name, sql):
    rec = {"engine": "duckdb", "name": name}
    one, _, _, _, w1 = stat(f"{name}-duck-core1", CORE, duck_cmd(sql, 1), cwd=DUCK_DIR)
    three, _, out, _, w3 = stat(f"{name}-duck-core3", CORE, duck_cmd(sql, 3), cwd=DUCK_DIR)
    rec["core"] = {k: (three[k] - one[k]) / 2 for k in three if k in one}
    rec["times"] = [float(t) for t in re.findall(r"Run Time \(s\): real ([\d.]+)", out)]
    rec["hot"] = min(rec["times"][1:], default=None)
    emit(rec)


def duck_json(sql):
    code, out, err, wall = run([DUCKDB, "-no-agent", "-json", "hits.db", "-c", sql], cwd=DUCK_DIR)
    try:
        return json.loads(out) if code == 0 else {"error": err[-500:]}, wall
    except ValueError:
        return {"error": out[-500:]}, wall


# ---- Q17: are ClickHouse's counts the groups' whole counts?
def ch_lit(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def duck_lit(s):
    return "'" + s.replace("'", "''") + "'"


def q17_check(sql):
    ch_start()
    rec = {"engine": "q17-check"}
    got = {}
    for tag, settings in (("default", []), ("no_qcc", ["--use_query_condition_cache=0"]),
                          ("no_topk", ["--enable_group_by_top_k_optimization=0", "--use_query_condition_cache=0"]),
                          ("no_topk_no_trivial", ["--enable_group_by_top_k_optimization=0", "--use_query_condition_cache=0",
                                                  "--optimize_trivial_group_by_limit_query=0"])):
        qid = f"q17-{tag}-{int(time.time() * 1000)}"
        code, out, err, wall = run(client(qid, settings, "JSONCompact"), stdin=sql, cwd=CH)
        rows = json.loads(out)["data"] if code == 0 else []
        got[tag] = [(int(u), p, int(c)) for u, p, c in rows]
        ch("client", "--query", "SYSTEM FLUSH LOGS")
        rec[tag] = {"rows": got[tag], "time": ch_time(err), "error": err[-300:] if code else None,
                    "log": ch_json(f"SELECT read_rows, read_bytes, query_duration_ms FROM system.query_log "
                                   f"WHERE query_id = '{qid}' AND type = 'QueryFinish'")}
    pairs = sorted({(u, p) for rows in got.values() for u, p, _ in rows})
    if pairs:
        tuples = ", ".join(f"({u}, {ch_lit(p)})" for u, p in pairs)
        exact_sql = (f"SELECT UserID, SearchPhrase, count() FROM hits WHERE (UserID, SearchPhrase) IN ({tuples}) "
                     "GROUP BY UserID, SearchPhrase ORDER BY UserID, SearchPhrase")
        code, out, err, wall = run(client("q17-exact", ["--use_query_condition_cache=0", "--enable_group_by_top_k_optimization=0"],
                                          "JSONCompact"), stdin=exact_sql, cwd=CH)
        rec["exact_clickhouse"] = [(int(u), p, int(c)) for u, p, c in json.loads(out)["data"]] if code == 0 else err[-300:]
    ch_stop()
    if pairs:
        values = ", ".join(f"({u}, {duck_lit(p)})" for u, p in pairs)
        rec["exact_duckdb"], _ = duck_json(
            f"SELECT h.UserID, h.SearchPhrase, count(*) AS c FROM hits h JOIN (VALUES {values}) v(u, s) "
            "ON h.UserID = v.u AND h.SearchPhrase = v.s GROUP BY ALL ORDER BY ALL")
    rec["smallest_duckdb"], rec["smallest_duckdb_s"] = duck_json(
        "SELECT UserID, SearchPhrase, count(*) AS c FROM hits GROUP BY ALL ORDER BY UserID, SearchPhrase LIMIT 10")
    emit(rec)


def main():
    wq = dict(l.rstrip("\n").split("\t", 1) for l in open(os.environ["WCOL_QUERIES"]) if "\t" in l)
    chq = open(os.path.join(CH, "queries.sql")).read().strip().split("\n") if CH else []
    dq = open(os.path.join(DUCK_DIR, "queries.sql")).read().strip().split("\n") if DUCK_DIR else []
    index = lambda name: int(name[1:])
    if "clickhouse" in ENGINES:
        ch_start()
        for name in QUERIES:
            clickhouse(name, chq[index(name)])
        if "Q17" in QUERIES:
            clickhouse("Q17-noqcc", chq[17], ["--use_query_condition_cache=0"])
        ch_stop()
    if "wcol" in ENGINES:
        for name in QUERIES:
            sql = wq[name].strip().rstrip(";")
            wcol("wcol", NB, name, sql)
            if NB_BASE:
                wcol("wcol_base", NB_BASE, name, sql)
            for engine, preload in PRELOADS:
                wcol(engine, NB, name, sql, preload)
    if "duckdb" in ENGINES:
        for name in QUERIES:
            duckdb(name, dq[index(name)])
    if "q17" in ENGINES:
        q17_check(chq[17])


if __name__ == "__main__":
    main()
