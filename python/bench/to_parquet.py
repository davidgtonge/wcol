"""Parquet to Parquet: to_parquet.py <parquet> <wcol> <folder for output> <rounds> <threads>. One warm process a run."""
import json, os, resource, statistics, subprocess, sys, time

NARROW = ["WatchID", "UserID", "EventTime", "RegionID", "ResolutionWidth"]
TEXT = ["URL", "Title", "UserID"]
# columns (None: all), WHERE, ORDER BY; a dict of a group by
JOBS = {
    "copy 5 numbers": (NARROW, None, None),
    "copy text": (TEXT, None, None),
    "copy all 105 columns": (None, None, None),
    "filter, all columns": (None, "RegionID = 229", None),
    "sort 5 numbers": (NARROW, None, ["EventTime", "WatchID"]),
    "group by UserID": "group",
}
GROUP_ROWS = 122_880


def sql(job, table):
    if JOBS[job] == "group":
        return f"SELECT UserID, COUNT(*) AS n, MAX(EventTime) AS latest FROM {table} GROUP BY UserID"
    columns, where, order = JOBS[job]
    text = f"SELECT {', '.join(columns) if columns else '*'} FROM {table}"
    return text + (f" WHERE {where}" if where else "") + (f" ORDER BY {', '.join(order)}" if order else "")


def polars_run(job, path, out):
    import polars as pl
    frame = pl.scan_parquet(path)
    ordered = False
    if JOBS[job] == "group":
        frame = frame.group_by("UserID").agg(pl.len().alias("n"), pl.col("EventTime").max().alias("latest"))
    else:
        columns, where, order = JOBS[job]
        if where:
            frame = frame.filter(pl.col("RegionID") == 229)
        if columns:
            frame = frame.select(columns)
        if order:
            frame, ordered = frame.sort(order), True
    frame.sink_parquet(out, compression="snappy", row_group_size=GROUP_ROWS, maintain_order=ordered)


def duckdb_run(job, path, out, threads):
    import duckdb
    db = duckdb.connect()
    db.execute(f"SET threads = {threads}; SET preserve_insertion_order = false")
    query = sql(job, f"'{path}'")
    db.execute(f"COPY ({query}) TO '{out}' (FORMAT parquet, COMPRESSION snappy, ROW_GROUP_SIZE {GROUP_ROWS})")


def child(tool, job, path, out, threads):
    __import__(tool)
    if tool == "polars":
        import polars as pl
        pl.scan_parquet(path).select(pl.len()).collect(engine="streaming")
    cpu, start = time.process_time(), time.perf_counter()
    polars_run(job, path, out) if tool == "polars" else duckdb_run(job, path, out, threads)
    print(json.dumps([time.perf_counter() - start, time.process_time() - cpu]))


def run(tool, job, path, out, wcol, threads):
    """Seconds and CPU seconds: of WCOL its whole process, of the others the write alone."""
    if os.path.exists(out):
        os.remove(out)
    if tool == "wcol":
        before, start = resource.getrusage(resource.RUSAGE_CHILDREN), time.perf_counter()
        subprocess.run([wcol, path, sql(job, "t"), "--table", "t", "--threads", str(threads), "--output", out],
                       check=True, capture_output=True)
        wall, after = time.perf_counter() - start, resource.getrusage(resource.RUSAGE_CHILDREN)
        return [wall, after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime]
    env = dict(os.environ, POLARS_MAX_THREADS=str(threads))
    ran = subprocess.run([sys.executable, __file__, "child", tool, job, path, out, str(threads)],
                         env=env, capture_output=True, text=True)
    if ran.returncode:
        sys.exit(ran.stderr)
    return json.loads(ran.stdout)


def about(out, job):
    """What a file holds, whatever wrote it, and how it is written."""
    import duckdb, pyarrow.parquet as pq
    meta = pq.ParquetFile(out).metadata
    codecs = {meta.row_group(0).column(c).compression for c in range(meta.num_columns)}
    names = [row[0] for row in duckdb.sql(f"DESCRIBE SELECT * FROM '{out}'").fetchall()]
    text = ", ".join(f'"{name}"::VARCHAR' for name in names)
    digest = duckdb.sql(f"SELECT COUNT(*), BIT_XOR(hash({text})) FROM '{out}'").fetchall()[0]
    in_order = True
    if job.startswith("sort"):
        times = pq.read_table(out, columns=["EventTime"]).column(0).combine_chunks().cast("int64").to_numpy()
        in_order = bool((times[1:] >= times[:-1]).all())
    return (*digest, sorted(names), in_order), f"{meta.num_row_groups} row groups, {'/'.join(sorted(codecs))}"


if sys.argv[1] == "child":
    _, _, tool, job, path, out, threads = sys.argv
    child(tool, job, path, out, int(threads))
    sys.exit()
path, wcol, folder, rounds, threads = *sys.argv[1:4], int(sys.argv[4]), int(sys.argv[5])
TOOLS = ["wcol", "polars", "duckdb"]
print(f"Seconds / CPU seconds / MB written, {threads} threads, median of {rounds}\n")
print("| job | " + " | ".join(TOOLS) + " |\n|---|" + "--:|" * len(TOOLS))
notes = []
for job in JOBS:
    runs, held = {tool: [] for tool in TOOLS}, {}
    for r in range(rounds):
        for tool in TOOLS[r % 3:] + TOOLS[: r % 3]:
            out = f"{folder}/{tool}.parquet"
            runs[tool].append(run(tool, job, path, out, wcol, threads))
            if r == 0:
                held[tool] = (*about(out, job), os.path.getsize(out) / 1e6)
            os.remove(out)
    cells = [f"{statistics.median(x[0] for x in runs[t]):.2f} / {statistics.median(x[1] for x in runs[t]):.2f} / {held[t][2]:.0f}" for t in TOOLS]
    print(f"| {job} | " + " | ".join(cells) + " |", flush=True)
    same = all(held[t][0] == held["wcol"][0] for t in TOOLS)
    notes.append(f"{job}: {held['wcol'][0][0]} rows, {'equal and in order' if same and held['wcol'][0][3] else 'DIFFER ' + str({t: held[t][0][:2] + held[t][0][3:] for t in TOOLS})}; " + "; ".join(f"{t} {held[t][1]}" for t in TOOLS))
print("\n" + "\n".join(notes))
