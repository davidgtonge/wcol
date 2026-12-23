"""WCOL against Polars and pandas on what a script does with a Parquet file:

    python python/bench/compare.py data <rows in millions> <folder>
    python python/bench/compare.py run <folder> [rounds] > runs.csv

Each run is a new process: one way of doing one job, the ways after each other in every round. The
files are in the page cache. `script` is the process from start to end, its imports too; `job` is
from after the imports to the finished DataFrame; `peak` is the most memory that was resident. In
a round before the clock starts, every way's answer is compared with the first's.
"""

import csv
import json
import math
import os
import subprocess
import sys
import time
from pathlib import Path
from statistics import median

GOOGLE = "URL LIKE '%google%'"
SQL = {
    "visits by region, top 10": """
        SELECT RegionID, COUNT(*) AS n, AVG(ResolutionWidth) AS width FROM hits
        GROUP BY RegionID ORDER BY n DESC, RegionID LIMIT 10""",
    "visits and users by day": """
        SELECT EventDate, COUNT(*) AS n, COUNT(DISTINCT UserID) AS users FROM hits
        GROUP BY EventDate ORDER BY EventDate""",
    "top 10 URLs": """
        SELECT URL, COUNT(*) AS n FROM hits GROUP BY URL ORDER BY n DESC, URL LIMIT 10""",
    "text search, top 10 phrases": f"""
        SELECT SearchPhrase, COUNT(*) AS n FROM hits WHERE {GOOGLE} AND SearchPhrase <> ''
        GROUP BY SearchPhrase ORDER BY n DESC, SearchPhrase LIMIT 10""",
    "text search, first 10 rows by time": f"""
        SELECT EventTime, WatchID, URL FROM hits WHERE {GOOGLE}
        ORDER BY EventTime, WatchID LIMIT 10""",
    "join to a small table, then group": """
        SELECT area, COUNT(*) AS n, AVG(ResolutionWidth) AS width
        FROM hits JOIN regions ON hits.RegionID = regions.RegionID
        GROUP BY area ORDER BY area""",
    "a row of features for every user": """
        SELECT UserID, COUNT(*) AS n, COUNT(DISTINCT EventDate) AS days, MAX(EventTime) AS last
        FROM hits GROUP BY UserID""",
    "load one region's rows, 5 columns": """
        SELECT UserID, EventTime, WatchID, URL, Title FROM hits WHERE RegionID = 229""",
    "load every row, 4 columns": """
        SELECT UserID, EventTime, RegionID, ResolutionWidth FROM hits""",
}
JOBS = list(SQL)


def with_polars(hits, regions):
    """Each job as Polars has it, lazily, in the order of `SQL`."""
    import polars as pl

    n, google = pl.len().alias("n"), pl.col("URL").str.contains("google", literal=True)
    width = pl.col("ResolutionWidth").mean().alias("width")

    def top(frame, key):
        return frame.sort(["n", key], descending=[True, False]).head(10)

    return [
        lambda: top(hits.group_by("RegionID").agg(n, width), "RegionID"),
        lambda: hits.group_by("EventDate")
        .agg(n, pl.col("UserID").n_unique().alias("users"))
        .sort("EventDate"),
        lambda: top(hits.group_by("URL").agg(n), "URL"),
        lambda: top(
            hits.filter(google & (pl.col("SearchPhrase") != "")).group_by("SearchPhrase").agg(n),
            "SearchPhrase",
        ),
        lambda: hits.filter(google)
        .select("EventTime", "WatchID", "URL")
        .sort("EventTime", "WatchID")
        .head(10),
        lambda: hits.join(regions, on="RegionID").group_by("area").agg(n, width).sort("area"),
        lambda: hits.group_by("UserID").agg(
            n,
            pl.col("EventDate").n_unique().alias("days"),
            pl.col("EventTime").max().alias("last"),
        ),
        lambda: hits.filter(pl.col("RegionID") == 229).select(
            "UserID", "EventTime", "WatchID", "URL", "Title"
        ),
        lambda: hits.select("UserID", "EventTime", "RegionID", "ResolutionWidth"),
    ]


def with_pandas(hits, regions):
    """Each job as pandas has it, reading only the columns it needs, in the order of `SQL`."""
    import pandas as pd

    def read(*columns, **options):
        return pd.read_parquet(hits, columns=list(columns), **options)

    def top(frame, key):
        return frame.sort_values(["n", key], ascending=[False, True]).head(10)

    def counts(column):
        return column.value_counts(sort=False).rename("n").rename_axis(column.name).reset_index()

    def google(frame):
        return frame["URL"].str.contains("google", regex=False)

    def phrases():
        frame = read("URL", "SearchPhrase")
        return top(
            counts(frame.loc[google(frame) & (frame["SearchPhrase"] != ""), "SearchPhrase"]),
            "SearchPhrase",
        )

    def first():
        frame = read("EventTime", "WatchID", "URL")
        return frame[google(frame)].sort_values(["EventTime", "WatchID"]).head(10)

    def grouped(frame, key, **aggregates):
        return frame.groupby(key, as_index=False).agg(**aggregates)

    # Without it a day is a Python object, and both jobs with one take longer.
    arrow = {"dtype_backend": "pyarrow"}
    n_width = {"n": ("ResolutionWidth", "size"), "width": ("ResolutionWidth", "mean")}
    return [
        lambda: top(grouped(read("RegionID", "ResolutionWidth"), "RegionID", **n_width), "RegionID"),
        lambda: grouped(
            read("EventDate", "UserID", **arrow),
            "EventDate",
            n=("UserID", "size"),
            users=("UserID", "nunique"),
        ),
        lambda: top(counts(read("URL")["URL"]), "URL"),
        phrases,
        first,
        lambda: grouped(
            read("RegionID", "ResolutionWidth").merge(pd.read_parquet(regions), on="RegionID"),
            "area",
            **n_width,
        ),
        lambda: grouped(
            read("UserID", "EventDate", "EventTime", **arrow),
            "UserID",
            n=("EventTime", "size"),
            days=("EventDate", "nunique"),
            last=("EventTime", "max"),
        ),
        lambda: read(
            "UserID", "EventTime", "WatchID", "URL", "Title", filters=[("RegionID", "==", 229)]
        ),
        lambda: read("UserID", "EventTime", "RegionID", "ResolutionWidth"),
    ]


def wcol_answer(hits, regions, job):
    import wcol

    tables = {"hits": hits}
    if "regions" in SQL[job]:
        tables["regions"] = regions
    return wcol.query(tables, SQL[job])


def prepare(way, hits, regions, job):
    """Import what `way` needs, and give what does the job."""
    if way == "WCOL to Polars":
        import polars
        import wcol  # noqa: F401

        return lambda: polars.DataFrame(wcol_answer(hits, regions, job))
    if way == "WCOL to pandas":
        import pandas
        import wcol  # noqa: F401

        return lambda: pandas.DataFrame.from_arrow(wcol_answer(hits, regions, job))
    if way == "pandas":
        return with_pandas(hits, regions)[JOBS.index(job)]
    import polars

    engine = {"Polars, streaming": "streaming", "Polars, in memory": "in-memory"}[way]
    scans = polars.scan_parquet(hits), polars.scan_parquet(regions)
    return lambda: with_polars(*scans)[JOBS.index(job)]().collect(engine=engine)


WAYS = ["WCOL to Polars", "Polars, streaming", "Polars, in memory", "WCOL to pandas", "pandas"]


def summary(frame):
    """An answer to compare: its rows, or of a large one its size and what its columns add up to."""
    import polars as pl

    frame = frame if isinstance(frame, pl.DataFrame) else pl.from_pandas(frame.reset_index(drop=True))
    frame = frame.with_columns(
        pl.selectors.datetime().dt.epoch("s"), pl.selectors.date().cast(pl.Date)
    )
    if frame.height <= 100:
        return [[v if isinstance(v, (int, float, str)) else str(v)[:10] for v in row] for row in frame.rows()]
    text = pl.selectors.string()
    added = frame.select(
        pl.len().alias("rows"),
        (~text).cast(pl.Float64).sum().name.prefix("sum "),
        text.str.len_bytes().sum().name.prefix("bytes "),
        text.n_unique().name.prefix("values "),
    )
    return [[name, value] for name, value in added.row(0, named=True).items()]


def same(a, b):
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(same, a, b))
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(a, b, rel_tol=1e-9)
    return a == b


def one(folder, way, job, check):
    do = prepare(way, f"{folder}/hits.parquet", f"{folder}/regions.parquet", job)
    began = time.perf_counter()
    frame = do()
    spent = time.perf_counter() - began
    print(json.dumps(summary(frame) if check else spent))


def spawn(*arguments):
    """What a process of this file's says, its seconds from start to end, and its peak MiB."""
    began = time.perf_counter()
    child = subprocess.Popen([sys.executable, __file__, "one", *arguments], stdout=subprocess.PIPE)
    said = child.stdout.read()
    _, status, used = os.wait4(child.pid, 0)
    child.returncode = os.waitstatus_to_exitcode(status)
    script = time.perf_counter() - began
    if child.returncode:
        raise SystemExit(f"{arguments}: exit code {child.returncode}")
    return json.loads(said), script, used.ru_maxrss / (2**20 if sys.platform == "darwin" else 2**10)


def run(folder, rounds):
    for job in JOBS:
        answers = [spawn(folder, way, job, "check")[0] for way in WAYS]
        for way, answer in zip(WAYS, answers):
            if not same(answers[0], answer):
                raise SystemExit(f"{job}: {way} differs\n{answers[0]}\n{answer}")
        print(f"{job}: {len(WAYS)} answers agree", file=sys.stderr)
    runs = {(job, way): [] for job in JOBS for way in WAYS}
    out = csv.writer(sys.stdout)
    out.writerow(["job", "way", "round", "job_s", "script_s", "peak_mib"])
    for n in range(rounds):
        for job in JOBS:
            # Another way goes first in each round.
            for way in WAYS[n % len(WAYS) :] + WAYS[: n % len(WAYS)]:
                spent, script, peak = spawn(folder, way, job, "")
                runs[job, way].append((spent, script, peak))
                out.writerow([job, way, n, f"{spent:.4f}", f"{script:.4f}", f"{peak:.0f}"])
    for at, what in enumerate(["job, ms", "whole script, ms", "peak memory, MiB"]):
        scale = 1 if at == 2 else 1000
        print(f"\n**{what}** (median of {rounds})\n", file=sys.stderr)
        print("| | " + " | ".join(WAYS) + " |", file=sys.stderr)
        print("|---|" + "--:|" * len(WAYS), file=sys.stderr)
        for job in JOBS:
            cells = [f"{scale * median(r[at] for r in runs[job, way]):,.0f}" for way in WAYS]
            print(f"| {job} | " + " | ".join(cells) + " |", file=sys.stderr)


def data(millions, folder):
    """The first rows of ClickBench's hits, with its text, dates and times typed as such."""
    import duckdb

    Path(folder).mkdir(parents=True, exist_ok=True)
    base = "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{}.parquet"
    parts = []
    for n in range(int(millions)):
        parts.append(f"{folder}/part{n}.parquet")
        subprocess.run(["curl", "-fsSL", "--retry", "5", "-o", parts[-1], base.format(n)], check=True)
    duckdb.execute(f"""
        COPY (SELECT * REPLACE (DATE '1970-01-01' + EventDate::INTEGER AS EventDate,
                                make_timestamp(EventTime * 1000000) AS EventTime)
              FROM read_parquet({parts}, binary_as_string = true))
        TO '{folder}/hits.parquet' (FORMAT parquet, COMPRESSION snappy)""")
    duckdb.execute(f"""
        COPY (SELECT DISTINCT RegionID, 'area ' || (RegionID % 50) AS area
              FROM '{folder}/hits.parquet')
        TO '{folder}/regions.parquet' (FORMAT parquet)""")
    for part in parts:
        os.remove(part)
    rows = duckdb.sql(f"SELECT COUNT(*) FROM '{folder}/hits.parquet'").fetchall()[0][0]
    print(f"{rows} rows, {os.path.getsize(f'{folder}/hits.parquet') / 1e9:.2f} GB")


if __name__ == "__main__":
    command, *arguments = sys.argv[1:]
    if command == "data":
        data(*arguments)
    elif command == "one":
        one(*arguments)
    else:
        run(arguments[0], int(arguments[1]) if arguments[1:] else 3)
