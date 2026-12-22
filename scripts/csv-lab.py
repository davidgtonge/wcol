"""Lab: the four queries of docs/csv.md on hits.csv and hits.parquet in this directory, WCOL
(argv[1]) and DuckDB at four threads, run by run in turn; the answers must agree."""
import json
import statistics
import subprocess
import sys
import time

WCOL = sys.argv[1]
RUNS = int(sys.argv[2]) if len(sys.argv) > 2 else 5
QUERIES = {
    "count": "SELECT COUNT(*) AS c FROM hits",
    "filter": "SELECT SUM(ResolutionWidth) AS s, COUNT(*) AS c FROM hits WHERE AdvEngineID <> 0",
    "region": "SELECT RegionID, COUNT(*) AS c, SUM(AdvEngineID) AS s FROM hits GROUP BY RegionID"
    " ORDER BY c DESC, RegionID LIMIT 5",
    "phrase": "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> ''"
    " GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 5",
    "users": "SELECT UserID, SearchPhrase, COUNT(*) AS c FROM hits GROUP BY UserID, SearchPhrase"
    " ORDER BY c DESC, UserID, SearchPhrase LIMIT 5",
}


def run(engine, source, sql):
    if engine == "wcol":
        command = [WCOL, f"hits.{source}", sql, "--threads", "4", "--memory", str(8 << 30)]
    else:
        table = sql.replace("FROM hits", f"FROM 'hits.{source}'")
        command = ["duckdb", "-json", "-c", "SET threads = 4", "-c", table]
    start = time.perf_counter()
    done = subprocess.run(command, capture_output=True, text=True)
    took = time.perf_counter() - start
    if done.returncode:
        sys.exit(f"{engine} {source}: {sql}\n{done.stderr}")
    answer = json.loads(done.stdout)
    rows = answer["rows"] if isinstance(answer, dict) else answer
    return took, [[str(v) for v in (r.values() if isinstance(r, dict) else r)] for r in rows]


print("query   source   wcol ms  duckdb ms  wcol/duckdb")
for name, sql in QUERIES.items():
    for source in ("csv", "parquet"):
        times = {"wcol": [], "duckdb": []}
        answers = {}
        for _ in range(RUNS):
            for engine, kept in times.items():
                took, answers[engine] = run(engine, source, sql)
                kept.append(took * 1000)
        if answers["wcol"] != answers["duckdb"]:
            sys.exit(f"{name} {source}: {answers}")
        wcol, duckdb = (statistics.median(kept) for kept in times.values())
        print(f"{name:7} {source:8} {wcol:7.0f}  {duckdb:9.0f}  {wcol / duckdb:.2f}", flush=True)
start = time.perf_counter()
convert = "COPY (FROM read_csv('hits.csv')) TO 'again.parquet' (COMPRESSION snappy)"
subprocess.run(["duckdb", "-c", "SET threads = 4", "-c", convert], check=True)
print(f"duckdb converts csv to parquet in {(time.perf_counter() - start) * 1000:.0f} ms")
