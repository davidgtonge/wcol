"""What it costs to bring an answer into Python, each way, on a million rows:

    python python/tests/cost.py [rounds]

Each way runs in a process of its own, a round of each after the other. `cpu` is what that process
used on all of its threads, the query's included.
"""

import json
import os
import subprocess
import sys
import time
from statistics import median

import polars
import pyarrow
import wcol
from matrix import HITS

QUERIES = {
    "numbers": "SELECT WatchID, UserID, EventTime, RegionID, CounterID, ResolutionWidth FROM hits",
    "text": "SELECT WatchID, EventTime, RegionID, URL, Title FROM hits",
}
RUST = {"Rust, the engine's own rows": "rows", "Rust, record batches": "batches"}
READ = {
    "pyarrow, a batch at a time": lambda answer: sum(
        batch.num_rows for batch in pyarrow.RecordBatchReader.from_stream(answer)
    ),
    "pyarrow.table": lambda answer: pyarrow.table(answer).num_rows,
    "polars.DataFrame": lambda answer: polars.DataFrame(answer).height,
    "a dict a row": lambda answer: sum(1 for _ in answer),
}


def one(way, name):
    def read(sql):
        return READ[way](wcol.query({"hits": [HITS, HITS]}, sql, threads=4))

    # Before the clock starts, as a library loads parts of itself when it is first used.
    assert read("SELECT COUNT(*) FROM hits") == 1
    began, used = time.perf_counter(), time.process_time()
    assert read(QUERIES[name]) == 1_000_000
    spent = {"wall ms": time.perf_counter() - began, "cpu ms": time.process_time() - used}
    print(json.dumps({what: 1000 * seconds for what, seconds in spent.items()}))


def every(rounds):
    for name in QUERIES:
        runs = {way: [] for way in [*RUST, *READ]}
        for _ in range(rounds):
            for way in runs:
                asked = [sys.executable, __file__, "--one", way, name]
                if way in RUST:
                    asked = [os.environ["ROWS_COST"], RUST[way], QUERIES[name], HITS, HITS]
                runs[way].append(json.loads(subprocess.check_output(asked)))
        print(f"{name}, 1,000,000 rows, the middle of {rounds} runs:")
        for way, spent in runs.items():
            middle = [f"{what} {median(run[what] for run in spent):6.0f}" for what in spent[0]]
            print(f"  {way:27}", *middle)


if sys.argv[1:2] == ["--one"]:
    one(*sys.argv[2:])
else:
    every(int(sys.argv[1]) if sys.argv[1:] else 5)
