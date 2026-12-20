import ctypes
import json
import os
from pathlib import Path
import random
import re
import statistics
import subprocess
import sys
import time

base = Path.cwd()
root = base / "rust/target/startup-linux"
data_file = Path(os.environ["RUNNER_TEMP"]) / "hits.parquet"
queries = dict(line.split("\t", 1) for line in (base / "scripts/clickbench-queries.tsv").read_text().splitlines() if re.match(r"^Q\d+\t", line))
random.seed(173)
os.sched_setaffinity(0, sorted(os.sched_getaffinity(0))[:4])
libc = ctypes.CDLL(None, use_errno=True)
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
libc.mmap.restype = ctypes.c_void_p
libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
data = os.open(data_file, os.O_RDONLY)
size = os.fstat(data).st_size
page = os.sysconf("SC_PAGE_SIZE")
pages = ctypes.create_string_buffer((size + page - 1) // page)

def resident():
    addr = libc.mmap(None, size, 1, 1, data, 0)
    if addr == ctypes.c_void_p(-1).value:
        raise OSError(ctypes.get_errno(), "mmap")
    try:
        if libc.mincore(addr, size, pages) != 0:
            raise OSError(ctypes.get_errno(), "mincore")
        return (len(pages) - pages.raw.count(b"\0")) * page
    finally:
        libc.munmap(addr, size)


labels = ("Q1", "Q19", "Q29")
out = data_file.parent
binaries = {name: out / name for name in ("baseline", "candidate")}
pairs = {query: [] for query in labels}
answers = {}
for round_index in range(34):
    for query in random.sample(labels, len(labels)):
        pair = {}
        for variant in random.sample(list(binaries), len(binaries)):
            os.posix_fadvise(data, 0, 0, os.POSIX_FADV_DONTNEED)
            before = resident()
            if before:
                raise RuntimeError(f"{before} input bytes are still cached")
            args = [binaries[variant], data_file, queries[query], "--threads", "4", "--nodes", "4", "--memory", str(1024**3)]
            start = time.perf_counter_ns()
            proc = subprocess.run(args, capture_output=True, check=True)
            wall_ns = time.perf_counter_ns() - start
            footer_ns = int(re.search(rb"footer_ns=(\d+)", proc.stderr)[1])
            tasks = int(re.search(rb"(\d+) tasks", proc.stderr)[1])
            assert tasks > 0, query
            answer = json.loads(proc.stdout)
            assert answer == answers.setdefault(query, answer), (query, variant)
            pair[variant] = {"wall_ns": wall_ns, "footer_ns": footer_ns, "tasks": tasks}
        if round_index >= 3:
            pairs[query].append(pair)
    if round_index in (0, 10, 20, 33):
        print(f"Finished {round_index + 1} of 34 rounds", flush=True)

lines = [
    "31 randomized cold pairs per query on full ClickBench hits, four threads and a 1 GiB engine budget. Zero input bytes resident before each run. All answers matched.",
    "",
    "| Query | Metric | Baseline median | Candidate median | Paired median change |",
    "| --- | --- | ---: | ---: | ---: |",
]
rng = random.Random(217)
for query, rows in pairs.items():
    for key, label in [("footer_ns", "Footer read + parse"), ("wall_ns", "Process wall")]:
        before = [row["baseline"][key] for row in rows]
        after = [row["candidate"][key] for row in rows]
        deltas = [a-b for a,b in zip(after,before)]
        draws = sorted(statistics.median(rng.choices(deltas,k=len(deltas))) for _ in range(5000))
        delta = statistics.median(deltas)/1e6
        lo, hi = draws[124]/1e6, draws[4874]/1e6
        lines.append(f"| {query} | {label} | {statistics.median(before)/1e6:.3f} ms | {statistics.median(after)/1e6:.3f} ms | {delta:+.3f} ms [{lo:+.3f}, {hi:+.3f}] |")
summary = "\n".join(lines) + "\n"
print(summary)
Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a").write(summary)
(out / "footer-pairs.json").write_text(json.dumps({"bytes": size, "rounds": pairs, "answers": answers}, indent=2))
(out / "footer-summary.md").write_text(summary)
