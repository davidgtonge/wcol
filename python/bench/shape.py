"""What the size of an answer's batches costs its reader, without WCOL: the same rows, cut to each size."""
import sys, time, statistics
import polars as pl, pyarrow as pa, pyarrow.parquet as pq, wcol
F, C = sys.argv[1], ["UserID", "EventTime", "RegionID", "ResolutionWidth"]
def timed(run, n=7):
    out = []
    for _ in range(n):
        t = time.perf_counter(); c = time.process_time(); run()
        out.append(((time.perf_counter() - t) * 1e3, (time.process_time() - c) * 1e3))
    return " / ".join(f"{statistics.median(o[i] for o in out):.1f}" for i in (0, 1))
def reader(batches): return pa.RecordBatchReader.from_batches(batches[0].schema, batches)
table = pa.RecordBatchReader.from_stream(wcol.query({"hits": F}, f"SELECT {', '.join(C)} FROM hits")).read_all()
sizes = [b.num_rows for b in table.to_batches()]
print(f"SHAPE wcol gives {len(sizes)} batches, median {statistics.median(sizes):.0f} rows")
whole = table.combine_chunks()
for rows in (1000, 3000, 8192, 32768, 131072, 1048576):
    batches = whole.to_batches(max_chunksize=rows)
    print(f"SHAPE {rows:8} rows, {len(batches):5} batches: polars.DataFrame {timed(lambda: pl.DataFrame(reader(batches)))} ms, drain {timed(lambda: [None for _ in reader(batches)])} ms (wall / CPU)")
for threads in (1, 2, 4):
    marks = []
    for _ in range(7):
        t = time.perf_counter(); r = pa.RecordBatchReader.from_stream(wcol.query({"hits": F}, f"SELECT {', '.join(C)} FROM hits", threads=threads))
        a = time.perf_counter(); r.read_next_batch(); b = time.perf_counter()
        for _ in r: pass
        marks.append((a - t, b - a, time.perf_counter() - b))
    print(f"SHAPE {threads} threads: columns known {statistics.median(m[0] for m in marks)*1e3:.1f}, first batch {statistics.median(m[1] for m in marks)*1e3:.1f}, the rest {statistics.median(m[2] for m in marks)*1e3:.1f} ms")
