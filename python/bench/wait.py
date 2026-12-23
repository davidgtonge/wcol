"""Wall and CPU ms to drain an answer, build against build, run by run: wait.py <parquet> <python>..."""
import json, statistics, subprocess, sys
ONE = r'''
import json, sys, time, pyarrow as pa, wcol
def go():
    t, c = time.perf_counter(), time.process_time()
    for _ in pa.RecordBatchReader.from_stream(wcol.query({"hits": sys.argv[1]}, "SELECT UserID, EventTime, RegionID, ResolutionWidth FROM hits", threads=int(sys.argv[2]))): pass
    return (time.perf_counter() - t) * 1e3, (time.process_time() - c) * 1e3
go(); runs = [go() for _ in range(5)]
print(json.dumps([sorted(r[i] for r in runs)[2] for i in (0, 1)]))
'''
path, builds = sys.argv[1], sys.argv[2:]
for threads in (1, 2, 4):
    got = {b: [] for b in builds}
    for r in range(5):
        for b in builds[r % len(builds):] + builds[:r % len(builds)]:
            got[b].append(json.loads(subprocess.run([b, "-c", ONE, path, str(threads)], capture_output=True, text=True, check=True).stdout))
    print(f"WAIT {threads} threads: " + ", ".join(f"{b.split('/')[-3]} {statistics.median(x[0] for x in got[b]):.0f} / {statistics.median(x[1] for x in got[b]):.0f}" for b in builds), flush=True)
