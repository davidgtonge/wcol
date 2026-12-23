"""CPU ms a load, by the task each sample was in, and by what it did there."""
import collections, sys
LOADS, HZ = 12, 1999
TASKS = [("reader: decode, expand, Arrow", ("query::Rows", "record_batches")), ("finisher", ("step_finalise",)),
         ("scan", ("step_reading", "ScanTask", "RowOutput", "scan::")), ("worker, other", ("run_native",))]
tasks, leaves, seen, threads = collections.Counter(), collections.defaultdict(collections.Counter), 0, collections.defaultdict(collections.Counter)
for block in open(sys.argv[1]).read().split("\n\n"):
    lines = block.strip().splitlines()
    if len(lines) < 2: continue
    syms = [" ".join(line.split()[1:]) for line in lines[1:]]
    # The innermost frame that names a task.
    task = next((name for sym in syms for name, marks in TASKS if any(m in sym for m in marks)), None)
    task = task or ("Python thread" if "wcol query" not in lines[0] else "query, unplaced")
    tasks[task] += 1; seen += 1
    leaves[task][next((s for s in syms if "wcol" in s or "arrow" in s), syms[0])[:90]] += 1
    threads[lines[0].split()[-1]][task] += 1
ms = lambda n: n * 1000 / HZ / LOADS
print(f"CPU per load {ms(seen):.0f} ms")
for task, n in tasks.most_common():
    print(f"STAGE {ms(n):6.0f} ms  {task}")
    for leaf, k in leaves[task].most_common(7): print(f"STAGE        {ms(k):6.1f}  {leaf}")
