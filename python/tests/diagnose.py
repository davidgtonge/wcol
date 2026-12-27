"""Temporary: what a thread that writes gets as its process ends."""
import os, pathlib, subprocess, sys, tempfile
PROGRAM = """
import gc, os, sys, threading, time, traceback, wcol
source, to, sql = sys.argv[1:]
began = time.perf_counter()
def say(what): os.write(2, (f"{time.perf_counter() - began:.3f} finalizing={sys.is_finalizing()} {what}\\n").encode())
def write(n):
    try:
        say(f"{n} wrote {wcol.query({'t': [source] * 8}, sql).write_parquet(f'{to}/{n}/')!r}")
    except BaseException as error:
        say(f"{n} raised {error!r} code={getattr(error, 'code', None)}")
        say("".join(traceback.format_exception(type(error), error, error.__traceback__)))
        raise
for n in range(4):
    threading.Thread(target=write, args=(n,), daemon=True).start()
time.sleep(0.2)
held = threading.Lock()
held.acquire()
gc.callbacks.append(lambda phase, *_, held=held, say=say: (say(f"gc {phase}"), held.acquire(timeout=0.2)))
say("main ends")
"""
HITS = str(pathlib.Path(__file__).parents[2] / "data/hits_subset_500k.parquet")
SQL = "SELECT URL, Title, WatchID, COUNT(*) AS n FROM t GROUP BY URL, Title, WatchID"
print(sys.version, os.cpu_count())
for run in range(15):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as to:
        ran = subprocess.run([sys.executable, "-c", PROGRAM, HITS, to, SQL], capture_output=True, text=True, timeout=60)
        print(f"--- {run}: {ran.returncode}, left {sorted(os.listdir(to))}\n{ran.stderr}", flush=True)
