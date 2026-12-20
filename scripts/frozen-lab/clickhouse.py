"""Lab (frozen-agg-lab, not for merge): does the benchmarked ClickHouse run its adaptive aggregator
on the lab's queries, and what does it buy there?

ClickHouse runs as ClickBench's clickhouse-parquet entry (one server, File(Parquet), default
settings), already started in CH. Per query: one warm run; three hot runs with the adaptive
aggregator at its default (on) and three with `enable_adaptive_aggregator = 0`, alternating;
then one traced run whose server log lines that mention it, and whose processors (an engaged
adaptive merge runs `AdaptiveBucketMergingSource`, its staged records
`AdaptiveStagedRecordsSource`), are kept. Writes OUT/clickhouse.jsonl.

Env: CH (the server's directory, holding queries.sql), OUT, QUERIES (Q4,Q35,...).
"""
import json, os, subprocess, time

CH, OUT = os.environ["CH"], os.path.abspath(os.environ["OUT"])
QUERIES = os.environ["QUERIES"].split(",")
os.makedirs(OUT, exist_ok=True)
log = open(os.path.join(OUT, "clickhouse.jsonl"), "a")


def client(sql, *args, fmt="Null", timeout=900):
    p = subprocess.run(["./clickhouse", "client", f"--format={fmt}", *args], input=sql, capture_output=True,
                       text=True, cwd=CH, timeout=timeout)
    return p.returncode, p.stdout, p.stderr


def hot(sql, *settings):
    code, _, err = client(sql, "--time", *settings)
    try:
        return float(err.strip().split("\n")[-1]) if code == 0 else None
    except ValueError:
        return None


def rows(sql):
    code, out, err = client(sql, fmt="JSONEachRow")
    return [json.loads(l) for l in out.split("\n") if l.strip()] if code == 0 else [{"error": err[-300:]}]


queries = open(os.path.join(CH, "queries.sql")).read().strip().split("\n")
version = rows("SELECT version() AS version")
for name in QUERIES:
    sql = queries[int(name[1:])]
    rec = {"name": name, "sql": sql, "version": version}
    client(sql)
    on, off = [], []
    for _ in range(3):
        on.append(hot(sql))
        off.append(hot(sql, "--enable_adaptive_aggregator=0"))
    rec["adaptive_on_s"], rec["adaptive_off_s"] = on, off
    qid = f"lab-{name}-{int(time.time() * 1000)}"
    code, _, err = client(sql, f"--query_id={qid}", "--send_logs_level=trace", "--log_processors_profiles=1")
    rec["trace_adaptive_lines"] = [l[-300:] for l in err.split("\n") if "daptive" in l][:20]
    client("SYSTEM FLUSH LOGS", fmt="TSV")
    rec["processors"] = rows(
        "SELECT name, count() AS n, sum(elapsed_us) AS elapsed_us, sum(input_rows) AS input_rows "
        f"FROM system.processors_profile_log WHERE query_id = '{qid}' GROUP BY name ORDER BY elapsed_us DESC")
    rec["engaged"] = any(p.get("name", "").startswith("Adaptive") for p in rec["processors"])
    log.write(json.dumps(rec) + "\n")
    log.flush()
    print(name, "engaged" if rec["engaged"] else "NOT engaged", "on", on, "off", off, flush=True)
