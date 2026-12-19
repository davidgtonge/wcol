"""A warm filter-result cache, simulated (experiment, not for merge): each filtered ClickBench
query runs with the row groups DuckDB found its filter keeps no row of (`filter`), and a top-k
also with every row group but those holding its answer's rows (`topk`, as ClickHouse's top-k
condition cache would leave it), against the same binary without them, A/B/A/B processes of
three runs each on a warm page cache. Writes one JSON line per query and variant.

Env: HITS, NB, WCOL_QUERIES, DIR (row-groups.csv, row-group-matches.csv, topk-rows.csv), OUT.
"""
import csv, json, os, subprocess, time

HITS, NB, DIR, OUT = os.environ["HITS"], os.environ["NB"], os.environ["DIR"], os.environ["OUT"]
THREADS = os.environ.get("THREADS", "4")
MEM = str(int(os.environ.get("MEM_GIB", "12")) * 2**30)

# Each query's filter, as a column of row-group-matches.csv: the rows it keeps, or a superset.
FILTER = {"Q1": "adv", "Q7": "adv", "Q10": "mpm", "Q11": "mpm", "Q12": "sp", "Q13": "sp", "Q14": "sp",
          "Q19": "q19", "Q20": "q20", "Q21": "q21", "Q22": "q22", "Q23": "q20", "Q24": "sp", "Q25": "sp",
          "Q26": "sp", "Q27": "url", "Q28": "ref", "Q30": "sp", "Q31": "sp", "Q36": "c62", "Q37": "c62",
          "Q38": "c62", "Q39": "c62", "Q40": "c62", "Q41": "c62", "Q42": "c62"}


def main():
    starts = []
    for row in csv.DictReader(open(os.path.join(DIR, "row-groups.csv"))):
        starts.append((int(row["row_group_id"]), int(row["row_group_num_rows"])))
    bounds, at = [], 0
    for rg, n in sorted(starts):
        bounds.append((rg, at, at + n))
        at += n
    matches = list(csv.DictReader(open(os.path.join(DIR, "row-group-matches.csv"))))
    held = {}
    for row in csv.DictReader(open(os.path.join(DIR, "topk-rows.csv"))):
        r = int(row["file_row_number"])
        held.setdefault(row["q"], set()).update(rg for rg, a, b in bounds if a <= r < b)
    every = {rg for rg, _, _ in bounds}
    wq = dict(l.rstrip("\n").split("\t", 1) for l in open(os.environ["WCOL_QUERIES"]) if "\t" in l)
    out = open(OUT, "a")
    for name, column in FILTER.items():
        empty = sorted(int(m["rg"]) for m in matches if int(m[column]) == 0)
        variants = {"filter": empty}
        if name in held:
            variants["topk"] = sorted(every - held[name])
        sql = wq[name].strip().rstrip(";")
        for variant, skip in variants.items():
            if not skip:
                out.write(json.dumps({"name": name, "variant": variant, "skipped": 0, "of": len(every)}) + "\n")
                continue
            runs = {"base": [], "hinted": []}
            answers = {}
            for round_ in range(2):
                for kind in ("base", "hinted"):
                    hints = json.dumps({"knownEmptyRowGroups": skip}) if kind == "hinted" else "{}"
                    args = [NB, HITS, "--cold", "--runs", "3", "--nodes", THREADS, "--threads", THREADS,
                            "--memory", MEM, "--hints", hints]
                    p = subprocess.run(args, input=json.dumps({"name": name, "sql": sql}) + "\n",
                                       capture_output=True, text=True, timeout=900)
                    line = [l for l in p.stdout.split("\n") if l.startswith("{")]
                    rep = json.loads(line[-1]) if line else {"status": "failed", "why": p.stderr[-300:]}
                    answers[kind] = json.dumps(rep.pop("answer", None), sort_keys=True)
                    runs[kind].append([r["ms"] for r in rep.get("runs", [])])
            rec = {"name": name, "variant": variant, "skipped": len(skip), "of": len(every),
                   "base_ms": runs["base"], "hinted_ms": runs["hinted"],
                   "same_answer": answers["base"] == answers["hinted"]}
            out.write(json.dumps(rec) + "\n")
            out.flush()
            hot = lambda procs: min((ms for proc in procs for ms in proc[1:]), default=None)
            print(name, variant, len(skip), hot(runs["base"]), hot(runs["hinted"]), rec["same_answer"], flush=True)


if __name__ == "__main__":
    main()
