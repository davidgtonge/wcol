#!/usr/bin/env python3
"""DuckDB's answers for the Parquet tests ported from DuckDB, cached here so CI needs no DuckDB.

    python3 -I tests/fixtures/duckdb/duckdb_answers.py

Run it after changing `written.sql`, a vendored file or the DuckDB version. It:

1. writes the files DuckDB's tests write with COPY (`written/`, from `written.sql`);
2. writes `answers.jsonl`, the match-or-refuse oracle (`rust/wcol/tests/runtime/parquet_testing.rs`):
   for every vendored file (`parquet-testing/` and `test/broken/`), DuckDB's answer to
   `SELECT COUNT(*) FROM t`, then for each column that is not nested
       SELECT COUNT(*), COUNT(c), MIN(c), MAX(c) FROM t
       SELECT MIN(c), MAX(c) FROM t
       SELECT SUM(c) FROM t                      (where DuckDB sums the column's type)
   one JSON object a line: the file, the column and its DuckDB type, the SQL as WCOL runs it,
   and DuckDB's rows or the first line of its error. Rows are printed as a WCOL job prints them:
   booleans as 0 and 1, integers past 2^53 and non-finite floats as strings, BLOBs as their bytes
   (lossy where they are not UTF-8), JSON as its text;
3. rewrites the targeted tests' goldens (`tests/fixtures/golden/duckdb_parquet_*.json`) by
   running `rust/wcol/tests/runtime/duckdb_parquet.rs` with `WCOL_UPDATE_GOLDEN=1`.

Needs the duckdb CLI (the answers here are DuckDB 1.3.2's), run with 1 GB, one thread and no
statistics propagation, so that DuckDB answers from the data. Every file here is under 1 MiB.
"""
import json
import math
import os
import pathlib
import re
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[2]
# Answers from the data alone: DuckDB's statistics propagation answers COUNT(c) from a footer's
# NULL count, wrong where the footer is (h2oai_group_small.parquet).
SETTINGS = "SET memory_limit='1GB'; SET threads=1; SET disabled_optimizers='statistics_propagation';\n"
TIMEOUT = 60
NESTED = re.compile(r"^(STRUCT|MAP|UNION)\(|\]$")
SUMMABLE = re.compile(r"^(U?(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT)|BOOLEAN|FLOAT|DOUBLE|DECIMAL\(\d+,\d+\))$")
MAX_SAFE_INTEGER = 2**53 - 1


def duckdb(script):
    """DuckDB's output for `script`, or an error if it gives none in TIMEOUT seconds: without
    statistics propagation it scans broken/huge_rg_num_rows.parquet's 2^63 - 1 rows."""
    try:
        return subprocess.run(["duckdb", "-list", "-noheader"], input=SETTINGS + script,
                              capture_output=True, text=True, cwd=HERE, timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess([], 1, "", f"DuckDB gave no answer in {TIMEOUT} s")


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def literal(text):
    return "'" + text.replace("'", "''") + "'"


def printed(value, kind):
    """DuckDB's `value` of type `kind` as a WCOL job prints it."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value if abs(value) <= MAX_SAFE_INTEGER else str(value)
    if isinstance(value, float) and math.isnan(value):
        return "NaN"
    if isinstance(value, float) and math.isinf(value):
        return "Infinity" if value > 0 else "-Infinity"
    if isinstance(value, str) and kind == "BLOB":
        # DuckDB prints a byte outside ' ' to '~', and '"' and '\', as \xNN.
        raw = re.sub(rb"\\x([0-9A-F]{2})", lambda m: bytes([int(m[1], 16)]), value.encode())
        return raw.decode("utf-8", "replace")
    return value


def json_row(line):
    """A row DuckDB's `json_array` printed. It prints a DECIMAL below 1 without its leading 0."""
    try:
        return json.loads(line)
    except json.JSONDecodeError:
        return json.loads(re.sub(r"(?<=[\[,])(-?)\.(?=\d)", r"\g<1>0.", line))


def queries(columns):
    """Each query's SQL as WCOL runs it and as DuckDB runs it, with its column and type."""
    yield None, None, "SELECT COUNT(*) FROM t", "SELECT COUNT(*) FROM t"
    for name, kind in columns:
        if NESTED.search(kind):
            continue
        templates = ["SELECT COUNT(*), COUNT({c}), MIN({c}), MAX({c}) FROM t",
                     "SELECT MIN({c}), MAX({c}) FROM t"]
        if SUMMABLE.match(kind):
            templates.append("SELECT SUM({c}) FROM t")
        # DuckDB's json_array would nest a JSON value; WCOL prints its text.
        duck = quote(name) + ("::VARCHAR" if kind == "JSON" else "")
        # Unquoted, a name such as CAST(-128 AS TINYINT) asks for the expression, not the column.
        ours = name if re.fullmatch(r"[A-Za-z_]\w*", name, re.ASCII) else quote(name)
        for template in templates:
            yield name, kind, template.format(c=ours), template.format(c=duck)


def error_of(result):
    """The first line of DuckDB's error, or how it failed without one: it cannot print invalid UTF-8
    as JSON (bug10747.parquet), and 1.3.2 sometimes crashes on invalid_time/time_huge.parquet (and
    otherwise prints garbage for its column t)."""
    lines = result.stderr.strip().splitlines()
    if lines:
        return lines[0]
    if result.returncode < 0:
        return f"DuckDB died of signal {-result.returncode}"
    return f"DuckDB exited with {result.returncode} and no JSON row"


def answers(path):
    """DuckDB's answer to each of `path`'s queries: all in one process, then alone any that failed,
    for its error. A file DuckDB cannot describe has only its count, with the error."""
    file = str(path.relative_to(HERE))
    view = f"CREATE VIEW t AS SELECT * FROM read_parquet({literal(file)}, hive_partitioning = false);\n"
    described = duckdb(view + "SELECT json_array(column_name, column_type) FROM (DESCRIBE t);")
    columns = [] if described.returncode else [json.loads(line) for line in described.stdout.splitlines()]
    planned = list(queries(columns))
    asked = "".join(f"SELECT 'Q{i}'; SELECT json_array(*COLUMNS(*)) FROM ({duck});\n"
                    for i, (_, _, _, duck) in enumerate(planned))
    lines = [] if described.returncode else duckdb(view + asked).stdout.splitlines()
    rows = {int(marker[1:]): json_row(line) for marker, line in zip(lines, lines[1:])
            if re.fullmatch(r"Q\d+", marker) and line.startswith("[")}
    for i, (name, kind, sql, duck) in enumerate(planned):
        entry = {"file": file, "column": name, "type": kind, "sql": sql}
        if i in rows:
            entry["rows"] = [[printed(value, kind) for value in rows[i]]]
        else:
            entry["error"] = error_of(described if described.returncode else duckdb(view + duck + ";"))
        yield {key: value for key, value in entry.items() if value is not None}


def vendored():
    for folder in ("parquet-testing", "test/broken"):
        yield from sorted(p for p in (HERE / folder).rglob("*") if p.is_file() and not p.name.startswith("LICENSE"))


def main():
    (HERE / "written").mkdir(exist_ok=True)
    written = duckdb((HERE / "written.sql").read_text())
    if written.returncode:
        sys.exit(written.stderr)
    with open(HERE / "answers.jsonl", "w") as out:
        for path in vendored():
            for entry in answers(path):
                out.write(json.dumps(entry, ensure_ascii=False) + "\n")
    env = dict(os.environ, WCOL_UPDATE_GOLDEN="1")
    test = ["cargo", "test", "-p", "wcol", "--features", "native", "--test", "duckdb_parquet"]
    subprocess.run(test, cwd=ROOT / "rust", env=env, check=True)


main()
