#!/usr/bin/env python3
"""Cache DuckDB's fingerprint of every column of each Parquet file given, for the oracle tests.

    python3 tests/oracle/duckdb_answers.py ../../tests/fixtures/*.parquet ../../data/hits_subset_500k.parquet

Writes tests/oracle/answers/<file stem>.txt, one column per line:
    name|int|count|sum|xor            integers and booleans
    name|bytes|count|bytes|distinct   strings, blobs and UUIDs: total byte length, distinct values
    name|float|count|min|max          floats (sums would depend on order)

DuckDB's memory is capped. Never run this on the full hits file: it once took down the machine.
"""
import csv
import io
import pathlib
import subprocess
import sys

SETTINGS = "SET memory_limit='1GB'; SET threads=2;"


def duckdb(query):
    run = subprocess.run(["duckdb", "-csv", "-noheader", "-c", SETTINGS + query],
                         capture_output=True, text=True)
    if run.returncode:
        sys.exit(run.stderr)
    return list(csv.reader(io.StringIO(run.stdout)))


def fingerprint(name, kind):
    c = f'"{name}"'
    if kind in ("VARCHAR", "BLOB", "UUID"):
        # A UUID is stored as 16 bytes.
        length = {"VARCHAR": f"strlen({c})", "BLOB": f"octet_length({c})",
                  "UUID": f"({c} IS NOT NULL)::INTEGER * 16"}[kind]
        return (f"'{name}|bytes|' || COUNT({c}) || '|' || COALESCE(SUM({length}), 0)"
                f" || '|' || COUNT(DISTINCT {c})")
    if kind in ("FLOAT", "DOUBLE"):
        return (f"'{name}|float|' || COUNT({c}) || '|' || COALESCE(MIN({c})::DOUBLE::VARCHAR, '')"
                f" || '|' || COALESCE(MAX({c})::DOUBLE::VARCHAR, '')")
    value = f"{c}::INTEGER" if kind == "BOOLEAN" else c
    return (f"'{name}|int|' || COUNT({c}) || '|' || COALESCE(SUM({value}::HUGEINT), 0)"
            f" || '|' || COALESCE(BIT_XOR({value}::BIGINT), 0)")


def main(paths):
    out = pathlib.Path(__file__).parent / "answers"
    out.mkdir(exist_ok=True)
    for path in map(pathlib.Path, paths):
        if path.name == "hits.parquet":
            sys.exit("refusing the full hits file")
        columns = duckdb(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM '{path}');")
        select = ", ".join(fingerprint(name, kind) for name, kind in columns)
        [row] = duckdb(f"SELECT {select} FROM '{path}';")
        lines = [f"# DuckDB's answers for {path.name}; see duckdb_answers.py."] + row
        (out / f"{path.stem}.txt").write_text("\n".join(lines) + "\n")
        print(f"{path.name}: {len(row)} columns")


main(sys.argv[1:])
