"""What a typed program may write: checked by mypy, never run."""

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import wcol


def reads() -> int:
    tables: dict[str, wcol.Table] = {
        "hits": {"files": ["a.parquet", Path("b.parquet")], "types": {"EventDate": "DATE"}},
        "codes": {"files": "codes.csv", "types": {"Code": "VARCHAR"}},
    }
    wcol.query(tables, "SELECT 1", threads=2, memory=2**30)
    wcol.query({"a": "a.parquet", "b": Path("b.parquet"), "c": ["c.parquet"]}, "SELECT 1")
    wcol.query({"a": {"files": "a.parquet", "types": {"x": "TIME"}}}, "SELECT 1")  # type: ignore[dict-item]
    wcol.query({"a": "a.parquet"}, "SELECT 1", 2)  # type: ignore[call-arg]
    wcol.query({"a": "s3://b/a.parquet"}, "SELECT 1", s3=True)
    wcol.query({"a": "s3://b/a.parquet"}, "SELECT 1", s3="yes")  # type: ignore[arg-type]
    with wcol.connect({"a": "a.parquet"}, s3=False) as db:
        rows: Iterator[dict[str, Any]] = iter(db.query("SELECT 1 AS n"))
        return sum(row["n"] for row in rows)


def writes() -> int:
    answer = wcol.query({"a": "a.parquet"}, "SELECT 1")
    names: list[str] = answer.columns
    written: wcol.Written = answer.write_parquet(Path("b.parquet"))
    return written.rows + len(names)


def refused(error: wcol.WcolError) -> bool:
    return error.code == "WCOL_REFUSED"
