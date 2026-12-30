"""The queries of the repository's lists, and DuckDB 2.0.1's answers to them, which it caches: the
feature matrix and five randomized ClickBench runs (`tests/fixtures/features`)."""

from __future__ import annotations

import json
import math
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, NamedTuple

import wcol

ROOT = Path(__file__).parents[2]
FEATURES = ROOT / "tests/fixtures/features"
DUCKDB = ROOT / "tests/fixtures/duckdb/parquet-testing"
HITS = ROOT / "data/hits_subset_500k.parquet"
# A column of each logical type, 40 rows, NULL on every row where `i % 7 = 3` (`TYPES` of
# `rust/wcol/tests/runtime/duckdb_fixture.rs`, which has the SQL that wrote it).
TYPES = ROOT / "tests/fixtures/types/duckdb_types.parquet"
# Eight rows.
TINY = FEATURES / "tiny.parquet"

# What ClickBench's own table has for the integers that `hits` stores.
CLICKBENCH = {
    "EventDate": "DATE",
    "EventTime": "TIMESTAMP_S",
    "ClientEventTime": "TIMESTAMP_S",
    "LocalEventTime": "TIMESTAMP_S",
}


# A date or time as DuckDB writes one that is infinite, before year 1 or after 9999.
FAR = re.compile(r"-?infinity|\d{4,}-\d\d-\d\d \(BC\).*|\d{5,}-\d\d-\d\d.*")


class Case(NamedTuple):
    id: str
    sql: str
    tables: dict[str, Any]
    theirs: dict[str, Any]


def cases() -> list[Case]:
    def lines(name: str) -> list[dict[str, Any]]:
        return [json.loads(line) for line in (FEATURES / name).read_text("utf-8").splitlines()]

    asked = [(case, {}) for case in lines("cases.jsonl")]
    asked += [(case, CLICKBENCH) for case in lines("random-clickbench.jsonl")]
    version, *answers = lines("answers.jsonl")
    assert version == {"duckdb": "v2.0.1"}
    assert [case["id"] for case, _ in asked] == [answer["id"] for answer in answers]

    def case(asked: dict[str, Any], types: dict[str, str], theirs: dict[str, Any]) -> Case:
        tables = asked.get("tables") or {"hits": [asked["file"]]}
        files = {name: [ROOT / file for file in files] for name, files in tables.items()}
        named = {name: {"files": paths, "types": types} for name, paths in files.items()}
        return Case(asked["id"], asked["sql"], named, theirs)

    return [case(*asked, theirs) for asked, theirs in zip(asked, answers)]


def check(read: Callable[[wcol.Answer], list[tuple[Any, ...]]]) -> None:
    """Every answer, its rows as `read` gives them, is DuckDB's, or WCOL refuses the query. So is a
    column refused whose dates Python cannot hold. One that is not refused has to be DuckDB's."""

    def run(case: Case) -> str | None:
        answer = wcol.query(case.tables, case.sql, threads=2, memory=2**30)
        try:
            columns = answer.columns
            rows = read(answer)
        except wcol.WcolError as error:
            unheld = re.match(r"column (.*): Python's datetime\.\w+ cannot hold", str(error))
            if unheld:
                at = columns.index(unheld[1])
                far = any(FAR.fullmatch(str(row[at])) for row in case.theirs["rows"])
                return None if far else f"{case.id}: {error}"
            # Which it refuses is for the engine's own test, `feature_matrix.rs`.
            refused = error.code in ("WCOL_REFUSED", "WCOL_BAD_INPUT")
            assert refused and "Python" not in str(error), f"{case}: {error.code} {error}"
            return None
        ours = [[cell(value) for value in row] for row in rows]
        return "" if same(ours, case.theirs) else f"{case.id}: {case.sql}\n{str(ours):.300}"

    with ThreadPoolExecutor(4) as pool:
        ended = list(pool.map(run, cases()))
    wrong = [why for why in ended if why]
    answered = sum(why is not None for why in ended)
    print(f"{answered} of {len(ended)} queries answered")
    assert not wrong, "\n".join(wrong)
    assert answered > 0.9 * len(ended)


def cell(value: Any) -> Any:
    """`value` as DuckDB's cached answers have it, which are JSON."""
    if isinstance(value, Decimal):
        value = float(value) if value.as_tuple().exponent else int(value)
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value if abs(value) < 2**53 else str(value)
    if isinstance(value, float) and not math.isfinite(value):
        return {"nan": "NaN", "inf": "Infinity", "-inf": "-Infinity"}[str(value)]
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, (datetime, time)):
        utc = "" if value.tzinfo is None else "+00"
        text = value.replace(tzinfo=None).isoformat(*" "[: isinstance(value, datetime)])
        return (text.rstrip("0") if "." in text else text) + utc
    return value if value is None or isinstance(value, (float, str)) else str(value)


def same(ours: list[list[Any]], theirs: dict[str, Any]) -> bool:
    """Whether they are DuckDB's rows, by the rules of `feature_matrix.rs`."""
    if "rows" not in theirs or len(ours) != len(theirs["rows"]):
        return False
    if theirs.get("check") == "count":
        return True
    estimates = theirs.get("estimates", [])

    def exact(row: list[Any]) -> str:
        # A number's text is the same however it was written, as one side has 1 and the other 1.0.
        # One past 2**53 is a text already.
        return json.dumps(
            [
                float(value) + 0.0 if isinstance(value, (int, float)) else value
                for at, value in enumerate(row)
                if at not in estimates
            ]
        )

    def in_order(rows: list[list[Any]]) -> list[list[Any]]:
        return rows if theirs.get("ordered") else sorted(rows, key=exact)

    def near(at: int, a: Any, b: Any) -> bool:
        if a == b or isinstance(a, str) or isinstance(b, str) or a is None or b is None:
            return bool(a == b)
        slack = max(0.05 * abs(b), 2) if at in estimates else 1e-9 * max(abs(a), abs(b))
        return abs(a - b) <= slack

    pairs = zip(in_order(ours), in_order(theirs["rows"]))
    return all(
        len(a) == len(b) and all(near(at, x, y) for at, (x, y) in enumerate(zip(a, b)))
        for a, b in pairs
    )
