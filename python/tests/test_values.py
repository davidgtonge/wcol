"""What each type is in Python, and that it follows from the type alone."""

import math
from datetime import date, datetime, time, timezone
from decimal import Decimal
from uuid import UUID

import pytest
import wcol
from matrix import DUCKDB, HITS, TINY, TYPES

# Row 1's value of each column.
EVERY_TYPE = {
    "i8": -57,
    "i16": -31200,
    "i32": -1950000000,
    "i64": -8800000000000000000,
    "u8": 6,
    "u16": 1600,
    "u32": 50000000,
    "u64": 200000000000000000,
    "s": "name 1",
    "e": "busy",
    "b": b"b1",
    "f": 0.25,
    "bo": False,
    "d": date(1971, 1, 29),
    "t": time(0, 33, 37, 13001),
    "ts": datetime(1970, 4, 7, 23, 59, 59, 500007),
    "ts_ms": datetime(2001, 2, 3, 5, 5, 6, 3000),
    "tz": datetime(2020, 6, 1, 12, 30, tzinfo=timezone.utc),
    "dec4": Decimal("-3.77"),
    "dec18": Decimal("-432098766543.210"),
    "uuid": UUID("c4ca4238-a0b9-2382-0dcc-509a6f75849b"),
}


def rows(sql, **tables):
    return list(wcol.query(tables or {"t": TYPES}, sql))


def test_a_row_has_each_type_and_none_for_null():
    read = rows(f"SELECT {', '.join(EVERY_TYPE)} FROM t ORDER BY i")
    assert len(read) == 40
    assert read[1] == EVERY_TYPE
    assert {name: type(value) for name, value in read[1].items()} == {
        name: type(value) for name, value in EVERY_TYPE.items()
    }
    assert str(read[1]["dec18"]) == "-432098766543.210"
    assert read[3] == dict.fromkeys(EVERY_TYPE)


def test_a_sum_of_integers_is_an_int_however_large():
    [small] = rows("SELECT COUNT(*), SUM(i8), SUM(i8) * 0, MAX(i8) + 1, AVG(i8) FROM t")
    assert list(small.values()) == [40, -69, 0, 58, -69 / 34]
    assert [type(value) for value in small.values()] == [int, int, int, int, float]
    [large] = rows("SELECT SUM(UserID) AS s FROM hits", hits=HITS)
    parts = rows("SELECT RegionID, SUM(UserID) AS s FROM hits GROUP BY RegionID", hits=HITS)
    assert large["s"] == sum(part["s"] for part in parts)
    assert large["s"] > 2**63


def test_a_decimal_keeps_its_digits():
    [row] = rows("SELECT SUM(dec18) AS s, AVG(dec4) AS a, MAX(dec18) AS m FROM t")
    each = rows("SELECT dec18, dec4 FROM t WHERE i8 IS NOT NULL")
    assert row["s"] == sum(one["dec18"] for one in each)
    assert row["a"] == pytest.approx(float(sum(one["dec4"] for one in each)) / len(each))
    assert row["m"] == Decimal("555555545555.550")


def test_text_and_bytes_come_back_whole():
    text = [row["s"] for row in rows("SELECT s FROM t ORDER BY id", t=TINY)]
    assert text == ["apple", "Banana", None, "cherry pie", "", "apple", "Äpfel", "naïve café"]
    blobs = [row["blobs"] for row in rows("SELECT blobs FROM t ORDER BY ids", t=DUCKDB / "blob.parquet")]
    assert blobs == [b"\x04\x00", b"\x04\x00\x80", b"\x03\xff\x00\xff"]


def test_text_that_is_not_utf8_is_refused():
    with pytest.raises(wcol.WcolError, match="^column X1: it holds text that is not UTF-8$") as raised:
        rows("SELECT * FROM t", t=DUCKDB / "invalid_utf8_dba.parquet")
    assert raised.value.code == "WCOL_BAD_INPUT"


def test_doubles_keep_nan_and_the_largest_of_them():
    zero, nan, large = [row["d"] for row in rows("SELECT d FROM t ORDER BY id", t=TINY)][3:6]
    assert (zero, large) == (0, 1e300)
    assert math.isnan(nan)


def test_a_file_may_be_told_which_integers_are_dates():
    types = {"EventDate": "DATE", "EventTime": "TIMESTAMP_S"}
    sql = "SELECT MIN(EventDate) AS d, MIN(EventTime) AS t FROM hits"
    [row] = rows(sql, hits={"files": [HITS], "types": types})
    assert row == {"d": date(2013, 7, 15), "t": datetime(2013, 7, 14, 20)}
    with pytest.raises(wcol.WcolError, match="hits.types.EventDate must be DATE, TIMESTAMP_S or"):
        rows(sql, hits={"files": [HITS], "types": {"EventDate": "TIME"}})


def test_a_csv_file_is_a_table_and_may_be_told_which_columns_are_text(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("id,code,day,price\n1,10,2020-01-02,1.5\n2,20,,-3\n")
    every = "SELECT * FROM t ORDER BY id"
    assert rows(every, t=path)[1] == {"id": 2, "code": 20, "day": None, "price": -3.0}
    [first, _] = rows(every, t={"files": path, "types": {"code": "VARCHAR"}})
    assert first == {"id": 1, "code": "10", "day": date(2020, 1, 2), "price": 1.5}


def test_columns_of_one_name_are_kept_apart():
    sql = 'SELECT id AS a, n AS a, id AS "a:1", s AS "x{y}" FROM t ORDER BY id LIMIT 1'
    [row] = rows(sql, t=TINY)
    assert list(row.items()) == [("a", 1), ("a:1", 10), ("a:1:1", 1), ("x{y}", "apple")]


def test_an_answer_of_no_rows_is_empty():
    assert rows("SELECT i64, s FROM t WHERE i8 > 1000") == []
    [row] = rows("SELECT SUM(i64) AS s, MAX(d) AS d FROM t WHERE i8 > 1000")
    assert row == {"s": None, "d": None}


def test_paths_and_lists_of_them_name_a_table():
    count = "SELECT COUNT(*) AS n FROM t"
    for files, n in [(str(TINY), 8), (TINY, 8), ([TINY, str(TINY)], 16), ((TINY,), 8)]:
        assert rows(count, t=files) == [{"n": n}]
        assert rows(count, t={"files": files}) == [{"n": n}]
