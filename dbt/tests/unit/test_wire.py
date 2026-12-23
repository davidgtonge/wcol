import pytest

from dbt.adapters.wcol import wire
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Files, Iceberg, Model, Undeclared


def test_sources():
    built = {"shop.orders": ("_jobs/a/part.parquet",)}
    model = wire.source("shop.orders", Model("shop", "orders"), built, None)
    assert model == {"bucket": "output", "keys": ["_jobs/a/part.parquet"]}
    files = wire.source("raw.t", Files("lake", ("a",), (("day", "DATE"),)), {}, None)
    assert files == {"bucket": "lake", "keys": ["a"], "types": {"day": "DATE"}}
    iceberg = wire.source("raw.t", Iceberg(None, ("a", "b"), "t"), {}, "main")
    assert iceberg == {"iceberg": {"catalog": "main", "namespace": ["a", "b"], "table": "t"}}
    with pytest.raises(WcolError, match="iceberg_catalog"):
        wire.source("raw.t", Iceberg(None, "a", "t"), {}, None)
    with pytest.raises(WcolError, match="no meta.wcol"):
        wire.source("raw.t", Undeclared(), {}, None)


@pytest.mark.parametrize(
    "status, body, kind, expected",
    [
        (200, {"jobId": "a", "columns": ["n"], "rows": [[1]]}, "json", wire.Done(["n"], [[1]])),
        (200, {"state": "completed", "result": {"columns": ["n"], "rows": []}}, "json", wire.Done(["n"], [])),
        (202, {"jobId": "a", "state": "accepted"}, "parquet", wire.Pending()),
        (200, {"state": "running"}, "json", wire.Pending()),
        (200, {"state": "completed", "outputObjects": 1}, "parquet", wire.Done()),
        (200, {"state": "failed", "error": "bad", "errorClass": "bad_input"}, "parquet", wire.Failed("bad", "bad_input")),
        (400, {"error": "no", "errorClass": "refused"}, "json", wire.Failed("no", "refused")),
        (401, {"error": "unauthorized"}, "json", wire.Failed("unauthorized")),
    ],
)
def test_answers(status, body, kind, expected):
    assert wire.read_answer(status, body, kind) == expected


@pytest.mark.parametrize(
    "body",
    [{"state": "completed"}, {"columns": ["n"], "rows": [[1]], "truncated": True}],
)
def test_an_answer_without_all_its_rows_fails(body):
    assert isinstance(wire.read_answer(200, body, "json"), wire.Failed)


def test_column_types():
    rows = [[1, 1.5, "a", None, 1], [2, 2, "b", None, "9007199254740993"]]
    assert wire.column_types("abcde", rows) == ["BIGINT", "DOUBLE", "VARCHAR", "UNKNOWN", "VARCHAR"]


def test_a_refusal_is_explained():
    assert "cannot write the result of a join" in str(WcolError("plan job: a JOIN's Parquet export", "refused"))
