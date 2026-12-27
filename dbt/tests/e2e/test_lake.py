"""`dbt build` of a model whose source is in S3, or what stands in for it here (`python/tests/s3.py`)."""

import shutil
import sys

import pytest
from runs import HERE, copy_project, dbt

wcol = pytest.importorskip("wcol")

from dbt.adapters.wcol.local import Folder, LocalEngine
from dbt.adapters.wcol.refs import Model, render
from dbt.adapters.wcol.session import Session

REPOSITORY = HERE.parents[2]
HITS = REPOSITORY / "data/hits_subset_500k.parquet"
sys.path.append(str(REPOSITORY / "python/tests"))
from s3 import KEY, SECRET, serve


@pytest.fixture
def bucket(monkeypatch):
    with serve() as bucket:
        bucket.only(monkeypatch)
        bucket.files["lake/visits 1.parquet"] = HITS
        yield bucket


def test_a_model_of_a_source_in_s3_is_built_here_if_the_profile_allows_it(bucket, tmp_path):
    folder = tmp_path / "data"
    (folder / "raw").mkdir(parents=True)
    shutil.copy(HITS, folder / "raw/visits.parquet")
    target = {"path": str(folder), "schema": "shop"}

    code, printed, nodes = dbt(copy_project("lake", tmp_path / "off", target), "build")
    status, message = nodes["visits_by_region"]
    assert (code, status) == (1, "error") and "`sources_in_s3: true`" in message, printed
    assert bucket.asked == []

    code, printed, nodes = dbt(copy_project("lake", tmp_path / "on", {**target, "sources_in_s3": True}), "build", "--debug")
    assert code == 0 and nodes["visits_by_region"][0] == "success", printed
    assert KEY not in printed and SECRET not in printed
    assert {name for name, _ in bucket.asked} == {"lake/visits 1.parquet"}
    kept = Folder(folder)
    table = render("shop", "visits_by_region", Model("shop", "visits_by_region"))
    # What was built is read without S3.
    _, answer = Session(LocalEngine(kept), kept, "dbt").query(f"select sum(visits), count(*) from {table}")
    regions = next(iter(wcol.query({"t": HITS}, "SELECT COUNT(DISTINCT RegionID) AS n FROM t")))["n"]
    assert [tuple(row) for row in answer.rows] == [(1_000_000, regions)]
