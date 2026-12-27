"""What only a target on this machine has: files, a folder, and runs that end or meet in it."""

import json
import shutil
import time
from datetime import date
from importlib.util import find_spec

import pytest
from runs import HERE, copy_project, dbt, start

if not find_spec("wcol"):
    pytest.skip("needs the wcol Python package", allow_module_level=True)

from dbt.adapters.wcol.local import Folder, LocalEngine
from dbt.adapters.wcol.refs import Model, render
from dbt.adapters.wcol.session import Session

HITS = HERE.parents[2] / "data/hits_subset_500k.parquet"
SCHEMA = "web"
DAY = date(2013, 7, 15)
# The three users with the most views of each region that has a name.
TOP = [
    ("Here", 5705194083846317709, 532, 1, DAY),
    ("Here", 1255670918595536705, 482, 2, DAY),
    ("Here", 38575348285873298, 457, 3, DAY),
    ("There", 4885305169967046117, 516, 1, DAY),
    ("There", 2228761275474302395, 311, 2, DAY),
    ("There", 6154413587670160588, 302, 3, DAY),
    ("Yonder", 1257144732630861346, 524, 1, DAY),
    ("Yonder", 775643969820522877, 490, 2, DAY),
    ("Yonder", 4591583749938115242, 342, 3, DAY),
]


@pytest.fixture(scope="module")
def data(tmp_path_factory):
    data = tmp_path_factory.mktemp("hits") / "data"
    (data / "raw").mkdir(parents=True)
    (data / "raw/regions.csv").write_text("id,name\n229,Here\n2,There\n1,Yonder\n")
    return data


@pytest.fixture(scope="module")
def project(data):
    # The path is relative to the project, wherever dbt is started.
    return copy_project("hits", data.parent / "project", {"path": "../data", "schema": SCHEMA})


def run(project, *args, **options):
    return dbt(project, *args, hits=str(HITS), **options)


def rows(data, name, columns="*", rest=""):
    folder = Folder(data)
    sql = f"select {columns} from {render(SCHEMA, name, Model(SCHEMA, name))} {rest}"
    return [tuple(row) for row in Session(LocalEngine(folder), folder, "dbt").query(sql)[1].rows]


def files(data):
    """Every file under the adapter's folder, hidden ones too."""
    return {path.relative_to(data).as_posix() for path in (data / "dbt").rglob("*") if path.is_file()}


def named(data):
    """The files that an entry names."""
    entries = [json.loads(path.read_text()) for path in (data / "dbt/catalog").rglob("*.json")]
    return {file for entry in entries for file in entry["files"]}


def test_a_chain_of_models_has_duckdbs_answers(project, data, tmp_path):
    code, printed, nodes = run(project, "build", cwd=tmp_path)
    assert code == 0, printed
    assert {status for status, _ in nodes.values()} == {"success", "pass"}, nodes
    assert rows(data, "sizes", rest="order by files") == [("once", 500_000), ("twice", 1_000_000)]
    # What DuckDB 2.0.1 answers to the same SQL, as is `TOP`.
    assert rows(data, "users", "count(*), sum(views), sum(pages), max(views)") == [(34_628, 500_000, 176_198, 532)]
    assert rows(data, "ranked_users", "sum(place * views), sum(region_views)") == [(672_601_862, 3_752_199_569)]
    assert rows(data, "top_users", rest="order by region, place") == TOP


def test_the_folder_can_be_moved(project, data, tmp_path):
    shutil.copytree(data, tmp_path / "moved")
    assert rows(tmp_path / "moved", "sizes", rest="order by files") == rows(data, "sizes", rest="order by files")
    entry = json.loads((data / "dbt/catalog/web/sizes.json").read_text())
    assert all(file.startswith("dbt/tables/web/sizes/") for file in entry["files"])


def test_a_run_that_is_killed_leaves_the_table_and_nothing_that_is_read(project, data):
    before = rows(data, "stg_hits", "count(*), sum(id)")
    built = files(data)
    running = start(project, "run", "--select", "stg_hits", hits=str(HITS))
    # Its parts are being written.
    while not (written := files(data) - built):
        assert running.poll() is None, running.communicate()
        time.sleep(0.001)
    running.kill()
    running.communicate()
    assert not written & named(data)
    assert rows(data, "stg_hits", "count(*), sum(id)") == before
    code, printed, _ = run(project, "run", "--select", "stg_hits")
    assert code == 0, printed
    assert rows(data, "stg_hits", "count(*), sum(id)") == before


def test_two_runs_at_once_leave_whole_tables_of_one_or_the_other(project, data):
    both = [start(project, "run", output=f"target-{n}", hits=str(HITS)) for n in range(2)]
    for running in both:
        printed, _ = running.communicate(timeout=120)
        assert running.returncode == 0, printed
    assert named(data) <= files(data)
    assert rows(data, "sizes", rest="order by files") == [("once", 500_000), ("twice", 1_000_000)]
    assert rows(data, "top_users", rest="order by region, place") == TOP


def test_a_folder_that_is_not_there_is_an_error(project):
    code, printed, _ = run(copy_project("hits", project.parent / "lost", {"path": "nowhere", "schema": SCHEMA}), "build")
    assert code != 0
    assert f"the profile's path is {project.parent.resolve() / 'lost/nowhere'}, and there is no such folder" in printed
