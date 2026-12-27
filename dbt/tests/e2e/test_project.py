"""
`dbt build` and `dbt test` of a small project on each target, which the same tests hold to the
same answers:

- `local`: WCOL inside dbt, on a folder. It needs the `wcol` Python package.
- `cloudflare`: a local stand-in (`coordinator.ts`), the real coordinator, planner and nodes in one
  process, with something in place of the Worker's front and of R2's S3 API. It needs the
  repository's node_modules and built Wasm.
"""

import subprocess
from datetime import date, timedelta
from importlib.util import find_spec
from pathlib import Path

import pytest
from runs import HERE, TOKEN, copy_project, dbt

from dbt.adapters.wcol.client import Bucket, Coordinator
from dbt.adapters.wcol.cloudflare import CloudflareEngine
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Model, render
from dbt.adapters.wcol.session import Session

REPOSITORY = HERE.parents[2]
TSX = REPOSITORY / "node_modules/.bin/tsx"
WASM = REPOSITORY / "rust/target/wasm32-unknown-unknown/release"

cloudflare = pytest.param(
    "cloudflare",
    marks=pytest.mark.skipif(
        not (TSX.exists() and (WASM / "wcol_coordinator.wasm").exists() and (WASM / "wcol_node.wasm").exists()),
        reason="needs node_modules and the built Wasm",
    ),
)
local = pytest.param("local", marks=pytest.mark.skipif(not find_spec("wcol"), reason="needs the wcol Python package"))


@pytest.fixture(scope="module", params=[local, cloudflare])
def target(request, tmp_path_factory):
    """A target's profile, and a session on it."""
    if request.param == "local":
        yield on_this_machine(tmp_path_factory.mktemp("data"))
        return
    server = subprocess.Popen([TSX, HERE / "coordinator.ts"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        yield on_the_stand_in(f"http://127.0.0.1:{int(server.stdout.readline())}")
    finally:
        server.stdin.close()
        server.wait(timeout=30)


def on_the_stand_in(url):
    profile = {
        "url": url,
        "token": "{{ env_var('WCOL_API_TOKEN') }}",
        "bucket": "test-bucket",
        "s3_endpoint_url": url,
        "s3_access_key_id": "test",
        "s3_secret_access_key": "test",
        "schema": "shop",
        "iceberg_catalog": "main",
    }
    bucket = Bucket("test-bucket", url, "test", "test")
    return profile, Session(CloudflareEngine(Coordinator(url, TOKEN, 60), bucket), bucket, "dbt")


def on_this_machine(folder: Path):
    """The tables of `coordinator.ts`, in `folder` under the keys they have there."""
    import wcol

    from dbt.adapters.wcol.local import Folder, LocalEngine

    (folder / "raw").mkdir()
    statuses = ["new", "paid", "shipped"]
    days = [date(2026, 1, 1) + timedelta(day) for day in range(30)]
    orders = [f"{i},{i % 50},{i % 97},{statuses[i % 3]},{days[i % 30]}" for i in range(5000)]
    customers = [f"{i},name{i}" for i in range(50)]
    for name, header, lines in [("orders", "id,customer_id,amount,status,day", orders), ("customers", "id,name", customers)]:
        csv = folder / f"{name}.csv"
        csv.write_text("\n".join([header, *lines, ""]))
        wcol.query({"raw": csv}, "SELECT * FROM raw").write_parquet(folder / f"raw/{name}.parquet")
    kept = Folder(folder)
    return {"path": str(folder), "schema": "shop"}, Session(LocalEngine(kept), kept, "dbt")


@pytest.fixture(scope="module")
def project(target, tmp_path_factory):
    return copy_project("project", tmp_path_factory.mktemp("shop") / "project", target[0])


@pytest.fixture(scope="module")
def session(target):
    return target[1]


def rows(session, sql):
    return [list(row) for row in session.query(sql)[1].rows]


def table(name):
    return render("shop", name, Model("shop", name))


def test_debug_reaches_the_target(project):
    code, printed, _ = dbt(project, "debug")
    assert code == 0, printed


def test_build_makes_the_tables_and_passes_their_tests(project, session):
    code, printed, nodes = dbt(project, "build")
    assert code == 0, printed
    assert {status for status, _ in nodes.values()} == {"success", "pass"}, nodes
    assert {"stg_orders", "customers", "paid_by_customer", "status_by_day", "no_orders"} <= set(nodes)
    assert rows(session, f"select count(*) from {table('stg_orders')}") == [[5000]]
    paid = rows(session, f"select sum(orders), sum(total) from {table('paid_by_customer')}")
    assert paid == [[1667, sum(i % 97 for i in range(5000) if i % 3 == 1)]]
    assert rows(session, f"select count(*) from {table('no_orders')}") == [[0]]
    # Joins of two tables and of three.
    names = rows(session, f"select count(*), count(distinct name), sum(amount) from {table('orders_with_names')}")
    assert names == [[5000, 50, sum(i % 97 for i in range(5000))]]
    by_name = rows(session, f"select sum(orders), count(*) from {table('paid_by_name')}")
    assert by_name == [[1667, 50]]


def test_a_seed_is_a_table_on_this_machine(target, project, session):
    for _ in range(2):
        code, printed, nodes = dbt(project, "seed", "--show", seeds=True)
        if "path" not in target[0]:
            assert code == 1 and "does not support seeds on Cloudflare" in nodes["regions"][1], printed
            return
        assert code == 0 and "Nord" in printed, printed
        assert rows(session, f"select * from {table('regions')}") == [
            ["007", "Nord", date(2026, 1, 1), 1.5],
            ["12", "Süd, 1.", date(2026, 1, 2), 2.0],
            ["3", None, date(2026, 1, 3), None],
        ]


def test_a_model_reads_an_iceberg_source_on_cloudflare(target, project, session):
    code, printed, nodes = dbt(project, "run", "--select", "events_by_country", iceberg=True)
    if "path" in target[0]:
        assert "an Iceberg table, which a local target does not read" in nodes["events_by_country"][1]
        return
    if "without the iceberg feature" in nodes["events_by_country"][1]:
        pytest.skip("build the coordinator with iceberg first")
    assert code == 0, printed
    # 300 ids but one deleted.
    assert rows(session, f"select sum(events) from {table('events_by_country')}") == [[299]]


def test_a_test_that_fails_is_reported(project):
    code, printed, nodes = dbt(project, "test", "--select", "failing_statuses", failing=True)
    assert code == 1, printed
    assert nodes["failing_statuses"][0] == "fail"


def test_dbt_test_and_show_run_on_the_built_tables(project):
    code, printed, nodes = dbt(project, "test")
    assert code == 0, printed
    assert len(nodes) == 14 and {status for status, _ in nodes.values()} == {"pass"}, nodes
    join = "select c.name from {{ ref('paid_by_customer') }} p join {{ ref('customers') }} c on p.customer_id = c.id"
    code, printed, _ = dbt(project, "show", "--inline", join, "--limit", "3")
    assert code == 0 and "name" in printed, printed


def test_a_rebuild_replaces_a_table_and_a_failed_one_leaves_it(project, session):
    count = f"select count(*) from {table('stg_orders')}"
    code, printed, _ = dbt(project, "run", "--select", "stg_orders", min_amount=90)
    assert code == 0, printed
    built = rows(session, count)
    assert built == [[sum(1 for i in range(5000) if i % 97 >= 90)]]
    # A query that WCOL refuses: the build fails and the table is as before.
    code, printed, nodes = dbt(project, "run", "--select", "stg_orders", min_amount="0 and id > 'x'")
    assert code == 1 and nodes["stg_orders"][0] == "error", printed
    assert rows(session, count) == built


def test_the_unsupported_fails_and_says_why(project, session):
    code, printed, nodes = dbt(project, "build", "--exclude", "test_type:generic test_type:singular", refused=True)
    assert code == 1, printed
    for name, reason in {
        "a_view": "does not support views",
        "an_incremental": "incremental models",
        "an_iceberg_table": "cannot write them",
        "from_undeclared": "has no meta.wcol",
        "with_a_hook": "post",
        "a_snapshot": "snapshots",
    }.items():
        status, message = nodes[name]
        assert status == "error" and reason in message, (name, status, message)
    with pytest.raises(WcolError, match="is not built"):
        session.query(f"select * from {table('a_view')}")


def test_a_test_that_wcol_cannot_run_errors_with_wcols_reason(project):
    code, printed, nodes = dbt(project, "test", "--select", "float_keys quoted_numbers", refused_tests=True)
    assert code == 1, printed
    for name, reason in {"float_keys": "not an integer or text column", "quoted_numbers": "compared with a numeric column"}.items():
        status, message = nodes[name]
        assert status == "error" and reason in message, (name, status, message)


def test_a_unit_test_is_refused(project):
    code, printed, nodes = dbt(project, "test", "--select", "test_type:unit", refused_tests=True)
    assert code == 1, printed
    status, message = nodes["customers"]
    assert status == "error" and "does not support unit tests" in message, (nodes, printed)


def test_store_failures_is_refused(project):
    code, printed, nodes = dbt(project, "test", "--select", "customers", "stg_orders", "--store-failures")
    assert code == 1, printed
    assert all(status == "error" and "does not support `store_failures`" in message for status, message in nodes.values())


def test_docs_and_drop(project, session):
    code, printed, _ = dbt(project, "docs", "generate", "--empty-catalog")
    assert code == 0, printed
    session.drop(Model("shop", "no_orders"))
    assert "no_orders" not in session.tables("shop")
    assert session.objects.keys("dbt/tables/shop/no_orders/") == []


def test_no_table_needs_the_jobs_folder(session):
    names = session.tables("shop")
    assert "orders_with_names" in names
    session.objects.delete(session.objects.keys("_jobs/"))
    for name in names:
        rows(session, f"select count(*) from {table(name)}")
