"""
`dbt build` and `dbt test` of a small project against a local WCOL (`coordinator.ts`): the
real coordinator, planner and nodes in one process, with a stand-in for the Worker's front and
for R2's S3 API. It needs the repository's node_modules and built Wasm.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from dbt.adapters.wcol.client import Bucket, Coordinator
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Model, render
from dbt.adapters.wcol.session import Session

HERE = Path(__file__).parent
REPOSITORY = HERE.parents[2]
TSX = REPOSITORY / "node_modules/.bin/tsx"
WASM = REPOSITORY / "rust/target/wasm32-unknown-unknown/release"
DBT = Path(sys.executable).parent / "dbt"
TOKEN = "local-test-token"

pytestmark = pytest.mark.skipif(
    not (TSX.exists() and (WASM / "wcol_coordinator.wasm").exists() and (WASM / "wcol_node.wasm").exists()),
    reason="needs node_modules and the built Wasm",
)


@pytest.fixture(scope="module")
def url():
    server = subprocess.Popen([TSX, HERE / "coordinator.ts"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        yield f"http://127.0.0.1:{int(server.stdout.readline())}"
    finally:
        server.stdin.close()
        server.wait(timeout=30)


@pytest.fixture(scope="module")
def project(url, tmp_path_factory):
    root = tmp_path_factory.mktemp("shop")
    shutil.copytree(HERE / "project", root, dirs_exist_ok=True)
    target = {
        "type": "wcol",
        "url": url,
        "token": "{{ env_var('WCOL_API_TOKEN') }}",
        "bucket": "test-bucket",
        "s3_endpoint_url": url,
        "s3_access_key_id": "test",
        "s3_secret_access_key": "test",
        "schema": "shop",
        "iceberg_catalog": "main",
        "threads": 4,
    }
    # JSON is YAML.
    (root / "profiles.yml").write_text(json.dumps({"wcol_shop": {"target": "wcol", "outputs": {"wcol": target}}}))
    return root


def dbt(project, *args, **variables):
    """Run dbt. The process, and each node's status and message by name."""
    results = project / "target/run_results.json"
    results.unlink(missing_ok=True)
    command = [DBT, "--no-use-colors", *args, "--project-dir", project, "--profiles-dir", project]
    if variables:
        command += ["--vars", json.dumps(variables)]
    env = {**os.environ, "WCOL_API_TOKEN": TOKEN, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    ran = subprocess.run(command, cwd=project, env=env, capture_output=True, text=True, timeout=120)
    nodes = {}
    if results.exists():
        for result in json.loads(results.read_text())["results"]:
            kind, _, name = result["unique_id"].split(".")[:3]
            nodes[name if kind != "source" else result["unique_id"]] = (result["status"], result["message"] or "")
    return ran, nodes


@pytest.fixture(scope="module")
def session(url):
    return Session(Coordinator(url, TOKEN, 60), Bucket("test-bucket", url, "test", "test"), "dbt")


def rows(session, sql):
    return [list(row) for row in session.query(sql)[1].rows]


def table(name):
    return render("shop", name, Model("shop", name))


def test_debug_reaches_the_coordinator_and_the_bucket(project):
    ran, _ = dbt(project, "debug")
    assert ran.returncode == 0, ran.stdout


def test_build_makes_the_tables_and_passes_their_tests(project, session):
    ran, nodes = dbt(project, "build")
    assert ran.returncode == 0, ran.stdout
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


def test_a_model_reads_an_iceberg_source(project, session):
    ran, nodes = dbt(project, "run", "--select", "events_by_country", iceberg=True)
    if "without the iceberg feature" in nodes["events_by_country"][1]:
        pytest.skip("build the coordinator with iceberg first")
    assert ran.returncode == 0, ran.stdout
    # 300 ids but one deleted.
    assert rows(session, f"select sum(events) from {table('events_by_country')}") == [[299]]


def test_a_test_that_fails_is_reported(project):
    ran, nodes = dbt(project, "test", "--select", "failing_statuses", failing=True)
    assert ran.returncode == 1, ran.stdout
    assert nodes["failing_statuses"][0] == "fail"


def test_dbt_test_and_show_run_on_the_built_tables(project):
    ran, nodes = dbt(project, "test")
    assert ran.returncode == 0, ran.stdout
    assert len(nodes) == 14 and {status for status, _ in nodes.values()} == {"pass"}, nodes
    join = "select c.name from {{ ref('paid_by_customer') }} p join {{ ref('customers') }} c on p.customer_id = c.id"
    ran, _ = dbt(project, "show", "--inline", join, "--limit", "3")
    assert ran.returncode == 0 and "name" in ran.stdout, ran.stdout


def test_a_rebuild_replaces_a_table_and_a_failed_one_leaves_it(project, session):
    count = f"select count(*) from {table('stg_orders')}"
    ran, _ = dbt(project, "run", "--select", "stg_orders", min_amount=90)
    assert ran.returncode == 0, ran.stdout
    built = rows(session, count)
    assert built == [[sum(1 for i in range(5000) if i % 97 >= 90)]]
    # A query that WCOL refuses: the build fails and the table is as before.
    ran, nodes = dbt(project, "run", "--select", "stg_orders", min_amount="0 and id > 'x'")
    assert ran.returncode == 1 and nodes["stg_orders"][0] == "error", ran.stdout
    assert rows(session, count) == built


def test_the_unsupported_fails_and_says_why(project, session):
    ran, nodes = dbt(project, "build", "--exclude", "test_type:generic test_type:singular", refused=True)
    assert ran.returncode == 1, ran.stdout
    for name, reason in {
        "a_view": "does not support views",
        "an_incremental": "incremental models",
        "an_iceberg_table": "cannot write them",
        "from_undeclared": "has no meta.wcol",
        "with_a_hook": "post",
        "a_seed": "does not support seeds",
        "a_snapshot": "snapshots",
    }.items():
        status, message = nodes[name]
        assert status == "error" and reason in message, (name, status, message)
    with pytest.raises(WcolError, match="is not built"):
        session.query(f"select * from {table('a_view')}")


def test_a_test_that_wcol_cannot_run_errors_with_wcols_reason(project):
    ran, nodes = dbt(project, "test", "--select", "float_keys quoted_numbers", refused_tests=True)
    assert ran.returncode == 1, ran.stdout
    for name, reason in {"float_keys": "not an integer or text column", "quoted_numbers": "compared with a numeric column"}.items():
        status, message = nodes[name]
        assert status == "error" and reason in message, (name, status, message)


def test_a_unit_test_is_refused(project):
    ran, nodes = dbt(project, "test", "--select", "test_type:unit", refused_tests=True)
    assert ran.returncode == 1, ran.stdout
    status, message = nodes["customers"]
    assert status == "error" and "does not support unit tests" in message, (nodes, ran.stdout)


def test_store_failures_is_refused(project):
    ran, nodes = dbt(project, "test", "--select", "customers", "stg_orders", "--store-failures")
    assert ran.returncode == 1, ran.stdout
    assert all(status == "error" and "does not support `store_failures`" in message for status, message in nodes.values())


def test_docs_and_drop(project, session):
    ran, _ = dbt(project, "docs", "generate", "--empty-catalog")
    assert ran.returncode == 0, ran.stdout
    session.drop(Model("shop", "no_orders"))
    assert "no_orders" not in session.tables("shop")
    assert session.bucket.keys("dbt/tables/shop/no_orders/") == []


def test_no_table_needs_the_jobs_folder(session):
    names = session.tables("shop")
    assert "orders_with_names" in names
    session.bucket.delete(session.bucket.keys("_jobs/"))
    for name in names:
        rows(session, f"select count(*) from {table(name)}")
