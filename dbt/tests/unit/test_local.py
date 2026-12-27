"""A target on this machine: what is kept in its folder, and what is never touched."""

import os
from concurrent.futures import ThreadPoolExecutor

import pytest

wcol = pytest.importorskip("wcol")

from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.local import Folder, LocalEngine
from dbt.adapters.wcol.refs import Files, Iceberg, Model, render
from dbt.adapters.wcol.session import Session

ORDERS = Model("shop", "orders")


@pytest.fixture
def root(tmp_path):
    root = tmp_path / "data"
    (root / "raw").mkdir(parents=True)
    (root / "raw/orders.csv").write_text("id,day,note\n1,2026-01-01,a\n2,2026-01-02,b\n")
    return root


def session(root):
    folder = Folder(root)
    return Session(LocalEngine(folder), folder, "dbt")


def select(what="*", source=Files("output", ("raw/orders.csv",))):
    return f"select {what} from {render('raw', 'orders', source)}"


def rows(root, table, what="*"):
    _, answer = session(root).query(f"select {what} from {render(table.schema, table.identifier, table)}")
    return answer.rows


def everything(folder):
    return {path.relative_to(folder).as_posix() for path in folder.rglob("*")}


def outside(root):
    """What is beside the adapter's own folder, with what the files hold."""
    paths = [path for path in root.parent.rglob("*") if path.is_file() and root / "dbt" not in path.parents]
    return {path: path.read_bytes() for path in paths}


def test_a_model_of_no_rows_keeps_its_columns_and_types(root):
    built = session(root).build(ORDERS, select() + " where id > 9")
    assert built.files >= 1
    later = Model("shop", "later")
    session(root).build(later, f"select id + 1 as next, day from {render('shop', 'orders', ORDERS)} where day > '2026-01-01'")
    _, answer = session(root).query(f"select * from {render('shop', 'later', later)}")
    assert (answer.columns, answer.rows) == (["next", "day"], [])


def test_nothing_outside_the_adapters_folder_is_written_or_deleted(root):
    # What a name or an entry that led out of the folder would reach.
    (root / "orders.json").write_text("{}")
    (root.parent / "orders.json").write_text("{}")
    before = outside(root)
    absolute = Files("output", (str(root / "raw/orders.csv"),))
    for _ in range(3):
        session(root).build(ORDERS, select(source=absolute))
    for table in [
        Model("..", "orders"),
        Model("../..", "orders"),
        Model("shop", "../../../orders"),
        Model(str(root), "orders"),
        Model("shop", str(root / "orders")),
        Model("", "orders"),
        Model("shop", ""),
        Model("shop\\..", "orders"),
    ]:
        for act in (lambda: session(root).drop(table), lambda: session(root).build(table, select())):
            with pytest.raises(WcolError, match="cannot name a schema or table"):
                act()
    session(root).drop(ORDERS)
    assert outside(root) == before
    assert not [path for path in (root / "dbt").rglob("*") if path.is_file()]


def test_names_that_differ_only_in_case_do_not_share_a_table(root):
    session(root).build(ORDERS, select("id"))
    kept = everything(root)
    for other in (Model("shop", "Orders"), Model("Shop", "customers")):
        with pytest.raises(WcolError, match="differ only in case"):
            session(root).build(other, select("day"))
    with pytest.raises(WcolError, match="differ only in case"):
        rows(root, Model("shop", "ORDERS"))
    assert everything(root) == kept
    # Once the one is dropped, the other has the name.
    session(root).drop(ORDERS)
    session(root).build(Model("shop", "Orders"), select("id"))
    assert sorted(rows(root, Model("shop", "Orders"))) == [(1,), (2,)]


def test_an_entry_that_cannot_be_written_leaves_the_old_one(root, monkeypatch):
    folder = Folder(root)
    folder.write("dbt/a.json", "old")

    def fails(*_):
        raise OSError(28, "No space left on device", "a.json")

    monkeypatch.setattr(os, "replace", fails)
    with pytest.raises(WcolError, match="cannot write a.json: No space left"):
        folder.write("dbt/a.json", "new")
    assert folder.read("dbt/a.json") == "old"
    assert everything(root / "dbt") == {"a.json"}


def test_an_entry_is_read_whole_as_it_is_replaced(root):
    folder = Folder(root)
    texts = {letter * 100_000 for letter in "ab"}
    folder.write("dbt/a.json", "a" * 100_000)
    with ThreadPoolExecutor(2) as pool:
        written = [pool.submit(folder.write, "dbt/a.json", text) for text in [*texts] * 50]
        while not all(write.done() for write in written):
            assert folder.read("dbt/a.json") in texts
        for write in written:
            write.result()
    assert folder.keys("dbt/") == ["dbt/a.json"]


def test_queries_of_many_threads_all_have_their_answers(root):
    with ThreadPoolExecutor(8) as pool:
        tables = [Model("shop", f"t{n}") for n in range(16)]
        list(pool.map(lambda table: session(root).build(table, select()), tables))
        counts = pool.map(lambda table: rows(root, table, "count(*)"), tables)
        assert list(counts) == [[(2,)]] * 16


def test_a_cancelled_engine_starts_no_more_queries(root):
    one = session(root)
    one.query(select())
    one.engine.cancel()
    with pytest.raises(WcolError, match="cancelled"):
        one.query(select())


@pytest.mark.parametrize(
    "source, message",
    [
        (Files("lake", ("a.parquet",)), "in the bucket lake"),
        (Iceberg("main", "db", "t"), "does not read"),
        (Files("output", ("raw/orders.csv", "s3://lake/orders.parquet")), "`sources_in_s3: true`"),
        (Files("output", ("HTTPS://example.com/orders.parquet?signature=x",)), "not on this machine[^=]*$"),
        (Files("output", ("raw/*.csv",)), r"raw[/\\]\*\.csv"),
        (Files("output", ("raw/orders.csv",), (("id", "TIME"),)), "types.id must be"),
    ],
)
def test_a_source_that_is_not_here_is_told_of(root, source, message):
    with pytest.raises(WcolError, match=message):
        session(root).query(select(source=source))


def test_a_url_is_no_source_in_s3(root):
    folder = Folder(root)
    source = Files("output", ("https://example.com/orders.parquet?signature=x",))
    with pytest.raises(WcolError, match="a file at a URL is not read[^=]*$"):
        Session(LocalEngine(folder, sources_in_s3=True), folder, "dbt").query(select(source=source))


def test_a_failure_has_its_class(root):
    with pytest.raises(WcolError, match='unknown column "nope" .*bad_input') as raised:
        session(root).query(select("nope"))
    assert raised.value.error_class == "bad_input"
