import pytest

from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Files, Iceberg, Model, Undeclared, references, render, source_location
from dbt.adapters.wcol.relation import WcolRelation


@pytest.mark.parametrize(
    "location",
    [
        Model("shop", "orders"),
        Files("output", ("raw/a.parquet", "https://example.com/b*/c.parquet"), (("Day", "DATE"),)),
        Iceberg("main", ("sales", "eu"), "orders"),
        Iceberg(None, "sales", "orders"),
        Undeclared(),
    ],
)
def test_a_query_says_where_its_tables_are(location):
    sql = f"select * from {render('shop', 'orders', location)} where a = '*/'"
    assert references(sql) == {"shop.orders": location}
    # A location cannot end the comment it stands in.
    assert sql.split("*/", 1)[1].startswith('"shop.orders"')


def test_a_table_read_twice_is_one_source_and_two_places_for_a_name_are_refused():
    orders = render("shop", "orders", Model("shop", "orders"))
    assert list(references(f"{orders} {orders}")) == ["shop.orders"]
    with pytest.raises(WcolError, match="two different relations"):
        references(orders + render("shop", "orders", Files("output", ("a.parquet",))))


def test_source_meta():
    assert source_location(None, "raw", "t") == Undeclared()
    assert source_location({"key": "a.parquet"}, "raw", "t") == Files("output", ("a.parquet",))
    assert source_location({"iceberg": {}}, "raw", "t") == Iceberg(None, "raw", "t")


@pytest.mark.parametrize(
    "meta",
    [{}, {"key": "a", "keys": ["b"]}, {"keys": []}, {"keys": "a.parquet"}, {"key": "a", "buckt": "x"}, {"iceberg": {}, "key": "a"}],
)
def test_source_meta_that_is_not_right_is_refused(meta):
    with pytest.raises(WcolError):
        source_location(meta, "raw", "t")


def test_a_relation_renders_its_table():
    relation = WcolRelation.create(database="wcol", schema="shop", identifier="orders")
    assert references(str(relation)) == {"shop.orders": Model("shop", "orders")}
    assert str(relation).endswith('"shop.orders"')
    assert str(relation.without_identifier()) == '"shop"'
    assert "wcol" not in str(WcolRelation.create_ephemeral_from(type("Node", (), {"identifier": "paid"})()))
