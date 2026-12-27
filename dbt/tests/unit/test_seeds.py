"""The query that makes a seed's table of its file."""

import pytest

from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Files, Model, references
from dbt.adapters.wcol.seeds import seed_query

SEED = Model("shop", "years")


def test_a_text_is_read_as_one_and_another_type_is_cast_to():
    types = {"zip": "varchar(5)", "ra\"te": "double"}
    sql = seed_query(SEED, "/seeds/years.csv", ["id", "zip", 'ra"te'], types)
    assert sql.startswith('select "id", "zip", cast("ra""te" as double) as "ra""te" from ')
    assert references(sql) == {"shop.years": Files("output", ("/seeds/years.csv",), (("zip", "VARCHAR"),))}


def test_a_header_that_would_be_taken_for_a_row_fails(tmp_path):
    pytest.importorskip("wcol")
    from dbt.adapters.wcol.local import Folder, LocalEngine
    from dbt.adapters.wcol.session import Session

    file = tmp_path / "years.csv"
    file.write_text("2025,2026\n1,2\n3,4\n")
    folder = Folder(tmp_path)
    session = Session(LocalEngine(folder), folder, "dbt")
    with pytest.raises(WcolError, match='unknown column "2025"'):
        session.build(SEED, seed_query(SEED, str(file), ["2025", "2026"], {}))
    assert session.tables("shop") == []
