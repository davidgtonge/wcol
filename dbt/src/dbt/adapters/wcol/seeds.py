"""A seed as a query of its CSV file, whose answer is its table. Pure: no I/O."""

from typing import Mapping, Sequence

from dbt.adapters.wcol.refs import DEFAULT_BUCKET, Files, Model, render

_TEXTS = ("varchar", "text", "string", "char")


def seed_query(table: Model, path: str, columns: Sequence[str], types: Mapping[str, str]) -> str:
    """
    The rows of the file at `path`, whose header names `columns`. Each is named here, as WCOL may
    take a header of numbers or dates for a row: the query then fails, and counts nothing wrong.
    """
    texts = {column for column, ty in types.items() if ty.split("(")[0].strip().lower() in _TEXTS}
    # Read as text, and not cast to it: a cast of what was read as a number loses `1.50`.
    file = Files(DEFAULT_BUCKET, (path,), tuple(sorted((column, "VARCHAR") for column in texts)))
    cast = {column: ty for column, ty in types.items() if column not in texts}
    listed = [f"cast({_quoted(name)} as {cast[name]}) as {_quoted(name)}" if name in cast else _quoted(name) for name in columns]
    return f"select {', '.join(listed)} from {render(table.schema, table.identifier, file)}"


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'
