"""
The two things a target gives the adapter: an `Engine`, which runs queries, and `Objects`, which
keep small texts and files by key. `session` does the rest, once for every target.
"""

from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Iterable, List, Mapping, Optional, Protocol, Sequence, Tuple, Union
from uuid import UUID

from dbt.adapters.wcol.refs import Files, Iceberg

# A query's tables, by the names it calls them.
Tables = Mapping[str, Union[Files, Iceberg]]


@dataclass(frozen=True)
class Rows:
    """A query's answer."""

    columns: Sequence[str] = ()
    rows: Sequence[Sequence[Any]] = ()


class Engine(Protocol):
    """Runs a query over `tables`. `run_id` is a new name, for it alone."""

    def query(self, run_id: str, tables: Tables, sql: str) -> Rows: ...

    def export(self, run_id: str, tables: Tables, sql: str, folder: str) -> Tuple[str, ...]:
        """
        Write the answer as Parquet to `folder`, which is new: the keys of its files, in the
        rows' order. If it fails, nothing that it wrote is read.
        """
        ...

    def check(self) -> None:
        """Raise what is wrong, if queries cannot be run."""
        ...

    def cancel(self) -> None:
        """Start no more queries."""
        ...


class Objects(Protocol):
    """Texts and files, by keys whose parts `/` separates."""

    def read(self, key: str) -> Optional[str]:
        """A text, or None when there is none."""
        ...

    def write(self, key: str, text: str) -> None:
        """Put `text` at `key` in one step: a reader has the old text or the new one."""
        ...

    def delete(self, keys: Iterable[str]) -> None: ...

    def keys(self, prefix: str) -> List[str]:
        """The keys under `prefix`, which ends in `/`."""
        ...


_TYPES = [
    ({bool}, "BOOLEAN"),
    ({int}, "BIGINT"),
    ({int, float}, "DOUBLE"),
    ({Decimal}, "DECIMAL"),
    ({date}, "DATE"),
    ({time}, "TIME"),
    ({datetime}, "TIMESTAMP"),
    ({UUID}, "UUID"),
    ({bytes}, "BLOB"),
]


def column_types(answer: Rows) -> List[str]:
    """
    Each column's type as far as its values tell. Those of a job's JSON tell less: a date, a time
    and a whole number past 2^53 arrive as text, and a boolean as a number.
    """

    def column_type(index: int) -> str:
        kinds = {type(row[index]) for row in answer.rows if row[index] is not None}
        if not kinds:
            return "UNKNOWN"
        return next((name for types, name in _TYPES if kinds <= types), "VARCHAR")

    return [column_type(index) for index in range(len(answer.columns))]
