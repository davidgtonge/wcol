"""SQL over Parquet and CSV files on disk, inside Python.

    import pyarrow, wcol

    answer = wcol.query({"hits": "hits.parquet"}, "SELECT COUNT(*) AS n FROM hits")
    table = pyarrow.table(answer)

An answer is read once: by any library that takes Arrow, or in a loop, a `dict` a row. Or it is
written to disk: `answer.write_parquet("totals.parquet")`.
"""

from __future__ import annotations

import importlib.util
import os
import threading
from collections.abc import Generator, Iterable, Mapping, Sequence
from typing import Any, Literal, NamedTuple, TypedDict, Union


def _open_library() -> None:
    """Open the engine's library in a thread that never ends, if this is not the main one.

    Its allocator, mimalloc 3.3, takes the thread that opens it for the process's main thread. Once
    that has ended, the system may give its number to a new thread, whose queries would then crash.
    """
    if threading.current_thread() is threading.main_thread():
        return
    import ctypes  # Which not every Python has.

    found = importlib.util.find_spec("._native", __package__)
    path = found.origin if found else None
    opened = threading.Event()

    def open_it() -> None:
        try:
            # Not an import: from Python 3.14 that waits for this module's own, which waits here.
            ctypes.CDLL(path)
        except OSError:
            pass  # The import below says why.
        finally:
            opened.set()
        threading.Event().wait()

    if path:
        threading.Thread(target=open_it, name="wcol", daemon=True).start()
        opened.wait()


_open_library()

from . import _native
from ._native import WcolError

__all__ = ["Answer", "Connection", "Table", "WcolError", "Written", "connect", "query"]

Path = Union[str, "os.PathLike[str]"]


class _Files(TypedDict):
    files: Path | Sequence[Path]


class Table(_Files, total=False):
    """A table whose files do not say what every column holds.

    `files` are paths of files, at most 128, which have the same columns. `types` names integer
    columns that hold days (`DATE`) or seconds (`TIMESTAMP_S`) since 1970, or of a CSV file only
    columns to read as text (`VARCHAR`).
    """

    types: Mapping[str, Literal["DATE", "TIMESTAMP_S", "VARCHAR"]]


Tables = Mapping[str, Union[Path, Sequence[Path], Table]]


def query(
    tables: Tables, sql: str, *, threads: int | None = None, memory: int | None = None
) -> Answer:
    """Ask `sql` of `tables`, each a file, a list of files or a `Table`, by its name in the SQL.

    Nothing runs until the answer is read, and it can be read once.

    `threads` run the query: by default one for each core. `memory` is how many bytes it may use:
    past it, a query writes to temporary files, or is refused if it cannot. By default that is a
    quarter of what the process may use. Each query has its own.
    """
    return Answer(_connection(tables, threads, memory, parts=4), sql)


def connect(
    tables: Tables, *, threads: int | None = None, memory: int | None = None
) -> Connection:
    """Keep `tables` open for many queries, which run one at a time, from any thread.

    The first query opens the files.

    `threads` and `memory` are as for `query`, but as only one query runs, `memory` is the limit for
    all of them together, and by default half of what the process may use.
    """
    return Connection(_connection(tables, threads, memory, parts=2))


class Connection:
    """Tables, and their queries, one at a time: what `connect` gives."""

    def __init__(self, native: _native.Connection) -> None:
        self._native = native

    def query(self, sql: str) -> Answer:
        """Ask `sql` of the tables, as they are when the answer is read.

        That is when it takes its turn: it waits until the answer that another thread reads has
        ended. A thread that is itself in the middle of an answer cannot wait for it, so there this
        is a `RuntimeError`.
        """
        return Answer(self._native, sql)

    def close(self) -> None:
        """Take no more queries, and close the files once the answer being read has ended.

        An answer first read after this fails with `WCOL_CLOSED`.
        """
        self._native.close()

    def __enter__(self) -> Connection:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class Written(NamedTuple):
    """What `Answer.write_parquet` wrote."""

    rows: int
    bytes: int
    files: int


class Answer:
    """A query's answer, which can be read once. A reader that ends early stops the query."""

    def __init__(self, connection: _native.Connection, sql: str) -> None:
        if not isinstance(sql, str):
            raise TypeError("The SQL must be a string.")
        self._sql = sql
        # Where the answer is to come from, then the answer itself, then nothing: it was read.
        self._source: _native.Connection | _native.Reading | None = connection

    def _reading(self) -> _native.Reading:
        """The answer, its query having started."""
        if isinstance(self._source, _native.Connection):
            self._source = self._source.ask(self._sql)
        if self._source is None:
            raise RuntimeError("This answer was read before: call query() again.")
        return self._source

    @property
    def columns(self) -> list[str]:
        """The columns' names, as a row's `dict` has them. An answer of no rows has them too."""
        return _distinct(self._reading().names)

    def write_parquet(self, to: Path) -> Written:
        """Write the answer to `to` as a Parquet file, or as a folder of them if it ends in `/`.

        `to` must be new, and the folder it goes in must be there. It appears once it is whole: if
        the query fails or is stopped, nothing is left. With `ORDER BY`, a folder's files are in the
        order of their names.
        """
        connection = self._source
        if not isinstance(connection, _native.Connection):
            raise RuntimeError("This answer was read before: call query() again.")
        self._source = None
        return Written(*connection.export(self._sql, os.fspath(to)))

    def __arrow_c_schema__(self) -> object:
        """The answer's columns, for a library that looks at them first, as DuckDB does."""
        return self._reading().schema()

    def __arrow_c_stream__(self, requested_schema: object = None) -> object:
        """The answer as Arrow record batches, for `pyarrow.table(answer)` and its like."""
        reading, self._source = self._reading(), None
        return reading.stream()

    def __iter__(self) -> Generator[dict[str, Any], None, None]:
        """The answer a row at a time, by column name: the second column named `a` is `a:1`."""
        batches, self._source = self._reading(), None
        names = _distinct(batches.names)
        for columns in batches:
            for values in zip(*columns):
                yield dict(zip(names, values))


def _connection(
    tables: Tables, threads: int | None, memory: int | None, parts: int
) -> _native.Connection:
    if not tables:
        raise ValueError("A query reads at least one table.")
    for name, value in {"threads": threads, "memory": memory}.items():
        if value is not None and not (isinstance(value, int) and value > 0):
            raise ValueError(f"{name} must be a whole number above 0.")
    named = [(name, *_files(table)) for name, table in tables.items()]
    return _native.Connection(named, threads, memory, parts)


def _files(given: Path | Sequence[Path] | Table) -> tuple[list[str], Mapping[str, str]]:
    table: Table = given if isinstance(given, Mapping) else {"files": given}
    files = table["files"]
    paths = [files] if isinstance(files, (str, os.PathLike)) else files
    return [os.fspath(path) for path in paths], table.get("types", {})


def _distinct(names: Iterable[str]) -> list[str]:
    """A name for each column, as a `dict` holds one of each."""
    taken: dict[str, None] = {}
    for name in names:
        own, n = name, 1
        while own in taken:
            own, n = f"{name}:{n}", n + 1
        taken[own] = None
    return list(taken)
