# The extension module (`rust/wcol-python`), for `__init__.py` alone.

from collections.abc import Iterator, Mapping
from typing import Any

class WcolError(Exception):
    """Why a query failed: `code` says what kind of failure it is.

    - `WCOL_REFUSED`: WCOL does not run this SQL, or not within this memory.
    - `WCOL_BAD_INPUT`: a file or column that is not there, data that is not valid, or text that
      is not SQL.
    - `WCOL_RETRYABLE`: the machine failed it, such as a full disk, or a file was written to
      meanwhile: it may work another time.
    - `WCOL_CLOSED`: the connection was closed before this query was read.
    - `WCOL_BUG`: a fault in WCOL.
    """

    code: str

class Connection:
    def __new__(
        cls,
        tables: list[tuple[str, list[str], Mapping[str, str]]],
        threads: int | None,
        memory: int | None,
        parts: int,
        s3: bool,
    ) -> Connection: ...
    def ask(self, sql: str) -> Reading: ...
    def export(self, sql: str, to: str) -> tuple[int, int, int]: ...
    def close(self) -> None: ...

class Reading(Iterator[list[list[Any]]]):
    names: list[str]
    def schema(self) -> object: ...
    def stream(self) -> object: ...
    def __next__(self) -> list[list[Any]]: ...
