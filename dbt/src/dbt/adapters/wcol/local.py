"""WCOL inside dbt's process, over files in a folder of this machine."""

import os
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Dict, Iterable, Iterator, List, Optional, Tuple, TypeVar, Union

from dbt.adapters.wcol.engine import Rows, Tables
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import DEFAULT_BUCKET, Files, Iceberg

try:
    import wcol
except ImportError as error:
    raise WcolError(
        f"a target with a `path` needs the `wcol` Python package, and cannot import it: {error}. "
        "https://github.com/davidgtonge/wcol/blob/main/docs/python.md says how to install it"
    ) from error

T = TypeVar("T")

# Windows does not replace a file that another process has open, or open one that is being replaced.
_TRIES = 40
_PAUSE = 0.025


def _retried(act: Callable[[], T]) -> T:
    for _ in range(_TRIES if os.name == "nt" else 0):
        try:
            return act()
        except PermissionError:
            time.sleep(_PAUSE)
    return act()


class Folder:
    """`root` as `Objects`. A key is a path in it, with `/` on Windows too."""

    # Between the look for another name and the write of this one.
    _writing = threading.Lock()

    def __init__(self, root: Path):
        self.root = root

    def read(self, key: str) -> Optional[str]:
        path = self.own(key)
        try:
            return _retried(lambda: path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except OSError as error:
            raise _failed("read", error) from error

    def write(self, key: str, text: str) -> None:
        with self._writing:
            path = self.own(key)
            # Hidden, so that `keys` leaves it out if the process ends before it has its name.
            unfinished = path.with_name(f".{path.name}.{uuid.uuid4().hex}")
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                with open(unfinished, "x", encoding="utf-8") as file:
                    file.write(text)
                    file.flush()
                    # Or a power cut could leave an empty file with the name.
                    os.fsync(file.fileno())
                _retried(lambda: os.replace(unfinished, path))
            except OSError as error:
                unfinished.unlink(missing_ok=True)
                raise _failed("write", error) from error

    def delete(self, keys: Iterable[str]) -> None:
        for key in keys:
            path = self.root / key
            try:
                path.unlink(missing_ok=True)
            except OSError as error:
                raise _failed("delete", error) from error
            try:
                path.parent.rmdir()
            except OSError:
                pass  # It holds something else, or another process removed it.

    def keys(self, prefix: str) -> List[str]:
        found = []
        for folder, folders, files in os.walk(self.root / prefix):
            folders[:] = [name for name in folders if not name.startswith(".")]
            found += [Path(folder, name) for name in files if not name.startswith(".")]
        return sorted(path.relative_to(self.root).as_posix() for path in found)

    def own(self, key: str) -> Path:
        """
        The path of `key`, which the adapter writes. Names that differ only in case are one file on
        macOS and Windows, so where there is a file under the one, the other is refused.
        """
        path = self.root
        for part in key.rstrip("/").split("/"):
            for name in _names(path):
                if name != part and name.casefold() == part.casefold() and _holds_files(path / name):
                    raise WcolError(
                        f"{path / part}: {name} is there already, and names that differ only in case "
                        "are one file on macOS and Windows. Give the model another name or alias, "
                        "or delete the other's files if it is no longer built"
                    )
            path = path / part
        return path


def _names(folder: Path) -> List[str]:
    try:
        return os.listdir(folder)
    except (FileNotFoundError, NotADirectoryError):
        return []


def _holds_files(path: Path) -> bool:
    return path.is_file() or any(files for _, _, files in os.walk(path))


def _failed(action: str, error: OSError) -> WcolError:
    return WcolError(f"cannot {action} {error.filename}: {error.strerror}")


class LocalEngine:
    """
    Two queries at once, however many threads dbt asks them from: each has every core and the
    quarter of the memory that `wcol.query` takes, so together they hold to half. One at a time
    took half as long again, as a small query does not keep every core busy, and a share of the
    cores for each would slow a model that is built alone.
    """

    _turns = threading.BoundedSemaphore(2)

    def __init__(self, folder: Folder, sources_in_s3: bool = False):
        self._folder = folder
        self._sources_in_s3 = sources_in_s3
        self._cancelled = False

    def query(self, run_id: str, tables: Tables, sql: str) -> Rows:
        with self._asked(tables, sql) as answer:
            return Rows(answer.columns, [tuple(row.values()) for row in answer])

    def export(self, run_id: str, tables: Tables, sql: str, folder: str) -> Tuple[str, ...]:
        with self._asked(tables, sql) as answer:
            to = self._folder.own(folder)
            try:
                to.parent.mkdir(parents=True, exist_ok=True)
            except OSError as error:
                raise _failed("make", error) from error
            answer.write_parquet(f"{to}/")
        return tuple(self._folder.keys(folder))

    def check(self) -> None:
        """Importing `wcol` has shown that it runs here."""

    def cancel(self) -> None:
        self._cancelled = True

    @contextmanager
    def _asked(self, tables: Tables, sql: str) -> Iterator["wcol.Answer"]:
        named: Dict[str, wcol.Table] = {name: self._table(name, table) for name, table in tables.items()}
        with self._turns:
            if self._cancelled:
                raise WcolError("cancelled before it ran")
            try:
                yield wcol.query(named, sql, s3=self._sources_in_s3)
            except wcol.WcolError as error:
                raise WcolError(str(error), error.code.removeprefix("WCOL_").lower()) from error

    def _table(self, name: str, table: Union[Files, Iceberg]) -> "wcol.Table":
        if isinstance(table, Iceberg):
            raise WcolError(f"{name} is an Iceberg table, which a local target does not read. Give the source key or keys")
        if table.bucket != DEFAULT_BUCKET:
            raise WcolError(f"{name} is in the bucket {table.bucket}, and a local target has none but its `path`")
        if not self._sources_in_s3 and any(_is_elsewhere(key) for key in table.keys):
            # Without the key, as a URL may hold a signature.
            raise WcolError(
                f"{name} is not on this machine. A target with a path reads files in S3 if its profile has "
                "`sources_in_s3: true`, and none at a URL: copy those here first"
            )
        # The engine refuses what it does not read elsewhere, such as a URL.
        files = [key if _is_elsewhere(key) else self._folder.root / key for key in table.keys]
        return {"files": files, "types": dict(table.types)}


def _is_elsewhere(key: str) -> bool:
    return "://" in key


def open_folder(path: Path) -> Folder:
    if not path.is_dir():
        raise WcolError(f"the profile's path is {path}, and there is no such folder: make it, or correct the path")
    return Folder(path)
