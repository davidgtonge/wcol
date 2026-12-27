"""
Running queries and building tables: decisions come from `refs` and `layout`, and this module
carries them out on a target's `Engine` and `Objects`, whichever target that is.
"""

import uuid
from dataclasses import dataclass
from typing import Iterable, Optional, Tuple, Union

from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.wcol import layout
from dbt.adapters.wcol.engine import Engine, Objects, Rows, Tables
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import DEFAULT_BUCKET, Files, Iceberg, Location, Model, Undeclared, references

_logger = AdapterLogger("Wcol")


@dataclass(frozen=True)
class Built:
    run_id: str
    files: int


@dataclass(frozen=True)
class Session:
    engine: Engine
    objects: Objects
    root: str

    def query(self, sql: str) -> Tuple[str, Rows]:
        """The rows of `sql`, and the id of the run that answered."""
        run_id = _run_id()
        return run_id, self.engine.query(run_id, self._tables(sql), sql)

    def build(self, table: Model, sql: str) -> Built:
        """
        Write `sql`'s result as Parquet and make it `table`. The catalogue entry is written once
        the files are all there: until then, and if anything fails, `table` stays what it was.
        """
        tables = self._tables(sql)
        build = _run_id()
        files = self.engine.export(build, tables, sql, layout.build_prefix(self.root, table, build))
        old = self._entry(table)
        entry = layout.Entry(build, files, old.build if old else None)
        self.objects.write(layout.catalog_key(self.root, table), layout.write_entry(entry))
        # A query may still be reading the build just replaced: it goes with the next one. Only
        # builds that an entry names are deleted, as another run may be writing one of its own.
        self._clean(table, [old.replaced] if old else [])
        return Built(build, len(files))

    def check(self) -> None:
        self.engine.check()
        self.objects.keys(layout.catalog_prefix(self.root))

    def schemas(self) -> list:
        return layout.schemas_in(self.root, self.objects.keys(layout.catalog_prefix(self.root)))

    def tables(self, schema: str) -> list:
        return layout.tables_in(self.root, schema, self.objects.keys(layout.schema_prefix(self.root, schema)))

    def drop(self, table: Model) -> None:
        """Forget `table`, then delete its files. A query that is still reading them fails."""
        old = self._entry(table)
        self.objects.delete([layout.catalog_key(self.root, table)])
        if old:
            self._clean(table, [old.build, old.replaced])

    def _clean(self, table: Model, builds: Iterable[Optional[str]]) -> None:
        """Delete the files of `builds`, which nothing names now: a failure costs only space."""
        folders = [layout.build_prefix(self.root, table, build) for build in builds if build]
        try:
            self.objects.delete([key for folder in folders for key in self.objects.keys(folder)])
        except WcolError as error:
            _logger.warning(f"{table.schema}.{table.identifier}: old files are left: {error}")

    def _tables(self, sql: str) -> Tables:
        found = references(sql)
        if not found:
            raise WcolError("the query reads no ref() or source(), so WCOL has no table to run it on")
        return {name: self._located(name, location) for name, location in found.items()}

    def _located(self, name: str, location: Location) -> Union[Files, Iceberg]:
        if isinstance(location, Undeclared):
            raise WcolError(f"source {name} has no meta.wcol, so WCOL cannot tell where its files are")
        if not isinstance(location, Model):
            return location
        entry = self._entry(location)
        if entry is None:
            raise WcolError(f"{name} is not built: build it with dbt-wcol first")
        return Files(DEFAULT_BUCKET, entry.files)

    def _entry(self, table: Model) -> Optional[layout.Entry]:
        text = self.objects.read(layout.catalog_key(self.root, table))
        return None if text is None else layout.read_entry(text)


def _run_id() -> str:
    return f"dbt-{uuid.uuid4().hex}"
