"""
Running queries and building tables: decisions come from `refs`, `wire` and `layout`, and this
module carries them out against the coordinator and the bucket.
"""

import uuid
from dataclasses import dataclass
from typing import Any, Dict, Iterable, Mapping, Optional, Protocol, Sequence, Tuple

from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.wcol import layout, wire
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Location, Model, references

_logger = AdapterLogger("Wcol")


class Jobs(Protocol):
    def run(self, job: Mapping[str, Any]) -> wire.Done: ...

    def check(self) -> None: ...


class Objects(Protocol):
    def read(self, key: str) -> Optional[str]: ...

    def write(self, key: str, text: str) -> None: ...

    def copy(self, pairs: Sequence[Tuple[str, str]]) -> None: ...

    def delete(self, keys: Iterable[str]) -> None: ...

    def keys(self, prefix: str) -> list: ...


@dataclass(frozen=True)
class Built:
    job_id: str
    files: int


@dataclass(frozen=True)
class Session:
    jobs: Jobs
    bucket: Objects
    root: str
    iceberg_catalog: Optional[str] = None

    def query(self, sql: str) -> Tuple[str, wire.Done]:
        """The rows of `sql`, and the job that answered."""
        job_id = _job_id()
        return job_id, self.jobs.run(wire.json_job(job_id, self._sources(references(sql)), sql))

    def build(self, table: Model, sql: str) -> Built:
        """
        Write `sql`'s result as Parquet and make it `table`. A job's own files are under
        `_jobs/`, where a bucket's rule may delete them, so they are copied to the table's
        folder. The catalogue entry is written once they are all there: until then, and if
        anything fails, `table` stays what it was.
        """
        sources = self._sources(references(sql))
        job_id = _job_id()
        folder = layout.build_prefix(self.root, table, job_id)
        manifest_key = layout.manifest_key(folder)
        self.jobs.run(wire.parquet_job(job_id, sources, sql, folder))
        manifest = self.bucket.read(manifest_key)
        if manifest is None:
            raise WcolError(
                f"job {job_id} completed, but {manifest_key} is not there: "
                "is the profile's bucket the one that WCOL is deployed with?"
            )
        written = layout.manifest_files(manifest, job_id)
        files = layout.table_files(folder, len(written))
        try:
            self.bucket.copy(list(zip(written, files)))
        except WcolError:
            self._clean(table, [job_id], written)
            raise
        old = self._entry(table)
        entry = layout.Entry(job_id, files, old.build if old else None)
        self.bucket.write(layout.catalog_key(self.root, table), layout.write_entry(entry))
        # A query may still be reading the build just replaced: it goes with the next one. Only
        # builds that an entry names are deleted, as another run may be writing one of its own.
        self._clean(table, [old.replaced] if old else [], [*written, manifest_key])
        return Built(job_id, len(files))

    def check(self) -> None:
        self.jobs.check()
        self.bucket.keys(layout.catalog_prefix(self.root))

    def schemas(self) -> list:
        return layout.schemas_in(self.root, self.bucket.keys(layout.catalog_prefix(self.root)))

    def tables(self, schema: str) -> list:
        return layout.tables_in(self.root, schema, self.bucket.keys(layout.schema_prefix(self.root, schema)))

    def drop(self, table: Model) -> None:
        """Forget `table`, then delete its files. A query that is still reading them fails."""
        old = self._entry(table)
        self.bucket.delete([layout.catalog_key(self.root, table)])
        if old:
            self._clean(table, [old.build, old.replaced])

    def _clean(self, table: Model, builds: Iterable[Optional[str]], keys: Sequence[str] = ()) -> None:
        """Delete `keys` and the files of `builds`, which nothing names now: a failure costs only space."""
        folders = [layout.build_prefix(self.root, table, build) for build in builds if build]
        try:
            self.bucket.delete([*keys, *(key for folder in folders for key in self.bucket.keys(folder))])
        except WcolError as error:
            _logger.warning(f"{table.schema}.{table.identifier}: old files are left in the bucket: {error}")

    def _sources(self, found: Mapping[str, Location]) -> Dict[str, Any]:
        if not found:
            raise WcolError("the query reads no ref() or source(), so WCOL has no table to run it on")
        files = {name: self._files(location) for name, location in found.items() if isinstance(location, Model)}
        return {name: wire.source(name, location, files, self.iceberg_catalog) for name, location in found.items()}

    def _files(self, table: Model) -> Tuple[str, ...]:
        entry = self._entry(table)
        if entry is None:
            raise WcolError(f"{table.schema}.{table.identifier} is not built: build it with dbt-wcol first")
        return entry.files

    def _entry(self, table: Model) -> Optional[layout.Entry]:
        text = self.bucket.read(layout.catalog_key(self.root, table))
        return None if text is None else layout.read_entry(text)


def _job_id() -> str:
    return f"dbt-{uuid.uuid4().hex}"
