"""
Running queries and building tables: decisions come from `refs`, `wire` and `layout`, and this
module carries them out against the coordinator and the bucket.
"""

import uuid
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Protocol, Tuple

from dbt.adapters.wcol import layout, wire
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Location, Model, references


class Jobs(Protocol):
    def run(self, job: Mapping[str, Any]) -> wire.Done: ...

    def check(self) -> None: ...


class Objects(Protocol):
    def read(self, key: str) -> Optional[str]: ...

    def write(self, key: str, text: str) -> None: ...

    def delete(self, key: str) -> None: ...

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
        Write `sql`'s result as Parquet and make it `table`. The catalogue entry is written
        last, once the job has completed: until then, and if anything fails, `table` stays
        what it was.
        """
        sources = self._sources(references(sql))
        job_id = _job_id()
        export = layout.export_prefix(self.root, table, job_id)
        entry = layout.catalog_key(self.root, table)
        self.jobs.run(wire.parquet_job(job_id, sources, sql, export))
        manifest = self.bucket.read(layout.manifest_key(export))
        if manifest is None:
            raise WcolError(
                f"job {job_id} completed, but {layout.manifest_key(export)} is not there: "
                "is the profile's bucket the one that WCOL is deployed with?"
            )
        files = layout.manifest_files(manifest, job_id)
        self.bucket.write(entry, layout.catalog_entry(job_id, files))
        return Built(job_id, len(files))

    def check(self) -> None:
        self.jobs.check()
        self.bucket.keys(layout.catalog_prefix(self.root))

    def schemas(self) -> list:
        return layout.schemas_in(self.root, self.bucket.keys(layout.catalog_prefix(self.root)))

    def tables(self, schema: str) -> list:
        return layout.tables_in(self.root, schema, self.bucket.keys(layout.schema_prefix(self.root, schema)))

    def drop(self, table: Model) -> None:
        """Forget `table`. Its files stay, as a query that began before this may still read them."""
        self.bucket.delete(layout.catalog_key(self.root, table))

    def _sources(self, found: Mapping[str, Location]) -> Dict[str, Any]:
        if not found:
            raise WcolError("the query reads no ref() or source(), so WCOL has no table to run it on")
        files = {name: self._files(location) for name, location in found.items() if isinstance(location, Model)}
        return {name: wire.source(name, location, files, self.iceberg_catalog) for name, location in found.items()}

    def _files(self, table: Model) -> Tuple[str, ...]:
        entry = self.bucket.read(layout.catalog_key(self.root, table))
        if entry is None:
            raise WcolError(f"{table.schema}.{table.identifier} is not built: build it with dbt-wcol first")
        return layout.entry_files(entry)


def _job_id() -> str:
    return f"dbt-{uuid.uuid4().hex}"
