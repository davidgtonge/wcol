"""WCOL on Cloudflare: each query is a job of the coordinator, whose files are in its bucket."""

from typing import Any, Dict, Mapping, Optional, Protocol, Sequence, Tuple

from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.wcol import wire
from dbt.adapters.wcol.engine import Objects, Rows, Tables
from dbt.adapters.wcol.errors import WcolError

_logger = AdapterLogger("Wcol")


class Jobs(Protocol):
    def run(self, job: Mapping[str, Any]) -> Rows: ...

    def check(self) -> None: ...


class CopyingObjects(Objects, Protocol):
    def copy(self, pairs: Sequence[Tuple[str, str]]) -> None: ...


class CloudflareEngine:
    def __init__(self, jobs: Jobs, bucket: CopyingObjects, iceberg_catalog: Optional[str] = None):
        self._jobs = jobs
        self._bucket = bucket
        self._iceberg_catalog = iceberg_catalog

    def query(self, run_id: str, tables: Tables, sql: str) -> Rows:
        return self._jobs.run(wire.json_job(run_id, self._sources(tables), sql))

    def export(self, run_id: str, tables: Tables, sql: str, folder: str) -> Tuple[str, ...]:
        """
        A job's own files are under `_jobs/`, where a bucket's rule may delete them, so they are
        copied to `folder`.
        """
        manifest_key = wire.manifest_key(folder)
        self._jobs.run(wire.parquet_job(run_id, self._sources(tables), sql, folder))
        manifest = self._bucket.read(manifest_key)
        if manifest is None:
            raise WcolError(
                f"job {run_id} completed, but {manifest_key} is not there: "
                "is the profile's bucket the one that WCOL is deployed with?"
            )
        written = wire.manifest_files(manifest, run_id)
        files = tuple(f"{folder}part-{index:05}.parquet" for index in range(len(written)))
        try:
            self._bucket.copy(list(zip(written, files)))
        except WcolError:
            self._clean([*written, manifest_key, *files])
            raise
        self._clean([*written, manifest_key])
        return files

    def check(self) -> None:
        self._jobs.check()

    def cancel(self) -> None:
        """The coordinator has no way to stop a job."""

    def _sources(self, tables: Tables) -> Dict[str, Any]:
        return {name: wire.source(name, table, self._iceberg_catalog) for name, table in tables.items()}

    def _clean(self, keys: Sequence[str]) -> None:
        """Delete `keys`, which nothing names now: a failure costs only space."""
        try:
            self._bucket.delete(keys)
        except WcolError as error:
            _logger.warning(f"a job's files are left in the bucket: {error}")
