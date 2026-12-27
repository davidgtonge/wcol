"""The job API's requests and answers (docs/job-api.md). Pure: no I/O."""

import json
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Tuple, Union

from dbt.adapters.wcol.engine import Rows
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Files, Iceberg

# `POST /jobs` takes at most this much.
MAX_BODY_BYTES = 256 * 1024


def source(name: str, table: Union[Files, Iceberg], catalog: Optional[str]) -> Dict[str, Any]:
    """One table of a job's `sources`. `catalog` is an Iceberg table's that names none."""
    if isinstance(table, Files):
        found: Dict[str, Any] = {"bucket": table.bucket, "keys": list(table.keys)}
        if table.types:
            found["types"] = dict(table.types)
        return found
    named = table.catalog or catalog
    if not named:
        raise WcolError(f"{name} is an Iceberg table: set meta.wcol.iceberg.catalog, or iceberg_catalog in the profile")
    namespace = list(table.namespace) if isinstance(table.namespace, tuple) else table.namespace
    return {"iceberg": {"catalog": named, "namespace": namespace, "table": table.table}}


def json_job(job_id: str, sources: Mapping[str, Any], sql: str) -> Dict[str, Any]:
    return {"jobId": job_id, "sources": dict(sources), "sql": sql, "output": {"format": "json", "rowCap": 0}}


def parquet_job(job_id: str, sources: Mapping[str, Any], sql: str, prefix: str) -> Dict[str, Any]:
    output = {"format": "parquet", "bucket": "output", "prefix": prefix}
    return {"jobId": job_id, "sources": dict(sources), "sql": sql, "output": output}


@dataclass(frozen=True)
class Pending:
    """The job goes on: ask again."""


@dataclass(frozen=True)
class Failed:
    error: str
    error_class: Optional[str] = None


Answer = Union[Pending, Rows, Failed]


def read_answer(status: int, body: Mapping[str, Any], kind: str) -> Answer:
    """What a `POST /jobs` or `GET /jobs/<id>` answer says about a job of `kind`."""
    error_class = body.get("errorClass")
    if status >= 400:
        return Failed(str(body.get("error") or f"HTTP {status}"), error_class)
    state = body.get("state")
    if state == "failed":
        return Failed(str(body.get("error") or "the job failed"), error_class)
    if state in ("accepted", "running"):
        return Pending()
    # A JSON job that ends on its request answers its rows without a state.
    result = body.get("result", body)
    if kind == "parquet":
        return Rows() if state == "completed" else Failed(f"unexpected answer: {dict(body)}")
    if "columns" not in result or "rows" not in result:
        return Failed("the job completed, but its rows are not there to read")
    if result.get("truncated"):
        return Failed("WCOL cut the answer short")
    return Rows(result["columns"], result["rows"])


def manifest_key(prefix: str) -> str:
    """Where a job that writes to `prefix` lists its files."""
    return f"{prefix}_manifest.json"


def manifest_files(manifest: str, job_id: str) -> Tuple[str, ...]:
    """The files of the export that job `job_id` published, in the manifest's order."""
    value = json.loads(manifest)
    if value.get("jobId") != job_id:
        raise WcolError(f"the manifest is job {value.get('jobId')}'s, not {job_id}'s")
    files = tuple(part["objectKey"] for part in value["parts"])
    if not files:
        raise WcolError("the query wrote no files, and WCOL cannot read a table of no files")
    return files
