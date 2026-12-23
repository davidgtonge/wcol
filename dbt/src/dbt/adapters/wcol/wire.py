"""The job API's requests and answers (docs/job-api.md). Pure: no I/O."""

from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Files, Iceberg, Location, Model

# `POST /jobs` takes at most this much.
MAX_BODY_BYTES = 256 * 1024


def source(name: str, location: Location, model_files: Mapping[str, Tuple[str, ...]], catalog: Optional[str]) -> Dict[str, Any]:
    """One table of a job's `sources`. `model_files` has each model's files, by table name."""
    if isinstance(location, Model):
        return {"bucket": "output", "keys": list(model_files[name])}
    if isinstance(location, Files):
        found: Dict[str, Any] = {"bucket": location.bucket, "keys": list(location.keys)}
        if location.types:
            found["types"] = dict(location.types)
        return found
    if isinstance(location, Iceberg):
        named = location.catalog or catalog
        if not named:
            raise WcolError(f"{name} is an Iceberg table: set meta.wcol.iceberg.catalog, or iceberg_catalog in the profile")
        namespace = list(location.namespace) if isinstance(location.namespace, tuple) else location.namespace
        return {"iceberg": {"catalog": named, "namespace": namespace, "table": location.table}}
    raise WcolError(f"source {name} has no meta.wcol, so WCOL cannot tell where its files are")


def json_job(job_id: str, sources: Mapping[str, Any], sql: str) -> Dict[str, Any]:
    return {"jobId": job_id, "sources": dict(sources), "sql": sql, "output": {"format": "json", "rowCap": 0}}


def parquet_job(job_id: str, sources: Mapping[str, Any], sql: str, prefix: str) -> Dict[str, Any]:
    output = {"format": "parquet", "bucket": "output", "prefix": prefix}
    return {"jobId": job_id, "sources": dict(sources), "sql": sql, "output": output}


@dataclass(frozen=True)
class Pending:
    """The job goes on: ask again."""


@dataclass(frozen=True)
class Done:
    """A completed job. `columns` and `rows` are a JSON job's."""

    columns: Sequence[str] = ()
    rows: Sequence[Sequence[Any]] = ()


@dataclass(frozen=True)
class Failed:
    error: str
    error_class: Optional[str] = None


Answer = Union[Pending, Done, Failed]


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
        return Done() if state == "completed" else Failed(f"unexpected answer: {dict(body)}")
    if "columns" not in result or "rows" not in result:
        return Failed("the job completed, but its rows are not there to read")
    if result.get("truncated"):
        return Failed("WCOL cut the answer short")
    return Done(result["columns"], result["rows"])


def column_types(columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> List[str]:
    """
    Each column's type as far as its JSON values tell. The answer has no schema: a date, a
    time and a whole number past 2^53 arrive as text, and a boolean as a number.
    """

    def column_type(index: int) -> str:
        kinds = {type(row[index]) for row in rows if row[index] is not None}
        if not kinds:
            return "UNKNOWN"
        if kinds <= {bool}:
            return "BOOLEAN"
        if kinds <= {int}:
            return "BIGINT"
        if kinds <= {int, float}:
            return "DOUBLE"
        return "VARCHAR"

    return [column_type(index) for index in range(len(columns))]
