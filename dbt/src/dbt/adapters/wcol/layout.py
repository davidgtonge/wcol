"""
Where the adapter keeps tables in the bucket, under the profile's `prefix`:

    <prefix>/catalog/<schema>/<identifier>.json        which files the table is now
    <prefix>/tables/<schema>/<identifier>/<build>/     one build's files

A build is named by its job and has a folder of its own. It becomes the table when its catalogue
entry is written, in one object write. Pure: no I/O.
"""

import json
import re
from dataclasses import dataclass
from typing import Iterable, List, Optional, Tuple

from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Model

_SEGMENT = re.compile(r"[A-Za-z0-9_-]+\Z")


def _segment(name: str) -> str:
    if not _SEGMENT.match(name):
        raise WcolError(f"{name!r} cannot name a schema or table: use letters, digits, _ and -")
    return name


def catalog_prefix(root: str) -> str:
    return f"{root}/catalog/"


def schema_prefix(root: str, schema: str) -> str:
    return f"{catalog_prefix(root)}{_segment(schema)}/"


def catalog_key(root: str, table: Model) -> str:
    return f"{schema_prefix(root, table.schema)}{_segment(table.identifier)}.json"


def build_prefix(root: str, table: Model, build: str) -> str:
    return f"{root}/tables/{_segment(table.schema)}/{_segment(table.identifier)}/{build}/"


def manifest_key(export: str) -> str:
    return f"{export}_manifest.json"


def schemas_in(root: str, keys: Iterable[str]) -> List[str]:
    start = len(catalog_prefix(root))
    return sorted({key[start:].split("/", 1)[0] for key in keys})


def tables_in(root: str, schema: str, keys: Iterable[str]) -> List[str]:
    start = len(schema_prefix(root, schema))
    return sorted(key[start : -len(".json")] for key in keys if key.endswith(".json"))


def manifest_files(manifest: str, job_id: str) -> Tuple[str, ...]:
    """The files of the export that job `job_id` published, in the manifest's order."""
    value = json.loads(manifest)
    if value.get("jobId") != job_id:
        raise WcolError(f"the manifest is job {value.get('jobId')}'s, not {job_id}'s")
    files = tuple(part["objectKey"] for part in value["parts"])
    if not files:
        raise WcolError("the query wrote no files, and WCOL cannot read a table of no files")
    return files


def table_files(folder: str, count: int) -> Tuple[str, ...]:
    """The keys of a build's `count` files. Their order is the rows' order."""
    return tuple(f"{folder}part-{index:05}.parquet" for index in range(count))


@dataclass(frozen=True)
class Entry:
    """What a table is now: a build and its files, and the build it replaced."""

    build: str
    files: Tuple[str, ...]
    replaced: Optional[str] = None


def write_entry(entry: Entry) -> str:
    return json.dumps({"version": 1, "build": entry.build, "files": list(entry.files), "replaced": entry.replaced})


def read_entry(text: str) -> Entry:
    value = json.loads(text)
    if value.get("version") != 1 or not value.get("build") or not value.get("files"):
        raise WcolError("a catalogue entry is not one that this version of dbt-wcol writes")
    return Entry(value["build"], tuple(value["files"]), value.get("replaced"))
