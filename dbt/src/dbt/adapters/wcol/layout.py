"""
Where the adapter keeps tables in the bucket or folder, under the profile's `prefix`:

    <prefix>/catalog/<schema>/<identifier>.json        which files the table is now
    <prefix>/tables/<schema>/<identifier>/<build>/     one build's files

A build has a new name, and so a folder of its own. It becomes the table when its catalogue entry
is written, in one step. Pure: no I/O.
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


def schemas_in(root: str, keys: Iterable[str]) -> List[str]:
    start = len(catalog_prefix(root))
    return sorted({key[start:].split("/", 1)[0] for key in keys})


def tables_in(root: str, schema: str, keys: Iterable[str]) -> List[str]:
    start = len(schema_prefix(root, schema))
    return sorted(key[start : -len(".json")] for key in keys if key.endswith(".json"))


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
    build, replaced = value.get("build"), value.get("replaced")
    # Files are deleted by these names, so nothing else in an entry may lead out of the table's folder.
    named = all(_SEGMENT.match(name) for name in (build or "", replaced or "none"))
    if value.get("version") != 1 or not named or not value.get("files"):
        raise WcolError("a catalogue entry is not one that this version of dbt-wcol writes")
    return Entry(build, tuple(value["files"]), replaced)
