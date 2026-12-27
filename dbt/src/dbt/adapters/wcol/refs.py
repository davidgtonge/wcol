"""
What a compiled query reads. WCOL has no catalogue: each query names its tables and their
files. So a relation renders as its table's name after a comment that says where the table
is, and the query carries everything needed to find its tables. Pure: no I/O.
"""

import json
import re
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Tuple, Union

from dbt.adapters.wcol.errors import WcolError


@dataclass(frozen=True)
class Model:
    """A table that this adapter built, found through its catalogue entry."""

    schema: str
    identifier: str


# What a source's files are in unless it says: the one bucket every deployment has, or a local
# target's folder.
DEFAULT_BUCKET = "output"


@dataclass(frozen=True)
class Files:
    """Files of one table."""

    bucket: str
    keys: Tuple[str, ...]
    types: Tuple[Tuple[str, str], ...] = ()


@dataclass(frozen=True)
class Iceberg:
    """A declared source that is an Iceberg table. No `catalog`: the profile's."""

    catalog: Optional[str]
    namespace: Union[str, Tuple[str, ...]]
    table: str


@dataclass(frozen=True)
class Undeclared:
    """A source that does not say where its files are. It fails only a query that reads it."""


Location = Union[Model, Files, Iceberg, Undeclared]

_MARKER = re.compile(r'/\*wcol(?::(\{.*?\}))?\*/"((?:[^"]|"")*)"')


def source_location(meta: Any, schema: str, identifier: str) -> Location:
    """A source table's `meta.wcol`, checked."""
    if meta is None:
        return Undeclared()
    where = f"source {schema}.{identifier}: meta.wcol"
    if not isinstance(meta, Mapping):
        raise WcolError(f"{where} must be a mapping")
    if "iceberg" in meta:
        _only(meta, {"iceberg"}, where)
        given = meta["iceberg"] or {}
        _only(given, {"catalog", "namespace", "table"}, f"{where}.iceberg")
        namespace = given.get("namespace", schema)
        return Iceberg(
            given.get("catalog"),
            tuple(namespace) if isinstance(namespace, list) else namespace,
            given.get("table", identifier),
        )
    _only(meta, {"bucket", "key", "keys", "types"}, where)
    if ("key" in meta) == ("keys" in meta):
        raise WcolError(f"{where} needs key or keys, one of the two, or iceberg")
    keys = [meta["key"]] if "key" in meta else meta["keys"]
    if not isinstance(keys, list) or not keys or not all(isinstance(key, str) for key in keys):
        raise WcolError(f"{where}: keys must be a list of object keys")
    types = tuple(sorted((meta.get("types") or {}).items()))
    return Files(meta.get("bucket", DEFAULT_BUCKET), tuple(keys), types)


def _only(mapping: Mapping[str, Any], fields: set, where: str) -> None:
    unknown = sorted(set(mapping) - fields)
    if unknown:
        raise WcolError(f"{where} does not take {', '.join(unknown)}")


def encode(location: Union[Files, Iceberg, Undeclared]) -> str:
    """A source's location as JSON that can stand inside a SQL comment."""
    if isinstance(location, Files):
        value: Dict[str, Any] = {"files": [location.bucket, list(location.keys), dict(location.types)]}
    elif isinstance(location, Iceberg):
        value = {"iceberg": [location.catalog, location.namespace, location.table]}
    else:
        value = {}
    return json.dumps(value, separators=(",", ":")).replace("/", "\\u002f")


def decode(text: str) -> Union[Files, Iceberg, Undeclared]:
    value = json.loads(text)
    if "files" in value:
        bucket, keys, types = value["files"]
        return Files(bucket, tuple(keys), tuple(sorted(types.items())))
    if "iceberg" in value:
        catalog, namespace, table = value["iceberg"]
        return Iceberg(catalog, tuple(namespace) if isinstance(namespace, list) else namespace, table)
    return Undeclared()


def table_name(schema: str, identifier: str) -> str:
    """The name a query calls the table by. Schema and all, so that no two relations share one."""
    return f"{schema}.{identifier}"


def render(schema: str, identifier: str, location: Location) -> str:
    # A model is found by its name alone, so its comment only marks it.
    marker = "wcol" if isinstance(location, Model) else f"wcol:{encode(location)}"
    quoted = table_name(schema, identifier).replace('"', '""')
    return f'/*{marker}*/"{quoted}"'


def references(sql: str) -> Dict[str, Location]:
    """The tables `sql` reads, by name, from the relations rendered into it."""
    found: Dict[str, Location] = {}
    for match in _MARKER.finditer(sql):
        at, name = match.group(1), match.group(2).replace('""', '"')
        location = decode(at) if at else Model(*name.split(".", 1))
        if found.setdefault(name, location) != location:
            raise WcolError(f"two different relations are both named {name} in one query")
    return found
