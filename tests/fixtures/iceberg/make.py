"""Write this directory's table metadata with PyIceberg: python make.py <empty work directory>
Paths in it are s3://warehouse/..., which the FileIO below keeps in the work directory. Made with pyiceberg 0.12.0
and pyroaring 1.2.0, with the pyiceberg-core extra."""
import gzip, json, pathlib, shutil, struct, sys, zlib
from datetime import datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.avro.file import AvroOutputFile
from pyiceberg.manifest import (DataFile, DataFileContent, FileFormat, ManifestContent, ManifestEntry,
                                ManifestEntryStatus, ManifestWriterV2, write_manifest_list)
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import StringType
from pyroaring import BitMap64

work = pathlib.Path(sys.argv[1]).resolve()
here = pathlib.Path(__file__).parent


def local(path):
    return str(work / path.removeprefix("s3://warehouse/"))


class LocalIO(PyArrowFileIO):
    def new_input(self, location):
        return super().new_input(local(location))

    def new_output(self, location):
        out = pathlib.Path(local(location))
        out.parent.mkdir(parents=True, exist_ok=True)
        file = super().new_output(str(out))
        file._location = location  # What PyIceberg writes in the table's metadata.
        return file


def rows(start, **more):
    ids = range(start, start + 100)
    return pa.table({"id": pa.array(ids, pa.int64()), "name": [f"user{i % 5}" for i in ids], **more})


def deletion_vector(rows):
    """A Puffin deletion-vector-v1 blob."""
    bitmap = BitMap64(rows)
    bitmap.run_optimize()
    body = bytes([0xD1, 0xD3, 0x39, 0x64]) + bitmap.serialize()
    return struct.pack(">I", len(body)) + body + struct.pack(">I", zlib.crc32(body))


class DeleteManifestWriter(ManifestWriterV2):
    """PyIceberg reads delete manifests, and writes none. These have version 3's fields."""

    def content(self):
        return ManifestContent.DELETES

    @property
    def version(self):
        return 3

    def new_writer(self):
        schema = self._with_partition(3)
        return AvroOutputFile(output_file=self._output_file, file_schema=schema, record_schema=schema,
                              schema_name="manifest_entry", metadata=self._meta)


def write_deletes(table, manifests, data):
    """The table's snapshot with rows of its files deleted, in deletes/."""
    folder = "s3://warehouse/db/events/deletes"
    out = here / "deletes"
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir()

    def delete_file(name, bytes_, records, sequence_number, **of):
        path = f"{folder}/{name}"
        pathlib.Path(local(path)).parent.mkdir(parents=True, exist_ok=True)
        for to in (local(path), out / name):
            pathlib.Path(to).write_bytes(bytes_)
        file = DataFile.from_args(
            _table_format_version=3, content=DataFileContent.POSITION_DELETES, file_path=path,
            file_format=of.pop("format"), partition=Record(), record_count=records, file_size_in_bytes=len(bytes_), **of)
        return ManifestEntry.from_args(_table_format_version=3, status=ManifestEntryStatus.EXISTING,
                                       snapshot_id=1, sequence_number=sequence_number,
                                       file_sequence_number=sequence_number, data_file=file)

    def positions(name, rows, sequence_number):
        sink = pa.BufferOutputStream()
        ids = [{"PARQUET:field_id": str(i)} for i in (2147483546, 2147483545)]
        schema = pa.schema([pa.field("file_path", pa.string(), False, ids[0]), pa.field("pos", pa.int64(), False, ids[1])])
        columns = [pa.array([path for path, _ in rows]), pa.array([row for _, row in rows], pa.int64())]
        # Two row groups.
        pq.write_table(pa.table(columns, schema=schema), sink, row_group_size=5, compression="snappy")
        return delete_file(name, sink.getvalue().to_pybytes(), len(rows), sequence_number, format=FileFormat.PARQUET)

    deleted = {data[0]: [0, 2, *range(10, 20)], data[1]: [1, 50, 98], data[2]: [0, 1, 2]}
    vector = deletion_vector(deleted[data[0]])
    entries = [
        # Rows of two of the files, and of one the table no longer has.
        positions("positions.parquet", [*((path, row) for path in data[1:] for row in deleted[path]),
                                        (f"{folder}/gone.parquet", 3)], 100),
        # From before the files were added: it deletes nothing.
        positions("stale.parquet", [(data[1], 30)], 0),
        # A blob between others of its file.
        delete_file("vectors.puffin", b"PFA1" + bytes(7) + vector + bytes(5), 12, 100, format="PUFFIN",
                    referenced_data_file=data[0], content_offset=11, content_size_in_bytes=len(vector)),
    ]
    path = f"{folder}/manifest.avro"
    with DeleteManifestWriter(table.spec(), table.schema(), table.io.new_output(path), 1, "null") as writer:
        for entry in entries:
            writer._writer.write_block([entry])
            writer._existing_files += 1
            writer._existing_rows += entry.data_file.record_count
            writer._min_sequence_number = 0
    listed = writer.to_manifest_file()
    listed.sequence_number = 100
    snapshot = table.current_snapshot()
    with write_manifest_list(2, table.io.new_output(f"{folder}/manifest-list.avro"), snapshot.snapshot_id, None, 100, "null") as lists:
        lists.add_manifests([*manifests, listed])
    for name in ("manifest.avro", "manifest-list.avro"):
        shutil.copy(local(f"{folder}/{name}"), out / name)
    metadata = json.loads((here / "metadata.json").read_text())
    for of in metadata["snapshots"]:
        if of["snapshot-id"] == metadata["current-snapshot-id"]:
            of["manifest-list"] = f"{folder}/manifest-list.avro"
    (out / "metadata.json").write_text(json.dumps(metadata))
    ids = {path: pq.read_table(local(path))["id"].to_pylist() for path in data}
    return ({f"{folder}/{p.name}": f"deletes/{p.name}" for p in sorted(out.iterdir())},
            sorted(ids[path][row] for path, rows in deleted.items() for row in rows))


def write_partitioned(catalog):
    """A table partitioned by day and country, an append a day, in partitioned/. Its files' metadata has no bounds of
    columns, so that only the partitions say what is in them."""
    out = here / "partitioned"
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir()
    schema = pa.schema([("id", pa.int64()), ("at", pa.timestamp("us")), ("country", pa.string())])
    table = catalog.create_table("db.visits", schema=schema, properties={
        "write.parquet.compression-codec": "snappy", "write.metadata.metrics.default": "none"})
    with table.update_spec() as update:
        update.add_field("at", DayTransform())
        update.add_field("country", IdentityTransform())
    for day in range(3):
        ids = range(day * 100, day * 100 + 100)
        table.append(pa.table({
            "id": pa.array(ids, pa.int64()),
            "at": pa.array([datetime(2026, 3, 1 + day) + timedelta(minutes=14 * (i % 100)) for i in ids]),
            "country": ["DE" if i % 2 else "GB" for i in ids],
        }, schema=schema))
    snapshot = table.current_snapshot()
    files = sorted(f.file.file_path for f in table.scan().plan_files())
    names = {table.metadata_location: "metadata.json", snapshot.manifest_list: "manifest-list.avro"}
    names |= {m.manifest_path: f"manifest-{i}.avro" for i, m in enumerate(snapshot.manifests(table.io))}
    names |= {path: f"data-{i}.parquet" for i, path in enumerate(files)}
    for path, name in names.items():
        shutil.copy(local(path), out / name)
    return {path: f"partitioned/{name}" for path, name in names.items()}


if __name__ == "__main__":
    sys.modules["make"] = sys.modules["__main__"]
    catalog = load_catalog("local", type="sql", uri="sqlite://", warehouse="s3://warehouse",
                           **{"py-io-impl": "make.LocalIO"})
    catalog.create_namespace("db")
    # PyIceberg writes ZSTD, which the default Wasm builds leave out.
    table = catalog.create_table("db.events", schema=rows(0).schema,
                                 properties={"write.parquet.compression-codec": "snappy"})
    for start in (0, 100, 200):
        table.append(rows(start))
    with table.update_schema() as update:
        update.rename_column("name", "user_name")
        update.add_column("country", StringType())
    table.append(rows(300).rename_columns(["id", "user_name"]).append_column("country", pa.array(["GB"] * 100)))
    table.delete("id < 100")  # A whole file.
    table.delete(EqualTo("id", 150))  # One row: PyIceberg writes the file again.

    snapshot = table.current_snapshot()
    manifests = snapshot.manifests(table.io)
    data = sorted(f.file.file_path for f in table.scan().plan_files())
    names = {table.metadata_location: "metadata.json", snapshot.manifest_list: "manifest-list.avro"}
    names |= {m.manifest_path: f"manifest-{i}.avro" for i, m in enumerate(manifests)}
    names |= {path: f"data-{i}.parquet" for i, path in enumerate(data)}
    for path, name in names.items():
        shutil.copy(local(path), here / name)
    # As Cloudflare's catalog keeps it.
    (here / "metadata.json.gz").write_bytes(gzip.compress((here / "metadata.json").read_bytes(), mtime=0))
    files = sorted([f.file.file_path, f.file.file_size_in_bytes, f.file.record_count] for f in table.scan().plan_files())
    assert sum(f[2] for f in files) == 299
    delete_names, deleted_ids = write_deletes(table, manifests, data)
    names |= delete_names | write_partitioned(catalog)
    # One of each kind of container, and a row past the first 2^32.
    vector = [5, 100, *range(65536, 66000), *range(131072, 141072, 2), 2**32 + 7]
    (here / "vector.bin").write_bytes(deletion_vector(vector))
    expected = {"names": names, "files": files, "deleted_ids": deleted_ids}
    (here / "expected.json").write_text(json.dumps(expected, indent=1) + "\n")
