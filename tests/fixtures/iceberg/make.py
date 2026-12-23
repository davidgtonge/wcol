"""Write this directory's table metadata with PyIceberg: python make.py <empty work directory>
Paths in it are s3://warehouse/..., which the FileIO below keeps in the work directory. Made with pyiceberg 0.12.0."""
import gzip, json, pathlib, shutil, sys

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.types import StringType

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
    expected = {"names": names, "files": files}
    (here / "expected.json").write_text(json.dumps(expected, indent=1) + "\n")
