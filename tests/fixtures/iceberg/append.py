"""PyIceberg's side of tests/iceberg-append.test.ts, on tables under s3://warehouse/, which are the files of a work
directory. It judges what WCOL appends: a REST catalog whose commits PyIceberg parses, checks and applies, and a
reader of the result by PyIceberg and DuckDB, neither of which shares code with WCOL.

  python append.py <work> serve            create db.events (format version 2), print the port, and serve it
  python append.py <work> read [metadata]  print what PyIceberg and DuckDB read of the table, as JSON: the one
                                           served, or the one of the metadata file at that location

Run with pyiceberg 0.12.0, pyiceberg-core, pyarrow, duckdb 2.x with its iceberg extension, fsspec and sqlalchemy."""
import json, pathlib, sys
from http.server import BaseHTTPRequestHandler, HTTPServer

from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.schema import Schema
from pyiceberg.table import CommitTableRequest, StaticTable
from pyiceberg.types import (BooleanType, DateType, DoubleType, FloatType, IntegerType, LongType, NestedField,
                             StringType, TimestampType, TimestamptzType)

work = pathlib.Path(sys.argv[1]).resolve()


def local(path):
    return str(work / path.removeprefix("s3://warehouse/"))


class LocalIO(PyArrowFileIO):
    def new_input(self, location):
        return super().new_input(local(location))

    def new_output(self, location):
        out = pathlib.Path(local(location))
        out.parent.mkdir(parents=True, exist_ok=True)
        file = super().new_output(str(out))
        file._location = location
        return file

    def delete(self, location):
        super().delete(local(location if isinstance(location, str) else location.location))


def catalog():
    return load_catalog("local", type="sql", uri=f"sqlite:///{work}/catalog.db", warehouse="s3://warehouse",
                        **{"py-io-impl": "append.LocalIO"})


SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "n", IntegerType()),
    NestedField(3, "name", StringType()),
    NestedField(4, "score", DoubleType()),
    NestedField(5, "ratio", FloatType()),
    NestedField(6, "ok", BooleanType()),
    NestedField(7, "day", DateType()),
    NestedField(8, "at", TimestampType()),
    NestedField(9, "atz", TimestamptzType()),
    NestedField(10, "unused", StringType()),
)


def serve():
    made = catalog()
    made.create_namespace("db")
    made.create_table("db.events", schema=SCHEMA, properties={"format-version": "2"})

    class Rest(BaseHTTPRequestHandler):
        def answer(self, status, body):
            body = body.encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def loaded(self, table):
            return json.dumps({"metadata-location": table.metadata_location,
                               "metadata": json.loads(table.metadata.model_dump_json())})

        def do_GET(self):
            path = self.path.split("?")[0]
            if path == "/v1/config":
                return self.answer(200, "{}")
            if path == "/v1/namespaces/db/tables/events":
                return self.answer(200, self.loaded(catalog().load_table("db.events")))
            self.answer(404, "{}")

        def do_POST(self):
            body = self.rfile.read(int(self.headers["content-length"]))
            sent = json.loads(body)
            sent["identifier"] = {"namespace": ["db"], "name": "events"}
            request = CommitTableRequest.model_validate_json(json.dumps(sent))
            now = catalog()
            table = now.load_table("db.events")
            try:
                now.commit_table(table, request.requirements, request.updates)
            except Exception as error:  # CommitFailedException: a requirement does not hold.
                print(f"commit refused: {type(error).__name__}: {error}", file=sys.stderr, flush=True)
                return self.answer(409 if "CommitFailed" in type(error).__name__ else 400, "{}")
            self.answer(200, self.loaded(now.load_table("db.events")))

        def log_message(self, *_):
            pass

    server = HTTPServer(("127.0.0.1", 0), Rest)
    print(server.server_port, flush=True)
    server.serve_forever()


def read(metadata=None):
    import duckdb
    from fsspec.implementations.local import LocalFileSystem

    class Warehouse(LocalFileSystem):
        protocol = "s3"

        @classmethod
        def _strip_protocol(cls, path):
            path = str(path)
            return local(path) if path.startswith("s3://") else super()._strip_protocol(path)

    table = (StaticTable.from_metadata(metadata, {"py-io-impl": "append.LocalIO"}) if metadata
             else catalog().load_table("db.events"))
    snapshot = table.current_snapshot()
    arrow = table.scan().to_arrow().sort_by("id")
    files = [task.file for task in table.scan().plan_files()]
    duck = duckdb.connect()
    duck.register_filesystem(Warehouse())
    duck.execute("INSTALL iceberg; LOAD iceberg; SET TimeZone = 'UTC'")
    scan = f"iceberg_scan('{table.metadata_location}')"
    text = lambda value: None if value is None else str(value)
    out = {
        "schema": [[f.name, str(f.field_type), f.required] for f in table.schema().fields],
        "pyiceberg": {
            "types": [[f.name, str(f.type)] for f in arrow.schema],
            "rows": [[text(row[name]) for name in arrow.schema.names] for row in arrow.to_pylist()],
            "nulls": {name: arrow[name].null_count for name in arrow.schema.names},
        },
        "duckdb": {
            "types": [[r[0], r[1]] for r in duck.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()],
            "rows": [[text(v) for v in row] for row in
                     duck.execute(f"SELECT COLUMNS(*)::VARCHAR FROM {scan} ORDER BY id::BIGINT").fetchall()],
            "count": duck.execute(f"SELECT COUNT(*) FROM {scan}").fetchone()[0],
            # Answered through the manifests' bounds.
            "above": duck.execute(f"SELECT COUNT(*) FROM {scan} WHERE id > 1500").fetchone()[0],
        },
        "files": [{"records": f.record_count, "bytes": f.file_size_in_bytes,
                   "nulls": {table.schema().find_column_name(k): v for k, v in f.null_value_counts.items()},
                   "bounded": sorted(table.schema().find_column_name(k) for k in f.lower_bounds)}
                  for f in files],
        "snapshots": len(table.metadata.snapshots),
        "summary": {"total-records": snapshot.summary["total-records"],
                    "total-data-files": snapshot.summary["total-data-files"]},
        "manifests": [[m.added_files_count, m.added_rows_count, m.sequence_number]
                      for m in snapshot.manifests(table.io)],
    }
    print(json.dumps(out))


if __name__ == "__main__":
    sys.path.insert(0, str(pathlib.Path(__file__).parent))
    sys.modules["append"] = sys.modules["__main__"]
    serve() if sys.argv[2] == "serve" else read(*sys.argv[3:])
