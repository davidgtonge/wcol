"""A stand-in for S3 on this machine, for keys that are made up, so that no test asks AWS."""

from __future__ import annotations

import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional
from urllib.parse import unquote

import pytest

KEY = "MADE-UP-ID"
SECRET = "made-up/secret"


class Bucket:
    """The files it has, by their names after `s3://`, and how it answers."""

    def __init__(self) -> None:
        self.files: dict[str, Path] = {}
        # The ranges asked for, each with the name of its file.
        self.asked: list[tuple[str, str]] = []
        # From this request on, a file is another version.
        self.changes_at: Optional[int] = None
        # From this request on, it takes requests and says nothing.
        self.silent_at: Optional[int] = None
        self.ended = threading.Event()
        # The environment variables of a process that reads it.
        self.settings: dict[str, str] = {}

    def only(self, patch: pytest.MonkeyPatch) -> None:
        """Have this process, and those it starts, know of this S3 and nothing of AWS."""
        for name in [name for name in os.environ if name.startswith("AWS_")]:
            patch.delenv(name)
        for name, value in self.settings.items():
            patch.setenv(name, value)

    def silent(self) -> None:
        self.silent_at = len(self.asked)

    def waits(self) -> bool:
        """Whether a request is waiting for an answer that does not come."""
        return self.silent_at is not None and len(self.asked) > self.silent_at


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    bucket: Bucket

    def do_GET(self) -> None:
        bucket = self.bucket
        name, wanted = unquote(self.path).lstrip("/"), self.headers["Range"]
        at = len(bucket.asked)
        bucket.asked.append((name, wanted))
        if bucket.silent_at is not None and at >= bucket.silent_at:
            bucket.ended.wait()
            self.close_connection = True
            return
        if f"Credential={KEY}/" not in self.headers.get("Authorization", ""):
            self._error(403, "InvalidAccessKeyId")
            return
        if name not in bucket.files:
            self._error(404, "NoSuchKey")
            return
        etag = f'"{bucket.changes_at is not None and at >= bucket.changes_at}"'
        if self.headers.get("If-Match", etag) != etag:
            self._error(412, "PreconditionFailed")
            return
        data = bucket.files[name].read_bytes()
        first, last = wanted.removeprefix("bytes=").split("-")
        start, end = (int(first), int(last)) if first else (max(0, len(data) - int(last)), len(data) - 1)
        body = data[start : end + 1]
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {start}-{start + len(body) - 1}/{len(data)}")
        self.send_header("ETag", etag)
        self._body(body)

    def _error(self, status: int, code: str) -> None:
        self.send_response(status)
        self._body(f"<Error><Code>{code}</Code></Error>".encode())

    def _body(self, body: bytes) -> None:
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128

    def handle_error(self, request: object, client_address: object) -> None:
        """A client that goes away ends its connection, and no more."""


@contextmanager
def serve() -> Iterator[Bucket]:
    """An empty bucket, which `settings` lead to."""
    bucket = Bucket()
    server = _Server(("127.0.0.1", 0), type("Handler", (_Handler,), {"bucket": bucket}))
    bucket.settings = {
        "AWS_ACCESS_KEY_ID": KEY,
        "AWS_SECRET_ACCESS_KEY": SECRET,
        "AWS_REGION": "auto",
        "AWS_ENDPOINT_URL_S3": f"http://127.0.0.1:{server.server_port}",
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    try:
        yield bucket
    finally:
        bucket.ended.set()
        server.shutdown()
        server.server_close()
