from contextlib import contextmanager
from pathlib import Path
from typing import Any, List, Optional

from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.contracts.connection import AdapterResponse, Connection, ConnectionState
from dbt.adapters.sql import SQLConnectionManager

from dbt.adapters.wcol.credentials import WcolCredentials
from dbt.adapters.wcol.engine import column_types
from dbt.adapters.wcol.session import Session


def open_session(credentials: WcolCredentials) -> Session:
    """
    The one place where targets differ. Each imports only what it needs: a local one has no use
    for an S3 client, nor Cloudflare's for the engine.
    """
    if credentials.path is not None:
        from dbt.flags import get_flags

        from dbt.adapters.wcol.local import LocalEngine, open_folder

        # Not where dbt was started, which `--project-dir` lets be anywhere.
        project = Path(get_flags().PROJECT_DIR)
        folder = open_folder((project / Path(credentials.path).expanduser()).resolve())
        return Session(LocalEngine(folder, credentials.sources_in_s3), folder, credentials.prefix)

    from dbt.adapters.wcol.client import Bucket, Coordinator
    from dbt.adapters.wcol.cloudflare import CloudflareEngine

    bucket = Bucket(
        credentials.bucket,
        credentials.s3_endpoint_url,
        credentials.s3_access_key_id,
        credentials.s3_secret_access_key,
    )
    jobs = Coordinator(credentials.url, credentials.token, credentials.job_timeout_seconds)
    return Session(CloudflareEngine(jobs, bucket, credentials.iceberg_catalog), bucket, credentials.prefix)


class Cursor:
    """A query's rows are all here once `execute` returns."""

    def __init__(self, session: Session):
        self._session = session
        self._rows: List[tuple] = []
        self.description: Optional[List[tuple]] = None
        self.run_id: Optional[str] = None
        self.rowcount = -1

    def execute(self, sql: str, bindings: Any = None) -> None:
        if bindings:
            raise DbtRuntimeError("dbt-wcol does not bind query parameters")
        self.run_id, answer = self._session.query(sql)
        types = column_types(answer)
        self.description = [(name, kind, None, None, None, None, None) for name, kind in zip(answer.columns, types)]
        self._rows = [tuple(row) for row in answer.rows]
        self.rowcount = len(self._rows)

    def fetchmany(self, size: int) -> List[tuple]:
        taken, self._rows = self._rows[:size], self._rows[size:]
        return taken

    def fetchall(self) -> List[tuple]:
        return self.fetchmany(len(self._rows))


class Handle:
    def __init__(self, session: Session):
        self.session = session

    def cursor(self) -> Cursor:
        return Cursor(self.session)

    def close(self) -> None:
        pass


class WcolConnectionManager(SQLConnectionManager):
    TYPE = "wcol"

    @classmethod
    def open(cls, connection: Connection) -> Connection:
        if connection.state == ConnectionState.OPEN:
            return connection
        connection.handle = Handle(open_session(connection.credentials))
        connection.state = ConnectionState.OPEN
        return connection

    @contextmanager
    def exception_handler(self, sql: str):
        try:
            yield
        except DbtRuntimeError:
            raise
        except Exception as error:
            raise DbtRuntimeError(str(error)) from error

    @classmethod
    def get_response(cls, cursor: Cursor) -> AdapterResponse:
        return AdapterResponse(_message="OK", code="OK", rows_affected=cursor.rowcount, query_id=cursor.run_id)

    @classmethod
    def data_type_code_to_name(cls, type_code: str) -> str:
        return type_code

    # WCOL has no transactions: dbt's are nothing to run.
    def add_begin_query(self):
        return self.get_thread_connection(), None

    def add_commit_query(self):
        return self.get_thread_connection(), None

    def cancel(self, connection: Connection) -> None:
        connection.handle.session.engine.cancel()
