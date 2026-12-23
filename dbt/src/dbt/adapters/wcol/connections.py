from contextlib import contextmanager
from typing import Any, List, Optional

from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.contracts.connection import AdapterResponse, Connection, ConnectionState
from dbt.adapters.sql import SQLConnectionManager

from dbt.adapters.wcol.client import Bucket, Coordinator
from dbt.adapters.wcol.session import Session
from dbt.adapters.wcol.wire import column_types


class Cursor:
    """A query is one job; its rows are all here once `execute` returns."""

    def __init__(self, session: Session):
        self._session = session
        self._rows: List[tuple] = []
        self.description: Optional[List[tuple]] = None
        self.job_id: Optional[str] = None
        self.rowcount = -1

    def execute(self, sql: str, bindings: Any = None) -> None:
        if bindings:
            raise DbtRuntimeError("dbt-wcol does not bind query parameters")
        self.job_id, done = self._session.query(sql)
        types = column_types(done.columns, done.rows)
        self.description = [(name, kind, None, None, None, None, None) for name, kind in zip(done.columns, types)]
        self._rows = [tuple(row) for row in done.rows]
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
        credentials = connection.credentials
        connection.handle = Handle(
            Session(
                Coordinator(credentials.url, credentials.token, credentials.job_timeout_seconds),
                Bucket(
                    credentials.bucket,
                    credentials.s3_endpoint_url,
                    credentials.s3_access_key_id,
                    credentials.s3_secret_access_key,
                ),
                credentials.prefix,
                credentials.iceberg_catalog,
            )
        )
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
        return AdapterResponse(_message="OK", code="OK", rows_affected=cursor.rowcount, query_id=cursor.job_id)

    @classmethod
    def data_type_code_to_name(cls, type_code: str) -> str:
        return type_code

    # WCOL has no transactions: dbt's are nothing to run.
    def add_begin_query(self):
        return self.get_thread_connection(), None

    def add_commit_query(self):
        return self.get_thread_connection(), None

    def cancel(self, connection: Connection) -> None:
        pass
