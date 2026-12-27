from typing import TYPE_CHECKING, Mapping

from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.base import BaseRelation, available
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.sql import SQLAdapter

from dbt.adapters.wcol.column import WcolColumn
from dbt.adapters.wcol.connections import WcolConnectionManager
from dbt.adapters.wcol.refs import Model
from dbt.adapters.wcol.relation import WcolRelation
from dbt.adapters.wcol.seeds import seed_query
from dbt.adapters.wcol.session import Session

if TYPE_CHECKING:
    import agate

# Rows read to tell a table's column types, as answers carry no schema.
TYPE_SAMPLE_ROWS = 100


class WcolAdapter(SQLAdapter):
    """
    The relations are the catalogue entries (`layout`), so what a warehouse
    adapter does with SQL statements about tables is done here with `Objects`.
    """

    ConnectionManager = WcolConnectionManager
    Relation = WcolRelation
    Column = WcolColumn

    @classmethod
    def date_function(cls) -> str:
        return "current_timestamp"

    def is_cancelable(self) -> bool:
        """The coordinator has no way to stop a job."""
        return self.config.credentials.path is not None

    def debug_query(self) -> None:
        self._session().check()

    @available.parse(lambda *a, **k: AdapterResponse(_message="OK"))
    def build_table(self, relation: BaseRelation, sql: str) -> AdapterResponse:
        sql = self.connections._add_query_comment(sql)
        built = self._session().build(Model(relation.schema, relation.identifier), sql)
        return AdapterResponse(_message=f"BUILT {built.files} file(s)", code="BUILT", query_id=built.run_id)

    @available.parse(lambda *a, **k: AdapterResponse(_message="OK"))
    def build_seed(self, relation: BaseRelation, seed: "agate.Table", types: Mapping[str, str]) -> AdapterResponse:
        if self.config.credentials.path is None:
            raise DbtRuntimeError(
                "dbt-wcol does not support seeds on Cloudflare: the adapter does not copy files there. "
                "Put the file in the bucket as Parquet and declare it as a source"
            )
        table = Model(relation.schema, relation.identifier)
        return self.build_table(relation, seed_query(table, seed.original_abspath, seed.column_names, types))

    def list_schemas(self, database: str) -> list:
        return self._session().schemas()

    def check_schema_exists(self, database: str, schema: str) -> bool:
        return schema in self._session().schemas()

    def create_schema(self, relation: BaseRelation) -> None:
        """A schema is a part of its tables' keys: there is nothing to create."""

    def drop_schema(self, relation: BaseRelation) -> None:
        session = self._session()
        for identifier in session.tables(relation.schema):
            session.drop(Model(relation.schema, identifier))
        self.cache.drop_schema(relation.database, relation.schema)

    def list_relations_without_caching(self, schema_relation: BaseRelation) -> list:
        return [
            self.Relation.create(
                database=schema_relation.database,
                schema=schema_relation.schema,
                identifier=identifier,
                type=RelationType.Table,
            )
            for identifier in self._session().tables(schema_relation.schema)
        ]

    def get_columns_in_relation(self, relation: BaseRelation) -> list:
        unbuilt = not relation.source_at and relation.identifier not in self._session().tables(relation.schema)
        if unbuilt:
            return []
        _, cursor = self.add_query(f"SELECT * FROM {relation.render()} LIMIT {TYPE_SAMPLE_ROWS}", auto_begin=False)
        return [WcolColumn(column[0], column[1]) for column in cursor.description]

    def drop_relation(self, relation: BaseRelation) -> None:
        self.cache_dropped(relation)
        self._session().drop(Model(relation.schema, relation.identifier))

    def rename_relation(self, from_relation: BaseRelation, to_relation: BaseRelation) -> None:
        raise DbtRuntimeError("dbt-wcol cannot rename a relation")

    def truncate_relation(self, relation: BaseRelation) -> None:
        raise DbtRuntimeError("dbt-wcol cannot truncate a relation: WCOL does not change a table's rows")

    def expand_column_types(self, goal: BaseRelation, current: BaseRelation) -> None:
        raise DbtRuntimeError("dbt-wcol cannot change a column's type")

    def _session(self) -> Session:
        return self.connections.get_thread_connection().handle.session
