from dbt.adapters.base import Column


class WcolColumn(Column):
    """A column as a query's answer types it (`wire.column_types`)."""

    @classmethod
    def string_type(cls, size: int) -> str:
        return "VARCHAR"
