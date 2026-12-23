"""WCOL's errors as dbt reports them."""

from typing import Optional

from dbt_common.exceptions import DbtRuntimeError

# Refusals of WCOL's planner that need saying in dbt's terms.
_HINTS = {
    "a JOIN's Parquet export": (
        "a model is written as Parquet, and WCOL cannot write the result of a join as Parquet. "
        "A model can read one table at a time; joins work in tests and in `dbt show`."
    ),
    "a SELECT without FROM": "WCOL needs a ref() or a source() to read from.",
}


class WcolError(DbtRuntimeError):
    """A failure of the coordinator, the bucket or a query. `error_class` is WCOL's, if it named one."""

    def __init__(self, message: str, error_class: Optional[str] = None):
        hint = next((text for found, text in _HINTS.items() if found in message), None)
        parts = [f"{message} ({error_class})" if error_class else message]
        if hint:
            parts.append(hint)
        super().__init__("\n".join(parts))
        self.error_class = error_class
