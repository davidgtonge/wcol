from dbt.adapters.base import AdapterPlugin

from dbt.adapters.wcol.connections import WcolConnectionManager
from dbt.adapters.wcol.credentials import WcolCredentials
from dbt.adapters.wcol.impl import WcolAdapter
from dbt.include import wcol

Plugin = AdapterPlugin(
    adapter=WcolAdapter,
    credentials=WcolCredentials,
    include_path=wcol.PACKAGE_PATH,
)

__all__ = ["Plugin", "WcolAdapter", "WcolConnectionManager", "WcolCredentials"]
