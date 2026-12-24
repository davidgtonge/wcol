from dataclasses import dataclass
from typing import Optional

from dbt.adapters.contracts.connection import Credentials


@dataclass
class WcolCredentials(Credentials):
    """
    A profile's target. `bucket` and the S3 settings reach the bucket that the deployment
    calls `output`: the job API neither lists an export's files nor keeps table names.
    WCOL has no databases; `database` is only dbt's.
    """

    url: str = ""
    token: str = ""
    bucket: str = ""
    s3_endpoint_url: str = ""
    s3_access_key_id: str = ""
    s3_secret_access_key: str = ""
    database: str = "wcol"
    schema: str = "main"
    prefix: str = "dbt"
    iceberg_catalog: Optional[str] = None
    job_timeout_seconds: int = 900

    def __post_init__(self) -> None:
        required = ("url", "token", "bucket", "s3_endpoint_url", "s3_access_key_id", "s3_secret_access_key")
        missing = [name for name in required if not getattr(self, name)]
        if missing:
            raise ValueError(f"a wcol target needs {', '.join(missing)}")
        self.prefix = self.prefix.strip("/")
        if not self.prefix:
            raise ValueError("a wcol target's prefix cannot be empty")

    @property
    def type(self) -> str:
        return "wcol"

    @property
    def unique_field(self) -> str:
        return self.url

    def _connection_keys(self):
        return ("url", "bucket", "prefix", "schema", "s3_endpoint_url", "iceberg_catalog", "job_timeout_seconds")
