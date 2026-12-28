import re
from dataclasses import dataclass
from typing import Optional

from dbt.adapters.contracts.connection import Credentials

_CLOUDFLARE = ("url", "token", "bucket", "s3_endpoint_url", "s3_access_key_id", "s3_secret_access_key")
# None of them `..`, which would lead out.
_FOLDERS = re.compile(r"[\w-][\w. -]*(/[\w-][\w. -]*)*")


@dataclass
class WcolCredentials(Credentials):
    """
    A profile's target, which is one of two. With `path` WCOL runs inside dbt, on files in that
    folder. Else it runs on Cloudflare: `bucket` and the S3 settings reach the bucket that the
    deployment calls `output`, as the job API neither lists an export's files nor keeps table
    names. WCOL has no databases; `database` is only dbt's.
    """

    path: Optional[str] = None
    # Whether a source beside that folder may be in S3. The engine finds the credentials itself.
    sources_in_s3: bool = False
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
        given = [name for name in _CLOUDFLARE if getattr(self, name)]
        if self.path is None:
            missing = [name for name in _CLOUDFLARE if name not in given]
            if not given:
                raise ValueError(f"a wcol target needs path, a folder on this machine, or for Cloudflare {', '.join(missing)}")
            if missing:
                raise ValueError(f"a wcol target needs {', '.join(missing)}")
            if self.sources_in_s3:
                raise ValueError("sources_in_s3 is for a target with a path: one on Cloudflare reads its own buckets")
        else:
            if not self.path:
                raise ValueError("a wcol target's path cannot be empty: write . for the project's folder")
            others = given + (["iceberg_catalog"] if self.iceberg_catalog else [])
            if others:
                raise ValueError(f"a wcol target with a path is on this machine, and takes no {', '.join(others)}")
        self.prefix = self.prefix.strip("/")
        if not self.prefix:
            raise ValueError("a wcol target's prefix cannot be empty")
        if self.path is not None and not _FOLDERS.fullmatch(self.prefix):
            raise ValueError(f"a wcol target's prefix names a folder in its path, which {self.prefix!r} cannot")

    @property
    def type(self) -> str:
        return "wcol"

    @property
    def unique_field(self) -> str:
        return self.url if self.path is None else self.path

    def _connection_keys(self):
        if self.path is not None:
            return ("path", "sources_in_s3", "prefix", "schema")
        return ("url", "bucket", "prefix", "schema", "s3_endpoint_url", "iceberg_catalog", "job_timeout_seconds")
