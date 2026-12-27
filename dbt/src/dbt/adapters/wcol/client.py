"""What `cloudflare` talks to: the coordinator over HTTP, and the bucket over R2's S3 API."""

import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import boto3
import requests
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from dbt.adapters.wcol.engine import Rows
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.wire import MAX_BODY_BYTES, Failed, Pending, read_answer

_TRIES = 3
_UNAVAILABLE = {502, 503, 504}
# Files copied at a time.
_COPIES = 8
# One request copies at most 5 GiB: a larger file is copied in parts.
_COPY = TransferConfig(multipart_threshold=1 << 30, multipart_chunksize=512 << 20)


class Coordinator:
    def __init__(self, url: str, token: str, timeout: float, sleep: Callable[[float], None] = time.sleep):
        self._url = url.rstrip("/")
        self._headers = {"Authorization": f"Bearer {token}"}
        self._timeout = timeout
        self._sleep = sleep
        self._http = requests.Session()

    def run(self, job: Mapping[str, Any]) -> Rows:
        """Send `job` and wait until it ends. A job that fails, or runs past the timeout, raises."""
        kind = job["output"]["format"]
        body = json.dumps(job).encode()
        if len(body) > MAX_BODY_BYTES:
            raise WcolError(f"the job request is {len(body)} bytes, and WCOL takes {MAX_BODY_BYTES}")
        deadline = time.monotonic() + self._timeout
        # A job id of our own makes a resent request name the job that the first one started.
        answer = read_answer(*self._send("POST", "/jobs", body), kind)
        wait = 0.1
        while isinstance(answer, Pending):
            if time.monotonic() > deadline:
                raise WcolError(f"job {job['jobId']} did not end in {self._timeout:g} s. It may still be running")
            self._sleep(wait)
            wait = min(wait * 2, 2.0)
            answer = read_answer(*self._send("GET", f"/jobs/{job['jobId']}"), kind)
        if isinstance(answer, Failed):
            raise WcolError(f"job {job['jobId']}: {answer.error}", answer.error_class)
        return answer

    def check(self) -> None:
        """Whether the coordinator is there and takes the token: it knows no job of a new name."""
        status, body = self._send("GET", f"/jobs/dbt-debug-{uuid.uuid4().hex}")
        if status != 404:
            raise WcolError(f"{self._url} answered {status}: {body.get('error')}")

    def _send(self, method: str, path: str, body: Optional[bytes] = None) -> Tuple[int, Dict[str, Any]]:
        for attempt in range(1, _TRIES + 1):
            try:
                response = self._http.request(method, self._url + path, data=body, headers=self._headers, timeout=60)
            except (requests.ConnectionError, requests.Timeout) as error:
                if attempt == _TRIES:
                    raise WcolError(f"cannot reach {self._url}: {error}", "retryable") from error
            else:
                if response.status_code not in _UNAVAILABLE or attempt == _TRIES:
                    return response.status_code, _object(response)
            self._sleep(attempt)
        raise AssertionError("unreachable")


def _object(response: requests.Response) -> Dict[str, Any]:
    try:
        body = response.json()
    except ValueError:
        body = None
    if not isinstance(body, dict):
        raise WcolError(f"{response.url} answered {response.status_code} with no JSON object")
    return body


class Bucket:
    """The bucket that the deployment calls `output`, by its own name."""

    def __init__(self, name: str, endpoint_url: str, access_key_id: str, secret_access_key: str):
        self._name = name
        self._s3 = boto3.session.Session().client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            region_name="auto",
            config=Config(
                s3={"addressing_style": "path"},
                # R2 does not take the checksums that newer SDKs add unasked.
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )

    def read(self, key: str) -> Optional[str]:
        """An object's text, or None when there is none."""
        try:
            return self._s3.get_object(Bucket=self._name, Key=key)["Body"].read().decode()
        except ClientError as error:
            if error.response["Error"]["Code"] == "NoSuchKey":
                return None
            raise self._failed("read", key, error) from error
        except BotoCoreError as error:
            raise self._failed("read", key, error) from error

    def write(self, key: str, text: str) -> None:
        try:
            self._s3.put_object(Bucket=self._name, Key=key, Body=text.encode(), ContentType="application/json")
        except (ClientError, BotoCoreError) as error:
            raise self._failed("write", key, error) from error

    def copy(self, pairs: Sequence[Tuple[str, str]]) -> None:
        """Copy each pair's first key to its second, in the bucket itself: no bytes come here."""
        with ThreadPoolExecutor(_COPIES) as pool:
            list(pool.map(lambda pair: self._copy(*pair), pairs))

    def _copy(self, key: str, to: str) -> None:
        try:
            self._s3.copy({"Bucket": self._name, "Key": key}, self._name, to, Config=_COPY)
        except (ClientError, BotoCoreError) as error:
            raise self._failed("copy", key, error) from error

    def delete(self, keys: Iterable[str]) -> None:
        for key in keys:
            try:
                self._s3.delete_object(Bucket=self._name, Key=key)
            except (ClientError, BotoCoreError) as error:
                raise self._failed("delete", key, error) from error

    def keys(self, prefix: str) -> List[str]:
        try:
            pages = self._s3.get_paginator("list_objects_v2").paginate(Bucket=self._name, Prefix=prefix)
            return [item["Key"] for page in pages for item in page.get("Contents", [])]
        except (ClientError, BotoCoreError) as error:
            raise self._failed("list", prefix, error) from error

    def _failed(self, action: str, key: str, error: Exception) -> WcolError:
        return WcolError(f"cannot {action} {self._name}/{key}: {error}")
