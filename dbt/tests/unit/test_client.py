"""The coordinator client against a scripted transport."""

import pytest
import requests

from dbt.adapters.wcol import wire
from dbt.adapters.wcol.client import Coordinator
from dbt.adapters.wcol.errors import WcolError

JOB = wire.json_job("j", {}, "select")


class Response:
    url = "http://wcol"

    def __init__(self, status, body):
        self.status_code, self.body = status, body

    def json(self):
        return self.body


def coordinator(*script, timeout=60):
    client = Coordinator("http://wcol/", "secret", timeout, sleep=lambda _: None)
    answers, asked = list(script), []

    def request(method, url, **kwargs):
        asked.append((method, url, kwargs["data"]))
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return Response(*answer)

    client._http.request = request
    return client, asked


def test_polls_until_the_job_ends():
    done = {"state": "completed", "result": {"columns": ["n"], "rows": [[1]]}}
    client, asked = coordinator((202, {"state": "running"}), (200, {"state": "running"}), (200, done))
    assert client.run(JOB).rows == [[1]]
    assert [(method, url) for method, url, _ in asked] == [("POST", "http://wcol/jobs")] + [("GET", "http://wcol/jobs/j")] * 2


def test_a_request_lost_on_the_way_is_sent_again_under_the_same_job_id():
    client, asked = coordinator(requests.ConnectionError(), (503, {}), (200, {"columns": [], "rows": []}))
    client.run(JOB)
    assert len({body for _, _, body in asked}) == 1 and len(asked) == 3


def test_a_failed_job_is_not_sent_again():
    client, asked = coordinator((500, {"jobId": "j", "error": "boom", "errorClass": "bug"}))
    with pytest.raises(WcolError, match="boom"):
        client.run(JOB)
    assert len(asked) == 1


def test_gives_up_on_a_job_past_its_timeout():
    client, _ = coordinator((202, {"state": "running"}), timeout=-1)
    with pytest.raises(WcolError, match="may still be running"):
        client.run(JOB)


def test_a_request_too_large_for_wcol_is_not_sent():
    client, asked = coordinator()
    with pytest.raises(WcolError, match="takes"):
        client.run(wire.json_job("j", {}, "x" * 300_000))
    assert asked == []
