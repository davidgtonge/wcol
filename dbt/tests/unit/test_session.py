"""Building a table, with the coordinator and the bucket as plain objects."""

import json

import pytest

from dbt.adapters.wcol import wire
from dbt.adapters.wcol.errors import WcolError
from dbt.adapters.wcol.refs import Files, Model, render
from dbt.adapters.wcol.session import Session

ORDERS = Model("shop", "orders")
ENTRY = "dbt/catalog/shop/orders.json"
SQL = f"select id from {render('raw', 'orders', Files('output', ('raw/orders.parquet',)))}"


class Bucket:
    def __init__(self):
        self.objects = {}

    def read(self, key):
        return self.objects.get(key)

    def write(self, key, text):
        self.objects[key] = text

    def delete(self, key):
        self.objects.pop(key, None)

    def keys(self, prefix):
        return [key for key in self.objects if key.startswith(prefix)]


class Jobs:
    """A coordinator that publishes `parts` for a Parquet job, or fails it."""

    def __init__(self, bucket, parts=("p0", "p1"), error=None, publish_as=None):
        self.bucket, self.parts, self.error, self.publish_as = bucket, parts, error, publish_as
        self.sent = []

    def run(self, job):
        self.sent.append(job)
        if self.error:
            raise WcolError(self.error)
        if job["output"]["format"] == "parquet":
            manifest = {"jobId": self.publish_as or job["jobId"], "parts": [{"objectKey": part} for part in self.parts]}
            self.bucket.objects[job["output"]["prefix"] + "_manifest.json"] = json.dumps(manifest)
        return wire.Done()


def session(bucket, **jobs):
    return Session(Jobs(bucket, **jobs), bucket, "dbt")


def test_a_built_table_is_read_by_its_files():
    bucket = Bucket()
    built = session(bucket).build(ORDERS, SQL)
    assert built.files == 2
    reader = session(bucket)
    reader.query(f"select * from {render('shop', 'orders', ORDERS)}")
    assert reader.jobs.sent[0]["sources"] == {"shop.orders": {"bucket": "output", "keys": ["p0", "p1"]}}
    assert reader.tables("shop") == ["orders"] and reader.schemas() == ["shop"]


def test_each_build_writes_to_a_prefix_of_its_own():
    bucket = Bucket()
    one = session(bucket)
    one.build(ORDERS, SQL)
    one.build(ORDERS, SQL)
    first, second = (job["output"]["prefix"] for job in one.jobs.sent)
    assert first != second and first.startswith("dbt/tables/shop/orders/")


@pytest.mark.parametrize(
    "failure",
    [{"error": "the job failed"}, {"parts": ()}, {"publish_as": "another"}],
    ids=["job fails", "no files", "not our manifest"],
)
def test_a_build_that_is_not_complete_leaves_the_table(failure):
    bucket = Bucket()
    session(bucket).build(ORDERS, SQL)
    before = bucket.objects[ENTRY]
    with pytest.raises(WcolError):
        session(bucket, **failure).build(ORDERS, SQL)
    assert bucket.objects[ENTRY] == before


def test_a_completed_job_without_a_manifest_in_the_bucket_is_an_error():
    bucket = Bucket()
    jobs = Jobs(Bucket())  # publishes elsewhere, as when the profile names the wrong bucket
    with pytest.raises(WcolError, match="is the profile's bucket"):
        Session(jobs, bucket, "dbt").build(ORDERS, SQL)
    assert bucket.objects == {}


def test_reading_what_is_not_built_and_a_query_of_no_table():
    with pytest.raises(WcolError, match="shop.orders is not built"):
        session(Bucket()).query(f"select * from {render('shop', 'orders', ORDERS)}")
    with pytest.raises(WcolError, match="no ref"):
        session(Bucket()).query("select 1")


def test_a_dropped_table_keeps_its_files():
    bucket = Bucket()
    one = session(bucket)
    one.build(ORDERS, SQL)
    one.drop(ORDERS)
    assert one.tables("shop") == [] and any(key.endswith("_manifest.json") for key in bucket.objects)


def test_names_that_would_leave_the_prefix_are_refused():
    with pytest.raises(WcolError, match="cannot name"):
        session(Bucket()).build(Model("..", "orders"), SQL)
