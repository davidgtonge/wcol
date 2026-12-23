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
        self.copies_before_failure = None
        self.keeps_files = False

    def read(self, key):
        return self.objects.get(key)

    def write(self, key, text):
        self.objects[key] = text

    def copy(self, pairs):
        for index, (key, to) in enumerate(pairs):
            if index == self.copies_before_failure:
                raise WcolError("cannot copy")
            self.objects[to] = self.objects[key]

    def delete(self, keys):
        for key in keys:
            if self.keeps_files and not key.endswith(".json"):
                raise WcolError("cannot delete")
            self.objects.pop(key, None)

    def keys(self, prefix):
        return [key for key in self.objects if key.startswith(prefix)]


class Jobs:
    """A coordinator that publishes `parts` for a Parquet job, or fails it."""

    def __init__(self, bucket, parts=("p0", "p1"), error=None, publish_as=None, meanwhile=None):
        self.bucket, self.parts, self.error, self.publish_as = bucket, parts, error, publish_as
        self.meanwhile = meanwhile
        self.sent = []

    def run(self, job):
        self.sent.append(job)
        if self.error:
            raise WcolError(self.error)
        if job["output"]["format"] == "parquet":
            keys = [f"_jobs/{job['jobId']}/{part}" for part in self.parts]
            self.bucket.objects.update({key: key for key in keys})
            manifest = {"jobId": self.publish_as or job["jobId"], "parts": [{"objectKey": key} for key in keys]}
            self.bucket.objects[job["output"]["prefix"] + "_manifest.json"] = json.dumps(manifest)
            if self.meanwhile:
                self.meanwhile()
        return wire.Done()


def session(bucket, **jobs):
    return Session(Jobs(bucket, **jobs), bucket, "dbt")


def builds(bucket):
    """The builds of ORDERS whose files are in the bucket."""
    return {key.split("/")[4] for key in bucket.objects if key.startswith("dbt/tables/shop/orders/")}


def read_files(bucket):
    """What a query of ORDERS reads, each file of which is there."""
    reader = session(bucket)
    reader.query(f"select * from {render('shop', 'orders', ORDERS)}")
    source = reader.jobs.sent[0]["sources"]["shop.orders"]
    assert source["bucket"] == "output"
    return [bucket.objects[key] for key in source["keys"]]


def test_a_built_table_is_its_jobs_files_in_a_folder_of_its_own():
    bucket = Bucket()
    built = session(bucket).build(ORDERS, SQL)
    assert built.files == 2
    assert read_files(bucket) == [f"_jobs/{built.job_id}/p0", f"_jobs/{built.job_id}/p1"]
    folder = f"dbt/tables/shop/orders/{built.job_id}/"
    assert set(bucket.objects) == {ENTRY, f"{folder}part-00000.parquet", f"{folder}part-00001.parquet"}
    assert session(bucket).tables("shop") == ["orders"] and session(bucket).schemas() == ["shop"]


def test_a_replaced_build_stays_until_the_next_one():
    bucket = Bucket()
    first, second, third = (session(bucket).build(ORDERS, SQL).job_id for _ in range(3))
    assert builds(bucket) == {second, third}


def test_a_build_leaves_the_files_of_another_that_runs_beside_it():
    bucket = Bucket()
    session(bucket).build(ORDERS, SQL)
    session(bucket).build(ORDERS, SQL)

    def others():
        for _ in range(3):
            session(bucket).build(ORDERS, SQL)

    last = session(bucket, meanwhile=others).build(ORDERS, SQL)
    assert last.job_id in builds(bucket)
    assert read_files(bucket) == [f"_jobs/{last.job_id}/p0", f"_jobs/{last.job_id}/p1"]


def test_a_copy_that_fails_leaves_the_table_and_no_files():
    bucket = Bucket()
    session(bucket).build(ORDERS, SQL)
    before = dict(bucket.objects)
    bucket.copies_before_failure = 1
    with pytest.raises(WcolError, match="cannot copy"):
        session(bucket).build(ORDERS, SQL)
    assert bucket.objects == before


def test_old_files_that_cannot_be_deleted_do_not_fail_a_build():
    bucket = Bucket()
    bucket.keeps_files = True
    built = session(bucket).build(ORDERS, SQL)
    assert read_files(bucket) == [f"_jobs/{built.job_id}/p0", f"_jobs/{built.job_id}/p1"]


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


def test_a_dropped_table_leaves_nothing():
    bucket = Bucket()
    one = session(bucket)
    one.build(ORDERS, SQL)
    one.build(ORDERS, SQL)
    one.drop(ORDERS)
    one.drop(ORDERS)
    assert bucket.objects == {}


def test_names_that_would_leave_the_prefix_are_refused():
    with pytest.raises(WcolError, match="cannot name"):
        session(Bucket()).build(Model("..", "orders"), SQL)
