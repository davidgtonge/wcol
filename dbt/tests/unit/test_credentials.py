import pytest

from dbt.adapters.wcol.credentials import WcolCredentials

CLOUDFLARE = {
    "url": "https://wcol.example",
    "token": "t",
    "bucket": "b",
    "s3_endpoint_url": "https://s3.example",
    "s3_access_key_id": "k",
    "s3_secret_access_key": "s",
}


def test_a_target_is_a_path_or_a_deployment():
    here = WcolCredentials(path="data", schema="shop")
    assert dict(here.connection_info()) == {"path": "data", "sources_in_s3": False, "prefix": "dbt", "schema": "shop"}
    there = WcolCredentials(**CLOUDFLARE, schema="shop")
    assert dict(there.connection_info())["url"] == "https://wcol.example"
    assert here.unique_field != there.unique_field


@pytest.mark.parametrize(
    "given, message",
    [
        ({}, "needs path, a folder on this machine, or for Cloudflare url, token"),
        ({"url": "https://wcol.example"}, "needs token, bucket"),
        ({"path": ""}, "cannot be empty"),
        ({"path": "data", "token": "t"}, "takes no token"),
        ({"path": "data", "iceberg_catalog": "main"}, "takes no iceberg_catalog"),
        ({**CLOUDFLARE, "sources_in_s3": True}, "for a target with a path"),
        ({**CLOUDFLARE, "prefix": "/"}, "prefix cannot be empty"),
        *(({"path": "data", "prefix": prefix}, "names a folder in its path") for prefix in ("..", "a/../../b", "a\\..", "c:/x")),
    ],
)
def test_a_target_that_is_neither_or_both_is_refused(given, message):
    with pytest.raises(ValueError, match=message):
        WcolCredentials(**given)
