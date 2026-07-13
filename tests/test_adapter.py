"""Tests for CephAdapter wiring that does not require a live gateway.

Constructing a ``CephAdapter`` performs no network I/O -- it only builds the
boto3 client and applies our botocore customisations -- so we can assert those
customisations directly. Anything that actually talks to Ceph is left to
integration testing against a real RGW.
"""

import pytest
from botocore.handlers import validate_bucket_name
from botocore.stub import Stubber
from pydantic import SecretStr

from ceph_adapter import CephAdapter


def make_adapter():
    return CephAdapter(
        url="http://localhost:9000",
        access_key="access",
        secret_key="secret",
    )


def test_credentials_are_wrapped_in_secretstr():
    adapter = CephAdapter(
        url="http://localhost:9000",
        access_key=SecretStr("access"),
        secret_key="secret",
    )
    assert isinstance(adapter.access_key, SecretStr)
    assert isinstance(adapter.secret_key, SecretStr)
    assert adapter.get_credentials() == {
        "url": "http://localhost:9000",
        "access_key": "access",
        "secret_key": "secret",
    }


def test_bucket_name_validation_handler_is_removed():
    """Tenant buckets are addressed as ``tenant:bucket``; the constructor must
    unregister botocore's ``validate_bucket_name`` so the ``:`` is allowed.
    """
    adapter = make_adapter()
    handlers = adapter.s3_client.meta.events._emitter._handlers.prefix_search(
        "before-parameter-build.s3"
    )
    assert validate_bucket_name not in handlers


def test_uses_path_style_addressing():
    adapter = make_adapter()
    assert adapter.s3_client.meta.config.s3["addressing_style"] == "path"


def test_combine_name():
    assert CephAdapter._combine_name("bucket", "acme") == "acme:bucket"
    assert CephAdapter._combine_name("bucket", None) == "bucket"
    assert CephAdapter._combine_name("bucket", "") == "bucket"


@pytest.mark.parametrize(
    "owner_id,expected",
    [
        ("acme$alice", "acme"),  # tenanted user -> tenant before "$"
        ("alice", ""),  # untenanted user -> empty tenant
        ("", ""),  # no owner id at all
    ],
)
def test_get_tenant_parses_owner_id(owner_id, expected):
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response(
            "list_buckets",
            {"Buckets": [], "Owner": {"ID": owner_id, "DisplayName": "x"}},
        )
        assert adapter.get_tenant() == expected


def test_get_tenant_handles_missing_owner():
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response("list_buckets", {"Buckets": []})
        assert adapter.get_tenant() == ""
