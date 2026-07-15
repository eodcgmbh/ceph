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


def test_list_files_follows_pagination():
    """A bucket with more than one page of objects must be returned in full,
    not truncated to the first 1000-key page.
    """
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response(
            "list_objects",
            {
                "Contents": [{"Key": "a"}, {"Key": "b"}],
                "IsTruncated": True,
                "NextMarker": "b",
            },
        )
        stubber.add_response(
            "list_objects",
            {"Contents": [{"Key": "c"}], "IsTruncated": False},
        )
        assert adapter.list_files(bucket_name="bucket") == ["a", "b", "c"]


def test_list_files_empty():
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response("list_objects", {"IsTruncated": False})
        assert adapter.list_files(bucket_name="bucket") == []


def test_list_files_verbose_returns_metadata():
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response(
            "list_objects",
            {"Contents": [{"Key": "a", "Size": 5}], "IsTruncated": False},
        )
        result = adapter.list_files(bucket_name="bucket", verbose=True)
    assert result == [{"Key": "a", "Size": 5}]


def test_describe_bucket_without_rgw_headers_falls_back_to_listing():
    """No x-rgw-* headers (e.g. AWS/older RGW): counts are None and emptiness
    is derived from a one-key listing.
    """
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response("head_bucket", {})
        stubber.add_response(
            "get_bucket_acl",
            {"Owner": {"ID": "acme$alice", "DisplayName": "x"}, "Grants": []},
        )
        stubber.add_response("list_objects_v2", {"KeyCount": 0})
        info = adapter.describe_bucket(bucket_name="bucket", tenant_name="acme")

    assert info == {
        "url": "http://localhost:9000",
        "name": "bucket",
        "resolved": "acme:bucket",
        "owner": "acme$alice",
        "object_count": None,
        "bytes_used": None,
        "size": None,
        "unit": "B",
        "empty": True,
    }


def test_describe_bucket_uses_rgw_usage_headers():
    """When Ceph returns x-rgw-* headers, object_count/bytes_used are populated
    and emptiness is derived from the count -- no listing call is made.
    """
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response(
            "head_bucket",
            {
                "ResponseMetadata": {
                    "HTTPHeaders": {
                        "x-rgw-object-count": "260",
                        "x-rgw-bytes-used": "1342013096",
                    }
                }
            },
        )
        stubber.add_response(
            "get_bucket_acl",
            {"Owner": {"ID": "acme$alice", "DisplayName": "x"}, "Grants": []},
        )
        # deliberately no list_objects_v2 stub: it must not be called
        info = adapter.describe_bucket(bucket_name="bucket", unit="GB")
        stubber.assert_no_pending_responses()

    assert info["object_count"] == 260
    assert info["bytes_used"] == 1342013096
    assert info["size"] == 1342013096 / 1000**3
    assert info["unit"] == "GB"
    assert info["empty"] is False


def test_describe_bucket_owner_forbidden_is_none():
    """head succeeds but the caller may not read the ACL -> owner is None,
    not an error (mirrors the real "list but not read" situation).
    """
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response("head_bucket", {})
        stubber.add_client_error(
            "get_bucket_acl", service_error_code="AccessDenied", http_status_code=403
        )
        stubber.add_response("list_objects_v2", {"KeyCount": 1})
        info = adapter.describe_bucket(bucket_name="bucket")

    assert info["owner"] is None
    assert info["empty"] is False


def test_describe_bucket_missing_raises_bucketerror():
    from ceph_adapter import BucketError

    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_client_error(
            "head_bucket", service_error_code="404", http_status_code=404
        )
        with pytest.raises(BucketError):
            adapter.describe_bucket(bucket_name="nope")


def test_create_bucket_without_grant_skips_policy():
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        # bucket_exists -> head_bucket 404 -> False
        stubber.add_client_error(
            "head_bucket", service_error_code="404", http_status_code=404
        )
        stubber.add_response("create_bucket", {})
        stubber.add_response("put_bucket_acl", {})
        # no put_bucket_policy expected when grant_user is None
        adapter.create_bucket(bucket_name="new")
        stubber.assert_no_pending_responses()


def test_create_bucket_with_grant_attaches_policy():
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_client_error(
            "head_bucket", service_error_code="404", http_status_code=404
        )
        stubber.add_response("create_bucket", {})
        stubber.add_response("put_bucket_acl", {})
        stubber.add_response("put_bucket_policy", {})
        adapter.create_bucket(bucket_name="new", grant_user="alice", tenant_name="acme")
        stubber.assert_no_pending_responses()


def test_create_bucket_existing_raises():
    from ceph_adapter import BucketError

    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response("head_bucket", {})  # exists -> True
        with pytest.raises(BucketError):
            adapter.create_bucket(bucket_name="taken")


def test_stat_file():
    import datetime

    adapter = make_adapter()
    when = datetime.datetime(2025, 6, 17, 10, 28, 31, tzinfo=datetime.timezone.utc)
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response(
            "head_object",
            {
                "ContentLength": 18624770,
                "LastModified": when,
                "ContentType": "binary/octet-stream",
                "ETag": '"a5a9"',
                "Metadata": {"foo": "bar"},
            },
        )
        info = adapter.stat_file(bucket_name="bucket", file_name="k.tif", unit="MB")

    assert info == {
        "bytes": 18624770,
        "size": 18624770 / 1000**2,
        "unit": "MB",
        "last_modified": when,
        "content_type": "binary/octet-stream",
        "etag": '"a5a9"',
        "metadata": {"foo": "bar"},
    }


@pytest.mark.parametrize(
    "num_bytes,unit,expected",
    [
        (1500, "B", 1500),  # bytes unchanged, stays int
        (1000, "KB", 1.0),
        (1000, "kb", 1.0),  # case-insensitive
        (1024, "KiB", 1.0),
        (1342013096, "GB", 1342013096 / 1000**3),
        (2 * 1024**3, "GiB", 2.0),
        (None, "GB", None),  # None passes through
    ],
)
def test_convert_bytes(num_bytes, unit, expected):
    assert CephAdapter.convert_bytes(num_bytes, unit) == expected


def test_convert_bytes_rejects_unknown_unit():
    with pytest.raises(ValueError):
        CephAdapter.convert_bytes(1000, "furlongs")


def test_get_quota_parses_headers_and_maps_unlimited_to_none():
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response(
            "head_bucket",
            {
                "ResponseMetadata": {
                    "HTTPHeaders": {
                        "x-rgw-quota-bucket-size": "-1",  # unlimited -> None
                        "x-rgw-quota-bucket-objects": "-1",
                        "x-rgw-quota-user-size": "1073741824000",
                        "x-rgw-quota-user-objects": "-1",
                        "x-rgw-quota-max-buckets": "1000",
                    }
                }
            },
        )
        quota = adapter.get_quota(bucket_name="bucket", unit="GiB")

    assert quota == {
        "bucket_max_bytes": None,
        "bucket_max_objects": None,
        "user_max_bytes": 1073741824000,
        "user_max_objects": None,
        "max_buckets": 1000,
        "bucket_max": None,  # no per-bucket cap -> None even with a unit
        "user_max": 1000.0,  # 1073741824000 / 1024**3
        "unit": "GiB",
    }


def test_get_quota_no_headers_all_none():
    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_response("head_bucket", {})
        quota = adapter.get_quota(bucket_name="bucket")
    # every limit is None; unit defaults to "B"
    assert quota["unit"] == "B"
    assert all(v is None for k, v in quota.items() if k != "unit")


def test_get_quota_missing_bucket_raises():
    from ceph_adapter import BucketError

    adapter = make_adapter()
    with Stubber(adapter.s3_client) as stubber:
        stubber.add_client_error(
            "head_bucket", service_error_code="404", http_status_code=404
        )
        with pytest.raises(BucketError):
            adapter.get_quota(bucket_name="nope")
