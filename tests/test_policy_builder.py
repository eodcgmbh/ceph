"""Tests for CephPolicyBuilder.

These exercise our own policy-construction logic (no network, no boto3 calls),
which is the part of the library worth unit-testing. The Ceph-specific S3
behaviour cannot be faithfully mocked, so it is intentionally left to
integration testing against a real gateway.
"""

import json
import os

import pytest

from ceph_adapter import CephPolicyBuilder


def test_full_privileges_single_user():
    policy = (
        CephPolicyBuilder("full")
        .add_users_full_privileges("mybucket", tenant_users=[("acme", "alice")])
        .build()
    )

    assert policy["Version"] == "2012-10-17"
    (statement,) = policy["Statement"]
    assert statement["Effect"] == "Allow"
    assert statement["Principal"] == {"AWS": ["arn:aws:iam::acme:user/alice"]}
    assert set(statement["Action"]) == {
        "s3:ListBucket",
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
    }
    assert statement["Resource"] == [
        "arn:aws:s3:::mybucket",
        "arn:aws:s3:::mybucket/*",
    ]


@pytest.mark.parametrize(
    "method,expected_actions",
    [
        ("add_users_read_privileges", {"s3:ListBucket", "s3:GetObject"}),
        ("add_users_write_privileges", {"s3:PutObject"}),
        ("add_users_delete_privileges", {"s3:DeleteObject"}),
    ],
)
def test_privilege_helpers_emit_expected_actions(method, expected_actions):
    builder = CephPolicyBuilder("p")
    getattr(builder, method)("bucket", tenant_users=[("t", "u")])
    (statement,) = builder.build()["Statement"]
    assert set(statement["Action"]) == expected_actions


def test_privilege_helpers_require_users():
    with pytest.raises(AssertionError):
        CephPolicyBuilder("p").add_users_read_privileges("bucket")


def test_untenanted_user_principal_is_bare_name():
    policy = (
        CephPolicyBuilder("p")
        .add_users_read_privileges("bucket", tenant_users=[(None, "bob")])
        .build()
    )
    (statement,) = policy["Statement"]
    assert statement["Principal"] == {"AWS": ["bob"]}


def test_public_principal_is_wildcard():
    policy = (
        CephPolicyBuilder("public")
        .add_entry(
            "bucket",
            object_names=["*"],
            privileges=["s3:GetObject"],
            tenant_users="*",
        )
        .build()
    )
    (statement,) = policy["Statement"]
    assert statement["Principal"] == "*"


def test_deny_and_conditions():
    condition = {"IpAddress": {"aws:SourceIp": "10.0.0.0/24"}}
    policy = (
        CephPolicyBuilder("p")
        .add_entry(
            "bucket",
            privileges=["s3:GetObject"],
            tenant_users=[("t", "u")],
            conditions=condition,
            allow=False,
        )
        .build()
    )
    (statement,) = policy["Statement"]
    assert statement["Effect"] == "Deny"
    assert statement["Condition"] == condition


def test_no_condition_key_when_absent():
    policy = (
        CephPolicyBuilder("p").add_entry("bucket", tenant_users=[("t", "u")]).build()
    )
    (statement,) = policy["Statement"]
    assert "Condition" not in statement


def test_object_scoped_resources():
    policy = (
        CephPolicyBuilder("p")
        .add_entry(
            "bucket",
            object_names=["reports/*", "public.txt"],
            privileges=["s3:GetObject"],
            tenant_users="*",
        )
        .build()
    )
    (statement,) = policy["Statement"]
    assert statement["Resource"] == [
        "arn:aws:s3:::bucket",
        "arn:aws:s3:::bucket/reports/*",
        "arn:aws:s3:::bucket/public.txt",
    ]


def test_chaining_accumulates_statements():
    policy = (
        CephPolicyBuilder("p")
        .add_users_read_privileges("bucket", tenant_users=[("t", "reader")])
        .add_users_write_privileges("bucket", tenant_users=[("t", "writer")])
        .build()
    )
    assert len(policy["Statement"]) == 2


def test_fresh_builder_is_isolated():
    """A second builder must not inherit the first builder's statements
    (regression guard for the former class-level mutable ``policy`` default).
    """
    CephPolicyBuilder("first").add_entry("b", tenant_users="*")
    assert CephPolicyBuilder("second").build()["Statement"] == []


def test_write_policy_file(tmp_path):
    builder = CephPolicyBuilder("p").add_entry("bucket", tenant_users="*")
    out = builder.write_policy_file("mypolicy", str(tmp_path))

    assert out == os.path.join(str(tmp_path), "mypolicy.json")
    with open(out) as handle:
        written = json.load(handle)
    assert written == builder.build()
