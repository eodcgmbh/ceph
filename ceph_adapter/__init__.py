"""ceph-adapter: a friendly boto3 wrapper for the Ceph RADOS Gateway (S3).

Public API:
    CephAdapter        -- bucket administration and object I/O
    CephPolicyBuilder  -- fluent builder for S3 bucket policies
    BucketError        -- raised on bucket-level failures
"""

from ceph_adapter.adapter import BucketError, CephAdapter, CephPolicyBuilder

__all__ = ["CephAdapter", "CephPolicyBuilder", "BucketError"]
