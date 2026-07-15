import json
import os
from pathlib import Path
from typing import Any, TypedDict

import boto3
import fsspec
from botocore.client import Config
from botocore.exceptions import ClientError
from botocore.handlers import validate_bucket_name
from pydantic import SecretStr
from typing_extensions import Self


class CephAdapter:
    """Convenience wrapper around boto3's S3 client for a Ceph RADOS Gateway.

    Tenants
    -------
    Ceph RGW namespaces buckets per *tenant* and addresses a tenanted bucket as
    ``"tenant:bucket"``. Every data/policy method therefore takes an optional
    ``tenant_name``; when given, the adapter joins it to the bucket name via
    :meth:`_combine_name`. When omitted, the bare bucket name is used and the
    request resolves against the tenant of the authenticated credentials.

    Note that *creating* a bucket (:meth:`create_bucket`) always happens in
    the tenant of the authenticated credentials -- the S3 API does not let you
    create a bucket inside an arbitrary tenant. There, ``tenant_name`` only
    feeds the generated grant policy's principal ARN, not the create call.

    Exceptions
    ----------
    Methods that reach the gateway may raise
    :class:`botocore.exceptions.ClientError` (network failure, permission
    denied, unknown bucket, ...). The bucket-lifecycle helpers
    (:meth:`create_bucket`, :meth:`delete_bucket`,
    :meth:`bucket_exists`) translate those into :class:`BucketError` so callers
    can handle bucket problems without importing botocore. Individual method
    docstrings note their specific failure modes.
    """

    def __call__(self, *args: Any, **kwargs: Any) -> Self:
        return self

    def __init__(
        self,
        url: str,
        access_key: str | SecretStr,
        secret_key: str | SecretStr,
    ):
        self.access_key = (
            access_key if isinstance(access_key, SecretStr) else SecretStr(access_key)
        )
        self.secret_key = (
            secret_key if isinstance(secret_key, SecretStr) else SecretStr(secret_key)
        )
        self.url = url
        self.s3_client = boto3.client(
            "s3",
            aws_access_key_id=self.access_key.get_secret_value(),
            aws_secret_access_key=self.secret_key.get_secret_value(),
            endpoint_url=url,
            # Ceph RGW is reached through a custom endpoint and addresses
            # tenant buckets as ``tenant:bucket``; path-style addressing keeps
            # the bucket name in the request path instead of the hostname.
            config=Config(s3={"addressing_style": "path"}),
        )

        self.s3_session = boto3.Session(
            aws_access_key_id=self.access_key.get_secret_value(),
            aws_secret_access_key=self.secret_key.get_secret_value(),
        )

        # Unregister validate_bucket_name as ":" is rejected in standard S3
        self.s3_client.meta.events.unregister(
            "before-parameter-build.s3", validate_bucket_name
        )

    def get_credentials(self):
        return {
            "url": self.url,
            "access_key": self.access_key.get_secret_value(),
            "secret_key": self.secret_key.get_secret_value(),
        }

    def list_buckets(self) -> list[str]:
        return [bucket["Name"] for bucket in self.s3_client.list_buckets()["Buckets"]]

    def create_bucket(
        self,
        bucket_name: str = "",
        grant_user: str | None = None,
        tenant_name: str = "",
    ) -> None:
        """Create a private bucket, optionally granting a user full access.

        The bucket is created in the tenant of the authenticated credentials
        (the S3 API cannot create a bucket in another tenant) and made private
        via ACL. If ``grant_user`` is given, a full-privileges policy is then
        attached whose principal is
        ``arn:aws:iam::{tenant_name}:user/{grant_user}``.

        Raises:
            BucketError: if the bucket already exists or the gateway rejects
                the create/acl/policy call.
        """
        if self.bucket_exists(bucket_name, tenant_name=tenant_name or None):
            raise BucketError(f"Bucket '{bucket_name}' already exists")
        try:
            self.s3_client.create_bucket(Bucket=bucket_name)
            self._bucket_acl_private(bucket_name)
            if grant_user:
                self.grant_bucket_to_user(
                    grant_user, bucket_name, tenant_name=tenant_name
                )
        except ClientError as err:
            raise BucketError(
                f"Could not create bucket '{bucket_name}': {err}"
            ) from err

    def _bucket_acl_private(self, bucket_name: str = ""):
        """Set a bucket's canned ACL to ``private``.

        ``bucket_name`` must already be the fully resolved name (tenant prefix
        applied by the caller if needed); this low-level helper does not combine
        the tenant itself.
        """
        self.s3_client.put_bucket_acl(ACL="private", Bucket=bucket_name)

    def delete_bucket(self, bucket_name: str = "", tenant_name: str | None = None):
        """Delete a bucket.

        The bucket must be empty; Ceph (like S3) refuses to delete a
        non-empty bucket.

        Raises:
            BucketError: if the bucket is missing, not empty, or the gateway
                otherwise rejects the delete.
        """
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        try:
            self.s3_client.delete_bucket(Bucket=tenant_bucket_name)
        except ClientError as err:
            raise BucketError(
                f"Could not delete bucket '{tenant_bucket_name}': {err}"
            ) from err

    def bucket_exists(
        self, bucket_name: str = "", tenant_name: str | None = None
    ) -> bool:
        """Return whether a bucket exists and is reachable.

        Uses a ``HEAD`` request so it works for tenant-addressed buckets, not
        just the authenticated user's own listing.

        Raises:
            BucketError: on errors other than "not found" -- e.g. the bucket
                exists but the credentials are not allowed to see it.
        """
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        try:
            self.s3_client.head_bucket(Bucket=tenant_bucket_name)
            return True
        except ClientError as err:
            code = err.response.get("Error", {}).get("Code")
            if code in ("404", "NoSuchBucket"):
                return False
            raise BucketError(
                f"Could not check bucket '{tenant_bucket_name}': {err}"
            ) from err

    def list_files(
        self, bucket_name: str = "", tenant_name: str | None = None, verbose=False
    ):
        """List every object in a bucket, following pagination.


        Args:
            verbose: when True, return the full per-object metadata dicts
                instead of just the key strings.

        Returns:
            list: object keys (or metadata dicts when ``verbose``); ``[]`` for
            an empty bucket.

        Raises:
            botocore.exceptions.ClientError: e.g. ``NoSuchBucket`` if the bucket
                does not exist.
        """
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )

        paginator = self.s3_client.get_paginator("list_objects")
        files = []
        for page in paginator.paginate(Bucket=tenant_bucket_name):
            for obj in page.get("Contents", []):
                files.append(obj if verbose else obj["Key"])
        return files

    def get_tenant(self) -> str:
        """Return the tenant of the authenticated user (``""`` if untenanted).


        Returns:
            str: the tenant name, or ``""`` for a user in the default
            (untenanted) namespace.
        """
        owner_id = self.s3_client.list_buckets().get("Owner", {}).get("ID", "")
        tenant, separator, _user = owner_id.partition("$")
        return tenant if separator else ""

    # Decimal (SI) units are 1000-based; the "*iB" units are 1024-based.
    _BYTE_UNITS = {
        "B": 1,
        "KB": 1000,
        "MB": 1000**2,
        "GB": 1000**3,
        "TB": 1000**4,
        "PB": 1000**5,
        "KIB": 1024,
        "MIB": 1024**2,
        "GIB": 1024**3,
        "TIB": 1024**4,
        "PIB": 1024**5,
    }

    @classmethod
    def convert_bytes(
        cls, num_bytes: int | None, unit: str = "B"
    ) -> int | float | None:
        """Convert a byte count into ``unit``.

        Args:
            num_bytes: the value in bytes (``None`` is passed through as
                ``None``).
            unit: one of ``B``, ``KB``/``MB``/``GB``/``TB``/``PB`` (1000-based)
                or ``KiB``/``MiB``/``GiB``/``TiB``/``PiB`` (1024-based),
                case-insensitive.

        Returns:
            the count in ``unit`` -- an ``int`` for ``B`` (unchanged), otherwise
            a ``float``; ``None`` if ``num_bytes`` is ``None``.

        Raises:
            ValueError: if ``unit`` is not a recognised size unit.
        """
        factor = cls._BYTE_UNITS.get(unit.upper())
        if factor is None:
            raise ValueError(
                f"Unknown size unit {unit!r}; choose from "
                f"{', '.join(cls._BYTE_UNITS)}"
            )
        if num_bytes is None:
            return None
        return num_bytes if factor == 1 else num_bytes / factor

    def _head_bucket_or_raise(self, resolved: str) -> dict:
        """``head_bucket`` the resolved name, mapping failures to BucketError."""
        try:
            return self.s3_client.head_bucket(Bucket=resolved)
        except ClientError as err:
            code = err.response.get("Error", {}).get("Code")
            if code in ("404", "NoSuchBucket"):
                raise BucketError(
                    f"Bucket '{resolved}' not found on {self.url}"
                ) from err
            raise BucketError(
                f"Could not reach bucket '{resolved}' on {self.url}: {err}"
            ) from err

    def get_quota(
        self,
        bucket_name: str = "",
        tenant_name: str | None = None,
        unit: str = "B",
    ) -> dict:
        """Return the size / object quotas that apply to a bucket.

        Args:
            unit: size unit for the ``bucket_max`` / ``user_max`` fields (see
                :meth:`convert_bytes`); the raw byte values are always kept as
                ``bucket_max_bytes`` / ``user_max_bytes``.

        Returns:
            dict: ``{bucket_max_bytes, bucket_max_objects, user_max_bytes,
            user_max_objects, max_buckets, bucket_max, user_max, unit}``. Size /
            object values are ints or ``None`` for "no limit" (``-1`` or an
            absent header); ``bucket_max`` / ``user_max`` are the byte caps
            expressed in ``unit``.

        Raises:
            BucketError: if the bucket does not exist or cannot be reached.
            ValueError: if ``unit`` is not a recognised size unit.
        """
        resolved = self._combine_name(bucket_name=bucket_name, tenant_name=tenant_name)
        head = self._head_bucket_or_raise(resolved)
        headers = head.get("ResponseMetadata", {}).get("HTTPHeaders", {})

        def _limit(name: str) -> int | None:
            try:
                value = int(headers[name])
            except (KeyError, TypeError, ValueError):
                return None
            return None if value < 0 else value

        bucket_max_bytes = _limit("x-rgw-quota-bucket-size")
        user_max_bytes = _limit("x-rgw-quota-user-size")
        return {
            "bucket_max_bytes": bucket_max_bytes,
            "bucket_max_objects": _limit("x-rgw-quota-bucket-objects"),
            "user_max_bytes": user_max_bytes,
            "user_max_objects": _limit("x-rgw-quota-user-objects"),
            "max_buckets": _limit("x-rgw-quota-max-buckets"),
            "bucket_max": self.convert_bytes(bucket_max_bytes, unit),
            "user_max": self.convert_bytes(user_max_bytes, unit),
            "unit": unit,
        }

    def describe_bucket(
        self,
        bucket_name: str = "",
        tenant_name: str | None = None,
        unit: str = "B",
    ) -> dict:
        """Return a small summary of a bucket for quick sanity checks.

        Args:
            unit: size unit for the ``size`` field (see :meth:`convert_bytes`);
                defaults to bytes.

        Returns:
            dict: with keys
                ``url`` -- the S3 endpoint this adapter talks to;
                ``name`` -- the bucket name as passed;
                ``resolved`` -- the tenant-combined name sent to the gateway;
                ``owner`` -- the bucket owner id ("tenant$user"), or ``None``
                if the caller is not allowed to read the ACL;
                ``object_count`` -- number of objects, or ``None`` if unknown;
                ``bytes_used`` -- total bytes stored, or ``None`` if unknown;
                ``size`` -- ``bytes_used`` expressed in ``unit`` (``None`` if
                unknown);
                ``unit`` -- the unit ``size`` is given in;
                ``empty`` -- whether the bucket holds no objects.

        Raises:
            BucketError: if the bucket does not exist or cannot be reached.
            ValueError: if ``unit`` is not a recognised size unit.
        """
        resolved = self._combine_name(bucket_name=bucket_name, tenant_name=tenant_name)
        head = self._head_bucket_or_raise(resolved)
        headers = head.get("ResponseMetadata", {}).get("HTTPHeaders", {})

        def _header_int(name: str) -> int | None:
            try:
                return int(headers[name])
            except (KeyError, TypeError, ValueError):
                return None

        object_count = _header_int("x-rgw-object-count")
        bytes_used = _header_int("x-rgw-bytes-used")

        try:
            owner = self.s3_client.get_bucket_acl(Bucket=resolved)["Owner"]["ID"]
        except ClientError:
            # We can reach the bucket (head succeeded) but may lack permission
            # to read its ACL -- report the owner as unknown rather than fail.
            owner = None

        if object_count is not None:
            empty = object_count == 0
        else:
            listing = self.s3_client.list_objects_v2(Bucket=resolved, MaxKeys=1)
            empty = listing.get("KeyCount", 0) == 0

        return {
            "url": self.url,
            "name": bucket_name,
            "resolved": resolved,
            "owner": owner,
            "object_count": object_count,
            "bytes_used": bytes_used,
            "size": self.convert_bytes(bytes_used, unit),
            "unit": unit,
            "empty": empty,
        }

    def stat_file(
        self,
        bucket_name: str = "",
        file_name: str = "",
        tenant_name: str | None = None,
        unit: str = "B",
    ) -> dict:
        """Return metadata for a single object without downloading it.

        A thin wrapper around ``HEAD object``.

        Args:
            unit: size unit for the ``size`` field (see :meth:`convert_bytes`);
                defaults to bytes. The raw byte count is always available as
                ``bytes``.

        Returns:
            dict: ``{bytes, size, unit, last_modified, content_type, etag,
            metadata}`` where ``bytes`` is the raw object size, ``size`` the
            same value expressed in ``unit``, ``last_modified`` a timezone-aware
            ``datetime``, and ``metadata`` the user-defined ``x-amz-meta-*``
            key/value dict.

        Raises:
            botocore.exceptions.ClientError: e.g. a 404 if the object does not
                exist, or 403 if the caller is not permitted to read it.
            ValueError: if ``unit`` is not a recognised size unit.
        """
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        head = self.s3_client.head_object(Bucket=tenant_bucket_name, Key=file_name)
        size_bytes = head.get("ContentLength")
        return {
            "bytes": size_bytes,
            "size": self.convert_bytes(size_bytes, unit),
            "unit": unit,
            "last_modified": head.get("LastModified"),
            "content_type": head.get("ContentType"),
            "etag": head.get("ETag"),
            "metadata": head.get("Metadata", {}),
        }

    def upload_file(
        self,
        bucket_name: str = "",
        file_path: str = "",
        path_in_bucket: str = "",
        tenant_name: str | None = None,
    ):
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        path_in_bucket = path_in_bucket.removesuffix("/")
        self.s3_client.upload_file(
            file_path,
            tenant_bucket_name,
            os.path.join(path_in_bucket, file_path.split("/")[-1]),
        )

    def upload_path(
        self,
        bucket_name: str = "",
        path: str = "",
        path_in_bucket: str = "",
        recursive: bool = False,
    ):
        """
        This method uploads a path to a bucket.

        The path is uploaded to the bucket with the given name, and is placed
        in the bucket at the given path.

        parameters:
            bucket_name (str): bucket name to upload to.
            path (str): The path to the file to be uploaded.
            path_in_bucket (str): The path in the bucket where
            the file should be placed.
            recursive (bool): Whether to upload the path recursively.

        returns:
            None
        """
        path_in_bucket = path_in_bucket.removesuffix("/")
        files = Path(path).rglob("*") if recursive else Path(path).glob("*")

        for file in files:
            if not file.is_file():
                continue
            relative_path = "/".join(os.path.relpath(file, path).split("/")[:-1])
            new_path_in_bucket = os.path.join(path_in_bucket, relative_path)

            self.upload_file(
                bucket_name,
                str(file),
                "" if new_path_in_bucket == "/" else new_path_in_bucket,
            )

    def upload_stream(
        self,
        bucket_name: str = "",
        stream: Any = None,
        file_name: str = "",
        tenant_name: str | None = None,
    ):
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        self.s3_client.put_object(Bucket=tenant_bucket_name, Key=file_name, Body=stream)

    def delete_file(
        self, bucket_name: str = "", file_name: str = "", tenant_name: str = ""
    ):
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        self.s3_client.delete_object(Bucket=tenant_bucket_name, Key=file_name)

    def download_file(
        self,
        bucket_name: str = "",
        file_name: str = "",
        path: str = "",
        tenant_name: str = "",
    ):
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        self.s3_client.download_file(tenant_bucket_name, file_name, path)

    def download_stream(
        self,
        bucket_name: str = "",
        file_name: str = "",
        tenant_name: str | None = None,
    ):
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        return self.s3_client.get_object(Bucket=tenant_bucket_name, Key=file_name)[
            "Body"
        ]

    def head_bucket(self, bucket_name: str = "", tenant_name: str | None = None):
        """Return the raw ``HEAD`` bucket response (metadata / response headers).

        Use :meth:`bucket_exists` for a boolean check or :meth:`describe_bucket`
        for a friendly summary; this is the low-level metadata call.

        Raises:
            botocore.exceptions.ClientError: e.g. a 404 if the bucket does not
                exist or is not accessible.
        """
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        return self.s3_client.head_bucket(Bucket=tenant_bucket_name)

    def get_filesystem(self, bucket_name: str = ""):
        return fsspec.filesystem(
            "s3",
            anon=False,
            key=self.get_credentials()["access_key"],
            secret=self.get_credentials()["secret_key"],
            client_kwargs={
                "endpoint_url": self.get_credentials()["url"],
            },
            bucket=bucket_name,
        )

    def get_signed_url(
        self,
        bucket_name,
        file_name,
        method="GET",
        expiration_time=3600,
        tenant_name: str | None = None,
    ):
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )

        method = f"{method.lower()}_object"
        signed_url = self.s3_client.generate_presigned_url(
            ClientMethod=method,
            Params={"Bucket": tenant_bucket_name, "Key": file_name},
            ExpiresIn=expiration_time,
        )

        return signed_url

    # Policies
    def grant_policy_to_bucket(
        self,
        bucket_name: str = "",
        policy_string: str = "",
        tenant_name: str | None = None,
    ):
        """Attach a raw JSON policy string to a bucket.

        ``policy_string`` is the serialized policy document (see
        :class:`CephPolicyBuilder`).

        Raises:
            botocore.exceptions.ClientError: if the bucket does not exist or the
                policy document is rejected.
        """
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        self.s3_client.put_bucket_policy(
            Bucket=tenant_bucket_name, Policy=policy_string
        )

    def grant_bucket_to_user(
        self, user_name: str, bucket_name: str = "", tenant_name: str = ""
    ):
        """Attach a full-privileges policy for ``user_name`` to a bucket.

        Intended for a bucket owned by the authenticated tenant: the policy is
        attached to the bare bucket name while ``tenant_name`` scopes the
        principal ARN (``arn:aws:iam::{tenant_name}:user/{user_name}``). Pass an
        empty ``tenant_name`` for a user in the default (untenanted) namespace.

        Raises:
            botocore.exceptions.ClientError: if the policy cannot be attached.
        """
        policy_str = (
            CephPolicyBuilder(f"BASIC_{bucket_name.upper()}_{tenant_name}_{user_name}")
            .add_users_full_privileges(
                bucket_name, tenant_users=[(tenant_name, user_name)]
            )
            .build()
        )
        self.grant_policy_to_bucket(
            bucket_name=bucket_name, policy_string=json.dumps(policy_str)
        )

    def describe_bucket_policy(
        self, bucket_name: str = "", tenant_name: str | None = None
    ):
        """Return the bucket's attached policy as a parsed ``dict``.

        Raises:
            botocore.exceptions.ClientError: notably with code
                ``NoSuchBucketPolicy`` when the bucket has no policy attached.
        """
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )

        return json.loads(
            self.s3_client.get_bucket_policy(Bucket=tenant_bucket_name)["Policy"]
        )

    def set_bucket_public_readonly(
        self,
        bucket_name: str,
        object_names: list[str] = ["*"],
        tenant_name: str | None = None,
    ):
        """Make (a subset of) a bucket's objects world-readable.

        Keeps the bucket ACL private and instead attaches a policy that allows
        ``s3:ListBucket`` and ``s3:GetObject`` for everyone (principal ``*``)
        on ``object_names`` (default: all objects).

        Raises:
            botocore.exceptions.ClientError: if the bucket does not exist or the
                acl/policy call is rejected.
        """
        tenant_bucket_name = self._combine_name(
            bucket_name=bucket_name, tenant_name=tenant_name
        )
        self._bucket_acl_private(bucket_name=tenant_bucket_name)
        public_readonly_access = (
            CephPolicyBuilder(policy_name="PublicReadOnly")
            .add_entry(
                bucket_name=tenant_bucket_name,
                object_names=object_names,
                privileges=["s3:ListBucket", "s3:GetObject"],
                tenant_users="*",
            )
            .build()
        )
        self.grant_policy_to_bucket(
            bucket_name=bucket_name,
            policy_string=json.dumps(public_readonly_access),
            tenant_name=tenant_name,
        )

    @staticmethod
    def _combine_name(bucket_name: str = "", tenant_name: str | None = None):
        tenant_name = f"{tenant_name}:" if tenant_name else ""
        return f"{tenant_name}{bucket_name}"


class CephPolicyBuilder:
    """
    The ceph policy builder is a handy tool for building s3 policies in a
    structured way.
    It allows for the creation of policies that can be used to grant or deny access to
    various resources in an s3 bucket. The policy builder can be used to create policies
    for buckets, objects and users.

    The policy builder can be used to create policies
    attached to buckets and objects, as ceph does not support user policies.

    This means you add user specific privileges to the policy, and then
    you grant it to the bucket. For this use all functions that look like:
    'add_user_..._privileges'


    If the user parameter is '*', the policy will be granted to all users.
    """

    class PolicyEntry(TypedDict, total=False):
        Sid: str
        Effect: str
        Principal: str | dict[str, Any]
        Action: list[str]
        Resource: list[str]
        Condition: dict[str, Any]

    class Policy(TypedDict):
        Version: str
        Statement: list["CephPolicyBuilder.PolicyEntry"]

    @classmethod
    def make_policy_entry(
        cls,
        resource_names: list[str],
        actions: list[str],
        conditions: dict[str, Any] | None = None,
        tenant_users: str | list[tuple[str, str]] | None = None,
        allow: bool = True,
    ) -> PolicyEntry:
        if isinstance(tenant_users, list):
            user_names = [
                f"arn:aws:iam::{tenant}:user/{user}" if tenant is not None else user
                for tenant, user in tenant_users
            ]
            principal = {"AWS": user_names} if user_names is not None else {}
        else:
            principal = "*" if tenant_users == "*" else {}

        return {
            "Sid": "Policy",
            "Effect": "Allow" if allow else "Deny",
            **({"Principal": principal}),
            "Action": [action for action in actions],
            "Resource": [f"arn:aws:s3:::{resource}" for resource in resource_names],
            **({"Condition": conditions} if conditions is not None else {}),
        }

    def __init__(self, policy_name: str):
        self.policy = {"Version": "2012-10-17", "Statement": []}
        self.policy_name = policy_name

    def build(self) -> Policy:
        return self.policy

    def write_policy_file(self, policy_name: str, path: str) -> str:
        abs_path = os.path.abspath(os.path.join(path, f"{policy_name}.json"))

        with open(abs_path, "w") as f:
            json.dump(self.policy, f)

        return abs_path

    def add_users_read_privileges(
        self,
        bucket_name: str = "",
        tenant_users: list[tuple[str, str]] | None = None,
    ) -> Self:
        assert tenant_users is not None, "Users must be specified"
        return self.add_entry(
            bucket_name=bucket_name,
            object_names=["*"],
            privileges=[
                "s3:ListBucket",
                "s3:GetObject",
            ],
            tenant_users=tenant_users,
            allow=True,
        )

    def add_users_write_privileges(
        self,
        bucket_name: str = "",
        tenant_users: list[tuple[str, str]] | None = None,
    ) -> Self:
        assert tenant_users is not None, "Users must be specified"
        return self.add_entry(
            bucket_name=bucket_name,
            object_names=["*"],
            privileges=[
                "s3:PutObject",
            ],
            tenant_users=tenant_users,
            allow=True,
        )

    def add_users_delete_privileges(
        self,
        bucket_name: str = "",
        tenant_users: list[tuple[str, str]] | None = None,
    ) -> Self:
        assert tenant_users is not None, "Users must be specified"
        return self.add_entry(
            bucket_name=bucket_name,
            object_names=["*"],
            privileges=[
                "s3:DeleteObject",
            ],
            tenant_users=tenant_users,
            allow=True,
        )

    def add_users_full_privileges(
        self, bucket_name: str, tenant_users: list[tuple[str, str]] | None = None
    ) -> Self:
        assert tenant_users is not None, "Users must be specified"
        return self.add_entry(
            bucket_name=bucket_name,
            object_names=["*"],
            privileges=[
                "s3:ListBucket",
                "s3:GetObject",
                "s3:PutObject",
                "s3:DeleteObject",
            ],
            tenant_users=tenant_users,
            allow=True,
        )

    def add_entry(
        self,
        bucket_name: str,
        object_names: list[str] = ["*"],
        privileges: str | list[str] = "s3:*",
        conditions: dict[str, Any] | None = None,
        tenant_users: list[tuple[str, str]] | None = None,
        allow: bool = True,
    ) -> Self:
        self.policy["Statement"].append(
            CephPolicyBuilder.make_policy_entry(
                resource_names=[
                    bucket_name,
                    *[f"{bucket_name}/{object_name}" for object_name in object_names],
                ],
                actions=privileges,
                conditions=conditions,
                tenant_users=tenant_users,
                allow=allow,
            )
        )
        return self


class BucketError(Exception):
    """Raised when a bucket-level operation cannot be completed.

    Wraps the lower-level ``botocore.exceptions.ClientError`` with a
    domain-specific type so callers can catch bucket problems (missing bucket,
    name already taken, access denied on a tenant bucket, ...) without
    depending on botocore internals. The original error is preserved as the
    exception's ``__cause__`` (``raise ... from err``).
    """
