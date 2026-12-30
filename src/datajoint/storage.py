"""
Storage backend abstraction using fsspec for unified file operations.

This module provides a unified interface for storage operations across different
backends (local filesystem, S3, GCS, Azure, etc.) using the fsspec library.
"""

from __future__ import annotations

import json
import logging
import os
import posixpath
import re
import secrets
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any

import fsspec
from fsspec.implementations.local import LocalFileSystem

from . import errors

logger = logging.getLogger(__name__.split(".")[0])

# Characters safe for use in filenames and URLs
TOKEN_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

# Supported URL protocols
URL_PROTOCOLS = ("file://", "s3://", "gs://", "gcs://", "az://", "abfs://", "http://", "https://")


def is_url(path: str) -> bool:
    """
    Check if a path is a URL.

    Parameters
    ----------
    path : str
        Path string to check.

    Returns
    -------
    bool
        True if path starts with a supported URL protocol.
    """
    return path.lower().startswith(URL_PROTOCOLS)


def _has_parent_reference(path: str) -> bool:
    """
    Check whether a path has a ``..`` component.

    Both ``/`` and ``\\`` count as separators so the result does not depend on the
    platform.
    """
    return ".." in re.split(r"[\\/]", path)


def path_in_location(location: str, path: str) -> str | None:
    """
    Express an absolute local path inside ``location`` relative to it.

    The comparison is lexical: symbolic links are not resolved.

    Parameters
    ----------
    location : str
        Local directory (a ``file`` store's location).
    path : str
        Path to express relative to ``location``.

    Returns
    -------
    str or None
        The path relative to ``location`` with POSIX separators, or None if
        ``path`` is not absolute, has ``..`` components, or lies outside
        ``location``.
    """
    if not Path(path).anchor or _has_parent_reference(path):
        return None
    root = Path(os.path.abspath(location or "."))
    try:
        return Path(os.path.abspath(path)).relative_to(root).as_posix()
    except ValueError:
        return None


def _path_to_file_url(resolved_path: Path | PurePosixPath) -> str:
    """
    Convert an already-resolved absolute path to a ``file://`` URL.

    Uses ``as_posix()`` so the same logic handles both POSIX paths (which
    already start with ``/``) and Windows paths (``C:/...``, no leading
    slash) without OS-specific branching.

    Parameters
    ----------
    resolved_path : Path or PurePosixPath
        Absolute, already-resolved path.

    Returns
    -------
    str
        ``file://`` URL.
    """
    return f"file:///{resolved_path.as_posix().lstrip('/')}"


def normalize_to_url(path: str) -> str:
    """
    Normalize a path to URL form.

    Converts local filesystem paths to file:// URLs. URLs are returned unchanged.

    Parameters
    ----------
    path : str
        Path string (local path or URL).

    Returns
    -------
    str
        URL form of the path.

    Examples
    --------
    >>> normalize_to_url("/data/file.dat")
    'file:///data/file.dat'
    >>> normalize_to_url("s3://bucket/key")
    's3://bucket/key'
    >>> normalize_to_url("file:///already/url")
    'file:///already/url'
    """
    if is_url(path):
        return path
    return _path_to_file_url(Path(path).resolve())


def parse_url(url: str) -> tuple[str, str]:
    """
    Parse a URL into protocol and path.

    Parameters
    ----------
    url : str
        URL (e.g., ``'s3://bucket/path/file.dat'`` or ``'file:///path/to/file'``).

    Returns
    -------
    tuple[str, str]
        ``(protocol, path)`` where protocol is fsspec-compatible.

    Raises
    ------
    DataJointError
        If URL protocol is not supported.

    Examples
    --------
    >>> parse_url("s3://bucket/key/file.dat")
    ('s3', 'bucket/key/file.dat')
    >>> parse_url("file:///data/file.dat")
    ('file', '/data/file.dat')
    """
    url_lower = url.lower()

    # Map URL schemes to fsspec protocols
    protocol_map = {
        "file://": "file",
        "s3://": "s3",
        "gs://": "gcs",
        "gcs://": "gcs",
        "az://": "abfs",
        "abfs://": "abfs",
        "http://": "http",
        "https://": "https",
    }

    for prefix, protocol in protocol_map.items():
        if url_lower.startswith(prefix):
            path = url[len(prefix) :]
            return protocol, path

    raise errors.DataJointError(f"Unsupported URL protocol: {url}")


def generate_token(length: int = 8) -> str:
    """
    Generate a random token for filename collision avoidance.

    Parameters
    ----------
    length : int, optional
        Token length, clamped to 4-16 characters. Default 8.

    Returns
    -------
    str
        Random URL-safe string.
    """
    length = max(4, min(16, length))
    return "".join(secrets.choice(TOKEN_ALPHABET) for _ in range(length))


def encode_pk_value(value: Any) -> str:
    """
    Encode a primary key value for use in storage paths.

    Parameters
    ----------
    value : any
        Primary key value (int, str, date, datetime, etc.).

    Returns
    -------
    str
        Path-safe string representation.
    """
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, datetime):
        # Use ISO format with safe separators
        return value.strftime("%Y-%m-%dT%H-%M-%S")
    if hasattr(value, "isoformat"):
        # Handle date objects
        return value.isoformat()

    # String handling
    s = str(value)
    # Check if path-safe (no special characters)
    unsafe_chars = '/\\:*?"<>|'
    if any(c in s for c in unsafe_chars) or len(s) > 100:
        # URL-encode unsafe strings or truncate long ones
        if len(s) > 100:
            # Truncate and add hash suffix for uniqueness
            import hashlib

            hash_suffix = hashlib.md5(s.encode()).hexdigest()[:8]
            s = s[:50] + "_" + hash_suffix
        return urllib.parse.quote(s, safe="")
    return s


def build_object_path(
    schema: str,
    table: str,
    field: str,
    primary_key: dict[str, Any],
    ext: str | None,
    partition_pattern: str | None = None,
    token_length: int = 8,
    *,
    schema_prefix: str,
) -> tuple[str, str]:
    """
    Build the storage path for an object attribute.

    Parameters
    ----------
    schema : str
        Schema name.
    table : str
        Table name.
    field : str
        Field/attribute name.
    primary_key : dict[str, Any]
        Dict of primary key attribute names to values.
    ext : str or None
        File extension (e.g., ``".dat"``).
    partition_pattern : str, optional
        Partition pattern with ``{attr}`` placeholders.
    token_length : int, optional
        Length of random token suffix. Default 8.
    schema_prefix : str
        Section prefix from the store's ``schema_prefix`` setting. No fallback
        by design: settings (``get_store_spec``) is the single source of the
        ``"_schema"`` default, applied to every store spec.

    Returns
    -------
    tuple[str, str]
        ``(relative_path, token)``.
    """
    token = generate_token(token_length)

    # Build filename: field_token.ext
    filename = f"{field}_{token}"
    if ext:
        if not ext.startswith("."):
            ext = "." + ext
        filename += ext

    # Build primary key path components
    pk_parts = []
    partition_attrs = set()
    partition_attr_list = []

    # Extract partition attributes if pattern specified
    if partition_pattern:
        import re

        # Preserve order from pattern
        partition_attr_list = re.findall(r"\{(\w+)\}", partition_pattern)
        partition_attrs = set(partition_attr_list)  # For fast lookup

    # Build partition prefix (attributes in order from partition pattern)
    partition_parts = []
    for attr in partition_attr_list:
        if attr in primary_key:
            partition_parts.append(f"{attr}={encode_pk_value(primary_key[attr])}")

    # Build remaining PK path (attributes not in partition)
    for attr, value in primary_key.items():
        if attr not in partition_attrs:
            pk_parts.append(f"{attr}={encode_pk_value(value)}")

    # Construct full path
    # Pattern: {schema_prefix}/{partition_attrs}/{schema}/{table}/{remaining_pk}/{filename}
    parts = []
    prefix = schema_prefix.strip("/")
    if prefix:
        parts.append(prefix)
    if partition_parts:
        parts.extend(partition_parts)
    parts.append(schema)
    parts.append(table)
    if pk_parts:
        parts.extend(pk_parts)
    parts.append(filename)

    return "/".join(parts), token


def _gcs_request_timeout(call_limit_seconds: float):
    """
    The per-request timeout that ends a ``gcs`` call, its retries included, within the limit.

    gcsfs retries a failed request a fixed number of times (``GCSFileSystem.retries``
    attempts in all, set when the class is defined), waiting up to
    ``min(1 + 2**(n - 1), 32)`` seconds before retry ``n``. The attempts and the
    waits together get 80% of the limit; each attempt gets a total timeout.
    """
    import aiohttp
    import gcsfs

    attempts = max(1, int(getattr(gcsfs.GCSFileSystem, "retries", 6)))
    waits = sum(min(1 + 2 ** (n - 1), 32) for n in range(1, attempts))
    per_attempt = (0.8 * float(call_limit_seconds) - waits) / attempts
    if per_attempt < 1:
        raise errors.DataJointError(f"A {call_limit_seconds} s limit leaves no time for {attempts} gcs request attempts.")
    return aiohttp.ClientTimeout(total=per_attempt)


def _bound_azure_client(fs, call_limit_seconds: float) -> None:
    """
    Replace an adlfs filesystem's service client with one whose calls end within the limit.

    adlfs passes no retry options to its client, so the client is built
    again from the same endpoint and credential, with two attempts in all, a
    connect timeout of 40% of the limit divided by three, a read timeout of
    the rest of that 40%, and a wait of at most 5 seconds between attempts. The read timeout limits the time
    between bytes received, not a whole response. Container and blob clients
    made from it share its retry policy and transport.
    """
    attempt = 0.4 * float(call_limit_seconds)
    client = fs.service_client
    fs.service_client = type(client)(
        account_url=client.url,
        credential=client.credential,
        connection_timeout=attempt / 3,
        read_timeout=2 * attempt / 3,
        retry_total=1,
        initial_backoff=2,
        increment_base=2,
        random_jitter_range=1,
    )


class StorageBackend:
    """
    Unified storage backend using fsspec.

    Provides a consistent interface for file operations across different storage
    backends including local filesystem and cloud object storage (S3, GCS, Azure).

    Parameters
    ----------
    spec : dict[str, Any]
        Storage configuration dictionary. See ``__init__`` for details.

    Attributes
    ----------
    spec : dict
        Storage configuration dictionary.
    protocol : str
        Storage protocol (``'file'``, ``'s3'``, ``'gcs'``, ``'azure'``).
    confine_paths : bool
        If True (default), paths passed to the backend must stay inside the
        store location: paths with ``..`` components and, for ``file`` stores,
        absolute paths outside the location are rejected.
    """

    confine_paths: bool = True

    def __init__(self, spec: dict[str, Any]) -> None:
        """
        Initialize storage backend from configuration spec.

        Parameters
        ----------
        spec : dict[str, Any]
            Storage configuration dictionary containing:

            - ``protocol``: Storage protocol (``'file'``, ``'s3'``, ``'gcs'``, ``'azure'``)
            - ``location``: Base path or bucket prefix
            - ``bucket``: Bucket name (for cloud storage)
            - ``endpoint``: Endpoint URL (for S3-compatible storage)
            - ``access_key``: Access key (for cloud storage)
            - ``secret_key``: Secret key (for cloud storage)
            - ``secure``: Use HTTPS (default True for cloud)
        """
        self.spec = spec
        self.protocol = spec.get("protocol", "file")
        self._fs = None
        self._validate_spec()

    def _validate_spec(self):
        """Validate configuration spec for the protocol."""
        if self.protocol == "file":
            location = self.spec.get("location")
            if location and not Path(location).is_dir():
                raise FileNotFoundError(f"Inaccessible local directory {location}")
        elif self.protocol == "s3":
            required = ["endpoint", "bucket"]
            missing = [k for k in required if not self.spec.get(k)]
            if missing:
                raise errors.DataJointError(f"Missing S3 configuration: {', '.join(missing)}")
            # access_key/secret_key are optional: when both are absent the
            # underlying botocore credential chain resolves an ambient identity
            # (instance profile, IRSA, ECS task role, SSO), matching gcs/azure.
            # But botocore treats exactly one as a partial credential and fails
            # late (PartialCredentialsError at first access), so reject that here
            # with a clear message.
            if bool(self.spec.get("access_key")) != bool(self.spec.get("secret_key")):
                raise errors.DataJointError(
                    "Incomplete S3 credentials: set both access_key and secret_key, or neither to use ambient AWS credentials."
                )

    @property
    def fs(self) -> fsspec.AbstractFileSystem:
        """Get or create the fsspec filesystem instance."""
        if self._fs is None:
            self._fs = self._create_filesystem()
        return self._fs

    def _require_adapter(self):
        """Look up a registered storage adapter, raising if none is registered."""
        from .storage_adapter import get_storage_adapter

        adapter = get_storage_adapter(self.protocol)
        if adapter is None:
            raise errors.DataJointError(f"Unsupported storage protocol: {self.protocol}")
        return adapter

    def _create_filesystem(self, *, call_limit_seconds: float | None = None) -> fsspec.AbstractFileSystem:
        """
        Create fsspec filesystem based on protocol.

        Parameters
        ----------
        call_limit_seconds : float, optional
            For the ``s3``, ``gcs`` and ``azure`` protocols: bound the client's
            request timeouts and its retries so that one call, retries and the
            waits between them included, ends well within this many seconds.
            Garbage collection uses it for its delete calls. The filesystem is
            then an instance of its own, not shared with other users of fsspec.
            None keeps the client's defaults.
        """
        if self.protocol == "file":
            return fsspec.filesystem("file", auto_mkdir=True)

        elif self.protocol == "s3":
            # Build S3 configuration
            endpoint = self.spec["endpoint"]
            # Determine if endpoint includes protocol
            if not endpoint.startswith(("http://", "https://")):
                secure = self.spec.get("secure", False)
                endpoint_url = f"{'https' if secure else 'http'}://{endpoint}"
            else:
                endpoint_url = endpoint

            # Coerce falsy (missing or empty-string) credentials to None so s3fs
            # drops them and botocore falls through to the default chain. A
            # forwarded "" is NOT equivalent: it survives s3fs's None-filter and
            # botocore reads it as an explicit (invalid) credential.
            limits = {}
            if call_limit_seconds is not None:
                # Two attempts in all, with connect and read timeouts adding to 40% of the limit each,
                # leave room for the backoff between them (the read timeout limits the time between bytes).
                # botocore's "max_attempts" counts retries after the first request; "total_max_attempts" counts all.
                attempt = 0.4 * float(call_limit_seconds)
                limits = dict(
                    config_kwargs={
                        "connect_timeout": attempt / 3,
                        "read_timeout": 2 * attempt / 3,
                        "retries": {"total_max_attempts": 2, "mode": "standard"},
                    },
                )
            fs = fsspec.filesystem(
                "s3",
                key=self.spec.get("access_key") or None,
                secret=self.spec.get("secret_key") or None,
                client_kwargs={"endpoint_url": endpoint_url},
                **limits,
            )
            if limits:
                fs.retries = 1  # no s3fs-level retry on top of botocore's (an instance of its own: its arguments differ)
            return fs

        elif self.protocol == "gcs":
            limits = {}
            if call_limit_seconds is not None:
                limits = dict(requests_timeout=_gcs_request_timeout(call_limit_seconds))
            return fsspec.filesystem(
                "gcs",
                token=self.spec.get("token"),
                project=self.spec.get("project"),
                **limits,
            )

        elif self.protocol == "azure":
            # A bounded client is an instance of its own: its client is replaced below.
            own = dict(skip_instance_cache=True) if call_limit_seconds is not None else {}
            fs = fsspec.filesystem(
                "abfs",
                account_name=self.spec.get("account_name"),
                account_key=self.spec.get("account_key"),
                connection_string=self.spec.get("connection_string"),
                **own,
            )
            if call_limit_seconds is not None:
                _bound_azure_client(fs, call_limit_seconds)
            return fs

        else:
            return self._require_adapter().create_filesystem(self.spec)

    def _full_path(self, path: str | PurePosixPath) -> str:
        """
        Construct full path including location/bucket prefix.

        Parameters
        ----------
        path : str or PurePosixPath
            Relative path within the storage location.

        Returns
        -------
        str
            Full path suitable for fsspec operations.

        Raises
        ------
        DataJointError
            If ``confine_paths`` is set and the path leads outside the store
            location.
        """
        path = str(path)
        if self.confine_paths:
            self._check_confined(path)
        if self.protocol == "s3":
            bucket = self.spec["bucket"]
            location = self.spec.get("location", "")
            if location:
                return f"{bucket}/{location}/{path}"
            return f"{bucket}/{path}"
        elif self.protocol in ("gcs", "azure"):
            bucket = self.spec.get("bucket") or self.spec.get("container")
            location = self.spec.get("location", "")
            if location:
                return f"{bucket}/{location}/{path}"
            return f"{bucket}/{path}"
        elif self.protocol == "file":
            location = self.spec.get("location", "")
            in_location = self._path_in_location(path) if self.confine_paths else None
            if in_location is not None:
                # An absolute path inside the location. On Windows its letter case may differ from the
                # configured one, and a directory there can be case-sensitive: spelled as given, the
                # path could name a sibling of the store, so start it with the configured location.
                path = (Path(os.path.abspath(location or ".")) / in_location).as_posix()
            full = (Path(location) / path).as_posix() if location else path
            # A location of "" or "." adds no prefix, and fsspec reads a leading "file:" or
            # "local:" as a protocol and expands "~", so compare where fsspec resolves both.
            # fsspec leaves "." and ".." segments inside a path in place, so normalize both sides
            if self.confine_paths:
                root = posixpath.normpath(LocalFileSystem._strip_protocol(Path(location or ".").as_posix())).rstrip("/")
                resolved = posixpath.normpath(LocalFileSystem._strip_protocol(full))
                if resolved != root and not resolved.startswith(root + "/"):
                    raise self._confinement_error(path)
            return full
        else:
            return self._require_adapter().full_path(self.spec, path)

    def _check_confined(self, path: str) -> None:
        """Raise if ``path`` does not stay inside the store location."""
        if (
            "\x00" in path
            or _has_parent_reference(path)
            or (self.protocol == "file" and Path(path).anchor and self._path_in_location(path) is None)
        ):
            raise self._confinement_error(path)

    @staticmethod
    def _confinement_error(path: str) -> errors.DataJointError:
        return errors.DataJointError(
            f"Path {path!r} may lead outside the store location. Use a path relative to the "
            "store location, without '..' components. (<filepath@> only: "
            "dj.config.allow_filepath_outside_store = True accepts such paths for every <filepath@> "
            "value; use it only with trusted data.)"
        )

    def _path_in_location(self, path: str) -> str | None:
        """Express an absolute path inside a ``file`` store's location relative to it (see :func:`path_in_location`)."""
        if self.protocol != "file":
            return None
        return path_in_location(self.spec.get("location", ""), path)

    def get_url(self, path: str | PurePosixPath) -> str:
        """
        Get the full URL for a path in storage.

        Returns a consistent URL representation for any storage backend,
        including file:// URLs for local filesystem.

        Parameters
        ----------
        path : str or PurePosixPath
            Relative path within the storage location.

        Returns
        -------
        str
            Full URL (e.g., 's3://bucket/path' or 'file:///data/path').

        Examples
        --------
        >>> backend = StorageBackend({"protocol": "file", "location": "/data"})
        >>> backend.get_url("schema/table/file.dat")
        'file:///data/schema/table/file.dat'

        >>> backend = StorageBackend({"protocol": "s3", "bucket": "mybucket", ...})
        >>> backend.get_url("schema/table/file.dat")
        's3://mybucket/schema/table/file.dat'
        """
        full_path = self._full_path(path)

        if self.protocol == "file":
            return _path_to_file_url(Path(full_path).resolve())
        elif self.protocol == "s3":
            return f"s3://{full_path}"
        elif self.protocol == "gcs":
            return f"gs://{full_path}"
        elif self.protocol == "azure":
            return f"az://{full_path}"
        else:
            return self._require_adapter().get_url(self.spec, full_path)

    def put_file(self, local_path: str | Path, remote_path: str | PurePosixPath, metadata: dict | None = None) -> None:
        """
        Upload a file from local filesystem to storage.

        Parameters
        ----------
        local_path : str or Path
            Path to local file.
        remote_path : str or PurePosixPath
            Destination path in storage.
        metadata : dict, optional
            Metadata to attach to the file (cloud storage only).
        """
        full_path = self._full_path(remote_path)
        logger.debug(f"put_file: {local_path} -> {self.protocol}:{full_path}")

        if self.protocol == "file":
            # For local filesystem, use safe copy with atomic rename
            from .utils import safe_copy

            Path(full_path).parent.mkdir(parents=True, exist_ok=True)
            safe_copy(local_path, full_path, overwrite=True)
        else:
            # For cloud storage, use fsspec put
            self.fs.put_file(str(local_path), full_path)

    def get_file(self, remote_path: str | PurePosixPath, local_path: str | Path) -> None:
        """
        Download a file from storage to local filesystem.

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path in storage.
        local_path : str or Path
            Destination path on local filesystem.
        """
        full_path = self._full_path(remote_path)
        logger.debug(f"get_file: {self.protocol}:{full_path} -> {local_path}")

        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)

        if self.protocol == "file":
            from .utils import safe_copy

            safe_copy(full_path, local_path)
        else:
            self.fs.get_file(full_path, str(local_path))

    def put_buffer(self, buffer: bytes, remote_path: str | PurePosixPath) -> None:
        """
        Write bytes to storage.

        Parameters
        ----------
        buffer : bytes
            Bytes to write.
        remote_path : str or PurePosixPath
            Destination path in storage.
        """
        full_path = self._full_path(remote_path)
        logger.debug(f"put_buffer: {len(buffer)} bytes -> {self.protocol}:{full_path}")

        if self.protocol == "file":
            from .utils import safe_write

            Path(full_path).parent.mkdir(parents=True, exist_ok=True)
            safe_write(full_path, buffer)
        else:
            self.fs.pipe_file(full_path, buffer)

    def get_buffer(self, remote_path: str | PurePosixPath) -> bytes:
        """
        Read bytes from storage.

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path in storage.

        Returns
        -------
        bytes
            File contents.

        Raises
        ------
        MissingExternalFile
            If the file does not exist.
        """
        full_path = self._full_path(remote_path)
        logger.debug(f"get_buffer: {self.protocol}:{full_path}")

        try:
            if self.protocol == "file":
                return Path(full_path).read_bytes()
            else:
                return self.fs.cat_file(full_path)
        except FileNotFoundError:
            raise errors.MissingExternalFile(f"Missing external file {full_path}") from None

    def exists(self, remote_path: str | PurePosixPath) -> bool:
        """
        Check if a path (file or directory) exists in storage.

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path in storage.

        Returns
        -------
        bool
            True if the path exists.
        """
        full_path = self._full_path(remote_path)
        logger.debug(f"exists: {self.protocol}:{full_path}")
        return self.fs.exists(full_path)

    def isdir(self, remote_path: str | PurePosixPath) -> bool:
        """
        Check if a path refers to a directory in storage.

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path in storage.

        Returns
        -------
        bool
            True if the path is a directory.
        """
        full_path = self._full_path(remote_path)
        return self.fs.isdir(full_path)

    def remove(self, remote_path: str | PurePosixPath) -> None:
        """
        Remove a file from storage.

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path in storage.
        """
        full_path = self._full_path(remote_path)
        logger.debug(f"remove: {self.protocol}:{full_path}")

        try:
            if self.protocol == "file":
                Path(full_path).unlink(missing_ok=True)
            else:
                self.fs.rm(full_path)
        except FileNotFoundError:
            pass  # Already gone

    def size(self, remote_path: str | PurePosixPath) -> int:
        """
        Get file size in bytes.

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path in storage.

        Returns
        -------
        int
            File size in bytes.
        """
        full_path = self._full_path(remote_path)

        if self.protocol == "file":
            return Path(full_path).stat().st_size
        else:
            return self.fs.size(full_path)

    def open(self, remote_path: str | PurePosixPath, mode: str = "rb"):
        """
        Open a file in storage.

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path in storage.
        mode : str, optional
            File mode (``'rb'``, ``'wb'``, etc.). Default ``'rb'``.

        Returns
        -------
        file-like
            File-like object for reading or writing.
        """
        full_path = self._full_path(remote_path)

        # For write modes on local filesystem, ensure parent directory exists
        if self.protocol == "file" and "w" in mode:
            Path(full_path).parent.mkdir(parents=True, exist_ok=True)

        return self.fs.open(full_path, mode)

    def put_folder(self, local_path: str | Path, remote_path: str | PurePosixPath) -> dict:
        """
        Upload a folder to storage.

        Parameters
        ----------
        local_path : str or Path
            Path to local folder.
        remote_path : str or PurePosixPath
            Destination path in storage.

        Returns
        -------
        dict
            Manifest with keys ``'files'``, ``'total_size'``, ``'item_count'``,
            ``'created'``.
        """
        local_path = Path(local_path)
        if not local_path.is_dir():
            raise errors.DataJointError(f"Not a directory: {local_path}")

        full_path = self._full_path(remote_path)
        logger.debug(f"put_folder: {local_path} -> {self.protocol}:{full_path}")

        # Collect file info for manifest
        files = []
        total_size = 0

        # Use os.walk: Path.walk() requires Python 3.12+
        import os

        for root, dirs, filenames in os.walk(local_path):
            root_path = Path(root)
            for filename in filenames:
                file_path = root_path / filename
                rel_path = file_path.relative_to(local_path).as_posix()
                file_size = file_path.stat().st_size
                files.append({"path": rel_path, "size": file_size})
                total_size += file_size

        # Upload folder contents
        if self.protocol == "file":
            import shutil

            dest = Path(full_path)
            dest.mkdir(parents=True, exist_ok=True)
            for item in local_path.iterdir():
                if item.is_file():
                    shutil.copy2(item, dest / item.name)
                else:
                    shutil.copytree(item, dest / item.name, dirs_exist_ok=True)
        else:
            self.fs.put(str(local_path), full_path, recursive=True)

        # Build manifest
        manifest = {
            "files": files,
            "total_size": total_size,
            "item_count": len(files),
            "created": datetime.now(timezone.utc).isoformat(),
        }

        # Write manifest alongside folder
        manifest_path = f"{remote_path}.manifest.json"
        self.put_buffer(json.dumps(manifest, indent=2).encode(), manifest_path)

        return manifest

    def remove_folder(self, remote_path: str | PurePosixPath) -> None:
        """
        Remove a folder and its manifest from storage.

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path to folder in storage.
        """
        full_path = self._full_path(remote_path)
        logger.debug(f"remove_folder: {self.protocol}:{full_path}")

        try:
            if self.protocol == "file":
                import shutil

                shutil.rmtree(full_path, ignore_errors=True)
            else:
                self.fs.rm(full_path, recursive=True)
        except FileNotFoundError:
            pass

        # Also remove manifest
        manifest_path = f"{remote_path}.manifest.json"
        self.remove(manifest_path)

    def get_fsmap(self, remote_path: str | PurePosixPath) -> fsspec.FSMap:
        """
        Get an FSMap for a path (useful for Zarr/xarray).

        Parameters
        ----------
        remote_path : str or PurePosixPath
            Path in storage.

        Returns
        -------
        fsspec.FSMap
            Mapping interface for the storage path.
        """
        full_path = self._full_path(remote_path)
        return fsspec.FSMap(full_path, self.fs)

    def copy_from_url(self, source_url: str, dest_path: str | PurePosixPath) -> int:
        """
        Copy a file from a remote URL to managed storage.

        Parameters
        ----------
        source_url : str
            Remote URL (``s3://``, ``gs://``, ``http://``, etc.).
        dest_path : str or PurePosixPath
            Destination path in managed storage.

        Returns
        -------
        int
            Size of copied file in bytes.
        """
        protocol, source_path = parse_url(source_url)
        full_dest = self._full_path(dest_path)

        logger.debug(f"copy_from_url: {protocol}://{source_path} -> {self.protocol}:{full_dest}")

        # Get source filesystem
        source_fs = fsspec.filesystem(protocol)

        # Check if source is a directory
        if source_fs.isdir(source_path):
            return self._copy_folder_from_url(source_fs, source_path, dest_path)

        # Copy single file
        if self.protocol == "file":
            # Download to local destination
            Path(full_dest).parent.mkdir(parents=True, exist_ok=True)
            source_fs.get_file(source_path, full_dest)
            return Path(full_dest).stat().st_size
        else:
            # Remote-to-remote copy via streaming
            with source_fs.open(source_path, "rb") as src:
                content = src.read()
            self.fs.pipe_file(full_dest, content)
            return len(content)

    def _copy_folder_from_url(
        self, source_fs: fsspec.AbstractFileSystem, source_path: str, dest_path: str | PurePosixPath
    ) -> dict:
        """
        Copy a folder from a remote URL to managed storage.

        Parameters
        ----------
        source_fs : fsspec.AbstractFileSystem
            Source filesystem.
        source_path : str
            Path in source filesystem.
        dest_path : str or PurePosixPath
            Destination path in managed storage.

        Returns
        -------
        dict
            Manifest with keys ``'files'``, ``'total_size'``, ``'item_count'``,
            ``'created'``.
        """
        full_dest = self._full_path(dest_path)
        logger.debug(f"copy_folder_from_url: {source_path} -> {self.protocol}:{full_dest}")

        # Collect file info for manifest
        files = []
        total_size = 0

        # Walk source directory
        for root, dirs, filenames in source_fs.walk(source_path):
            for filename in filenames:
                src_file = f"{root}/{filename}" if root != source_path else f"{source_path}/{filename}"
                rel_path = src_file[len(source_path) :].lstrip("/")
                file_size = source_fs.size(src_file)
                files.append({"path": rel_path, "size": file_size})
                total_size += file_size

                # Copy file
                dest_file = f"{full_dest}/{rel_path}"
                if self.protocol == "file":
                    Path(dest_file).parent.mkdir(parents=True, exist_ok=True)
                    source_fs.get_file(src_file, dest_file)
                else:
                    with source_fs.open(src_file, "rb") as src:
                        content = src.read()
                    self.fs.pipe_file(dest_file, content)

        # Build manifest
        manifest = {
            "files": files,
            "total_size": total_size,
            "item_count": len(files),
            "created": datetime.now(timezone.utc).isoformat(),
        }

        # Write manifest alongside folder
        manifest_path = f"{dest_path}.manifest.json"
        self.put_buffer(json.dumps(manifest, indent=2).encode(), manifest_path)

        return manifest

    def source_is_directory(self, source: str) -> bool:
        """
        Check if a source path (local or remote URL) is a directory.

        Parameters
        ----------
        source : str
            Local path or remote URL.

        Returns
        -------
        bool
            True if source is a directory.
        """
        if is_url(source):
            protocol, path = parse_url(source)
            source_fs = fsspec.filesystem(protocol)
            return source_fs.isdir(path)
        else:
            return Path(source).is_dir()

    def source_exists(self, source: str) -> bool:
        """
        Check if a source path (local or remote URL) exists.

        Parameters
        ----------
        source : str
            Local path or remote URL.

        Returns
        -------
        bool
            True if source exists.
        """
        if is_url(source):
            protocol, path = parse_url(source)
            source_fs = fsspec.filesystem(protocol)
            return source_fs.exists(path)
        else:
            return Path(source).exists()

    def get_source_size(self, source: str) -> int | None:
        """
        Get the size of a source file (local or remote URL).

        Parameters
        ----------
        source : str
            Local path or remote URL.

        Returns
        -------
        int or None
            Size in bytes, or None if directory or cannot determine.
        """
        try:
            if is_url(source):
                protocol, path = parse_url(source)
                source_fs = fsspec.filesystem(protocol)
                if source_fs.isdir(path):
                    return None
                return source_fs.size(path)
            else:
                p = Path(source)
                if p.is_dir():
                    return None
                return p.stat().st_size
        except Exception:
            return None


STORE_METADATA_FILENAME = "datajoint_store.json"


def get_storage_backend(spec: dict[str, Any]) -> StorageBackend:
    """
    Factory function to create a storage backend from configuration.

    Parameters
    ----------
    spec : dict[str, Any]
        Storage configuration dictionary.

    Returns
    -------
    StorageBackend
        Configured storage backend instance.
    """
    return StorageBackend(spec)


def verify_or_create_store_metadata(backend: StorageBackend, spec: dict[str, Any]) -> dict:
    """
    Verify or create the store metadata file at the storage root.

    On first use, creates the ``datajoint_store.json`` file with project info.
    On subsequent uses, verifies the ``project_name`` matches.

    Parameters
    ----------
    backend : StorageBackend
        Storage backend instance.
    spec : dict[str, Any]
        Object storage configuration spec.

    Returns
    -------
    dict
        Store metadata dictionary.

    Raises
    ------
    DataJointError
        If ``project_name`` mismatch detected.
    """
    from .version import __version__ as dj_version

    project_name = spec.get("project_name")
    location = spec.get("location", "")

    # Metadata file path at storage root
    metadata_path = f"{location}/{STORE_METADATA_FILENAME}" if location else STORE_METADATA_FILENAME

    try:
        # Try to read existing metadata
        if backend.exists(metadata_path):
            metadata_content = backend.get_buffer(metadata_path)
            metadata = json.loads(metadata_content)

            # Verify project_name matches
            store_project = metadata.get("project_name")
            if store_project and store_project != project_name:
                raise errors.DataJointError(
                    f"Object store project name mismatch.\n"
                    f'  Client configured: "{project_name}"\n'
                    f'  Store metadata: "{store_project}"\n'
                    f"Ensure all clients use the same object_storage.project_name setting."
                )

            return metadata
        else:
            # Create new metadata
            metadata = {
                "project_name": project_name,
                "created": datetime.now(timezone.utc).isoformat(),
                "format_version": "1.0",
                "datajoint_version": dj_version,
            }

            # Optional database info - not enforced, just informational
            # These would need to be passed in from the connection context
            # For now, omit them

            backend.put_buffer(json.dumps(metadata, indent=2).encode(), metadata_path)
            return metadata

    except errors.DataJointError:
        raise
    except Exception as e:
        # Log warning but don't fail - metadata is informational
        logger.warning(f"Could not verify/create store metadata: {e}")
        return {"project_name": project_name}
