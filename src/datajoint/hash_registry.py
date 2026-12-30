"""
Hash-addressed storage registry for DataJoint.

This module provides hash-addressed storage with deduplication for the ``<hash>``
codec. Content is identified by a Base32-encoded MD5 hash and stored with
per-schema isolation::

    {hash_prefix}/{schema}/{hash}          (hash_prefix defaults to _hash)

With optional subfolding (configured per-store)::

    {hash_prefix}/{schema}/{fold1}/{fold2}/{hash}

Subfolding creates directory hierarchies to improve performance on filesystems
that struggle with large directories (ext3, FAT32, NFS). Modern filesystems
(ext4, XFS, ZFS, S3) handle flat directories efficiently.

**Storage Model:**

- **Hash** is used for content identification (deduplication, integrity verification)
- **Path** is always stored in metadata and used for all file operations

This design protects against configuration changes (e.g., subfolding) affecting
existing data. The path stored at insert time is always used for retrieval.

Hash-addressed storage is used by ``<hash@>``, ``<blob@>``, and ``<attach@>`` types.
Deduplication occurs within each schema. Deletion requires garbage collection
via ``dj.gc.GarbageCollector``.

See Also
--------
datajoint.gc : Garbage collection for orphaned storage items.
"""

from __future__ import annotations

import base64
import hashlib
import logging
from typing import TYPE_CHECKING, Any

from .errors import DataJointError
from .storage import StorageBackend

if TYPE_CHECKING:
    from .settings import Config

logger = logging.getLogger(__name__.split(".")[0])


def compute_hash(data: bytes) -> str:
    """
    Compute Base32-encoded MD5 hash of content.

    Parameters
    ----------
    data : bytes
        Content bytes.

    Returns
    -------
    str
        Base32-encoded hash (26 lowercase characters, no padding).
    """
    md5_digest = hashlib.md5(data).digest()
    # Base32 encode, remove padding, lowercase for filesystem compatibility
    return base64.b32encode(md5_digest).decode("ascii").rstrip("=").lower()


def _subfold(name: str, folds: tuple[int, ...]) -> tuple[str, ...]:
    """
    Create subfolding hierarchy from a hash string.

    Parameters
    ----------
    name : str
        Hash string to subfold.
    folds : tuple[int, ...]
        Lengths of each subfolder level.

    Returns
    -------
    tuple[str, ...]
        Subfolder names.

    Examples
    --------
    >>> _subfold("abcdefgh", (2, 3))
    ('ab', 'cde')
    """
    if not folds:
        return ()
    return (name[: folds[0]],) + _subfold(name[folds[0] :], folds[1:])


def build_hash_path(
    content_hash: str,
    schema_name: str,
    subfolding: tuple[int, ...] | None = None,
    *,
    hash_prefix: str,
) -> str:
    """
    Build the storage path for hash-addressed storage.

    Path structure without subfolding::

        {hash_prefix}/{schema}/{hash}          (hash_prefix defaults to _hash)

    Path structure with subfolding (e.g., (2, 2))::

        {hash_prefix}/{schema}/{fold1}/{fold2}/{hash}

    Parameters
    ----------
    content_hash : str
        Base32-encoded hash (26 characters).
    schema_name : str
        Database/schema name for isolation.
    subfolding : tuple[int, ...], optional
        Subfolding pattern from store config. None means flat (no subfolding).
    hash_prefix : str
        Section prefix from the store's ``hash_prefix`` setting. There is no
        fallback here by design: settings (``get_store_spec``) is the single
        source of the ``"_hash"`` default, applied to every store spec.

    Returns
    -------
    str
        Relative path within the store.
    """
    # Validate hash format (26 base32 chars, lowercase alphanumeric)
    if not (len(content_hash) == 26 and content_hash.isalnum() and content_hash.islower()):
        raise DataJointError(f"Invalid content hash (expected 26-char lowercase base32): {content_hash}")

    prefix = hash_prefix.strip("/")
    section = f"{prefix}/" if prefix else ""
    if subfolding:
        folds = _subfold(content_hash, subfolding)
        fold_path = "/".join(folds)
        return f"{section}{schema_name}/{fold_path}/{content_hash}"
    else:
        return f"{section}{schema_name}/{content_hash}"


def get_store_backend(store_name: str | None = None, config: Config | None = None) -> StorageBackend:
    """
    Get a StorageBackend for hash-addressed storage.

    Parameters
    ----------
    store_name : str, optional
        Name of the store to use. If None, uses stores.default.
    config : Config, optional
        Config instance. If None, falls back to global settings.config.

    Returns
    -------
    StorageBackend
        StorageBackend instance.
    """
    if config is None:
        from .settings import config  # type: ignore[assignment]
    assert config is not None
    # get_store_spec handles None by using stores.default
    spec = config.get_store_spec(store_name)
    return StorageBackend(spec)


def get_store_subfolding(store_name: str | None = None, config: Config | None = None) -> tuple[int, ...] | None:
    """
    Get the subfolding configuration for a store.

    Parameters
    ----------
    store_name : str, optional
        Name of the store. If None, uses stores.default.
    config : Config, optional
        Config instance. If None, falls back to global settings.config.

    Returns
    -------
    tuple[int, ...] | None
        Subfolding pattern (e.g., (2, 2)) or None for flat storage.
    """
    if config is None:
        from .settings import config  # type: ignore[assignment]
    assert config is not None
    spec = config.get_store_spec(store_name)
    subfolding = spec.get("subfolding")
    if subfolding is not None:
        return tuple(subfolding)
    return None


def put_hash(
    data: bytes,
    schema_name: str,
    store_name: str | None = None,
    config: Config | None = None,
    *,
    connection: Any = None,
) -> dict[str, Any]:
    """
    Store content using hash-addressed storage.

    If the content already exists (same hash in same schema), it is not
    re-uploaded. Returns metadata including the hash, path, store, and size.

    Before checking whether the file exists, the write removes the file's
    garbage collection label, if any, under the file's lock and on the
    connection's clearing session (see :func:`datajoint.gc_lock.clear_label`).
    A file that garbage collection had labeled as unreferenced is then never
    deleted after this write found it. If a stopped deletion claimed the file,
    the write waits the settle time first and uploads the file again if it is gone.

    The clear costs, per value written, three short statements on the clearing
    session (take the lock, read the label, release the lock), and one more
    for a schema whose ``~gc_mark`` table has not been seen yet; the clearing
    session is one more database connection per writing process.

    The path is always stored in metadata and used for retrieval, protecting
    against configuration changes (e.g., subfolding) affecting existing data.

    Parameters
    ----------
    data : bytes
        Content bytes to store.
    schema_name : str
        Database/schema name for path isolation.
    store_name : str, optional
        Name of the store. If None, uses default store.
    config : Config, optional
        Config instance. If None, falls back to global settings.config.
    connection : Connection
        The connection the row is written on. Required: its clearing session
        removes the file's garbage collection label.

    Returns
    -------
    dict[str, Any]
        Metadata dict with keys: hash, path, schema, store, size.

    Raises
    ------
    DataJointError
        If no connection is given, or the label cannot be cleared.
    """
    from .gc_lock import clear_label

    if connection is None:
        raise DataJointError(
            "put_hash needs the connection the row is written on, to clear the file's garbage collection label."
        )
    content_hash = compute_hash(data)
    if config is None:
        from .settings import config  # type: ignore[assignment]
    assert config is not None
    spec = config.get_store_spec(store_name)
    subfolding = tuple(spec["subfolding"]) if spec.get("subfolding") else None
    path = build_hash_path(
        content_hash,
        schema_name,
        subfolding,
        hash_prefix=spec["hash_prefix"],  # always present: settings applies the default
    )

    # Clear the label before the existence check, so a purge cannot delete
    # the file after this write found it.
    clear_label(connection, schema_name, path, refuse_claimed=False)

    backend = get_store_backend(store_name, config=config)

    # Check if content already exists (deduplication within schema)
    if not backend.exists(path):
        backend.put_buffer(data, path)
        logger.debug(f"Stored new hash: {content_hash} ({len(data)} bytes)")
    else:
        logger.debug(f"Hash already exists: {content_hash}")

    return {
        "hash": content_hash,
        "path": path,  # Always stored for retrieval
        "schema": schema_name,
        "store": config.resolve_store_name(store_name),
        "size": len(data),
    }


def get_hash(metadata: dict[str, Any], config: Config | None = None) -> bytes:
    """
    Retrieve content using stored metadata.

    Uses the stored path directly (not derived from hash) to protect against
    configuration changes affecting existing data.

    Parameters
    ----------
    metadata : dict
        Metadata dict with keys: path, hash, store (optional), and
        attachment_name (only on attachments migrated from DataJoint 0.14).
    config : Config, optional
        Config instance. If None, falls back to global settings.config.

    Returns
    -------
    bytes
        Content bytes.

    Raises
    ------
    MissingExternalFile
        If content is not found at the stored path.
    DataJointError
        If hash verification fails (data corruption).

    Notes
    -----
    DataJoint 0.14 stored an attachment's contents alone in its file, and hashed
    the attachment name, a NUL byte, and the contents. Those are the bytes that
    ``<attach>`` stores, so for a migrated attachment the name is put back in
    front of the contents before the hash is checked.
    """
    path = metadata["path"]
    expected_hash = metadata["hash"]
    store_name = metadata.get("store")

    backend = get_store_backend(store_name, config=config)
    data = backend.get_buffer(path)
    attachment_name = metadata.get("attachment_name")
    if attachment_name is not None:
        data = attachment_name.encode("utf-8") + b"\x00" + data

    # Verify hash for integrity
    actual_hash = compute_hash(data)
    if actual_hash != expected_hash:
        raise DataJointError(f"Hash mismatch: expected {expected_hash}, got {actual_hash}. Data at {path} may be corrupted.")

    return data


def delete_path(
    path: str,
    store_name: str | None = None,
    config: Config | None = None,
) -> bool:
    """
    Delete content at the specified path from storage.

    This should only be called after verifying no references exist.
    Use garbage collection to safely remove unreferenced content.

    Parameters
    ----------
    path : str
        Storage path (as stored in metadata).
    store_name : str, optional
        Name of the store. If None, uses default store.
    config : Config, optional
        Config instance. If None, falls back to global settings.config.

    Returns
    -------
    bool
        True if content was deleted, False if it didn't exist.

    Warnings
    --------
    This permanently deletes content. Ensure no references exist first.
    """
    backend = get_store_backend(store_name, config=config)

    if backend.exists(path):
        backend.remove(path)
        logger.debug(f"Deleted: {path}")
        return True
    return False
