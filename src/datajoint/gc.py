"""
Garbage collection for object storage.

Deleting rows never deletes their files. Garbage collection finds the store
files that no row references any more and removes them in two phases:

Mark
    Scans references, lists the store, and labels each unreferenced unit (a
    hash-addressed file, or a schema-addressed object root with its manifest)
    with a row in the hidden ``~gc_mark`` table of the schema its path names.
    It deletes no unit.

Purge
    Scans references again, removes the label of every unit that is referenced
    again, and deletes each unreferenced unit whose label is older than the
    grace period (``gc.grace_seconds``, 7 days by default).

A labeled unit stays readable, and a write that reuses it removes the label
under a database lock named after the unit's path (see ``datajoint.gc_lock``).
See the garbage collection specification for the full protocol and the
conditions under which it is safe.

DataJoint uses two managed storage sections:

Hash-addressed storage
    Types: ``<hash@>``, ``<blob@>``, ``<attach@>``, and custom codecs that
    store through them.
    Path: ``{hash_prefix}/{schema}/{hash}`` (with optional subfolding;
    ``hash_prefix`` defaults to ``_hash``). The unit is the file.

Schema-addressed storage
    Types: ``<object@>``, ``<npy@>``, custom ``SchemaCodec`` subclasses, and
    custom codecs that store through them.
    Path: ``{schema_prefix}/{schema}/{table}/{pk}/...`` (``schema_prefix``
    defaults to ``_schema``). The unit is the object root: the first path
    component below the primary-key folders, with its ``.manifest.json``.

A collector works on one store and the schemas given, which share one
connection::

    import datajoint as dj

    collector = dj.gc.GarbageCollector(schema1, schema2, store="mystore")
    stats = collector.collect()               # report only (dry_run=True default)
    stats = collector.collect(dry_run=False)  # mark, then purge expired labels

Every managed path embeds its schema name, so a collector lists, labels and
deletes only its own schemas' files. References, however, are read from every
DataJoint schema on the server, since rows of one schema can point to files of
another (``reference_schemas`` narrows this, with a warning). References are
matched to the collector's store by location, not by store name.

Root-level layout (``schema_prefix=""``). Files migrated from DataJoint 0.14
stay where 0.14 stored them, ``{database}/...``, which is then inside the schema
section, and ``<filepath@>`` files may lie there too. In this layout only, the
collector keeps these files:

- a file that a hash reference (such as a migrated ``<blob@>`` or ``<attach@>``
  value) or a ``<filepath@>`` reference points to counts as referenced;
- a file named as 0.14 named blobs and attachments (32 hex digits, optionally
  followed by ``.`` and a name) is never an orphan;
- a file directly under ``{schema}/``, with no subfolder, is never an orphan;
- the section of a schema that still has 0.14 ``~external_*`` tracking tables is
  not listed at all, and the schema is reported under ``skipped_schemas``.

Schema names that contain ``=``. Objects under a ``partition_pattern`` lie in
``attr=value`` folders right below ``schema_prefix``, so the schema-addressed
section of such a schema cannot be told apart from a partition folder. It is not
listed, its hash section is (unless both prefixes are empty), and the schema is
reported under ``skipped_schemas``.

See Also
--------
datajoint.builtin_codecs : Codec implementations for object storage types.
"""

from __future__ import annotations

import bisect
import concurrent.futures
import contextlib
import logging
import os
import posixpath
import re
import time
import warnings
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Iterable

from . import gc_lock
from .errors import DataJointError
from .gc_lock import (
    GcSession,
    acquire_lock,
    delete_label,
    ensure_gc_mark_table,
    gc_mark_table_name,
    path_hash,
    read_label,
    release_lock,
)
from .hash_registry import get_store_backend

if TYPE_CHECKING:
    from .schemas import _Schema as Schema

logger = logging.getLogger(__name__.split(".")[0])

# Base32 content-hash filename: 26 lowercase alphanumeric chars.
_BASE32_HASH = re.compile(r"^[a-z2-7]{26}$")

# DataJoint 0.14 named an in-store blob by the hex MD5 digest of its contents,
# and an attachment by that digest, a dot, and the attachment's name, under
# ``{database}/``. These files can sit inside the root-level schema section.
_LEGACY_014_NAME = re.compile(r"^[0-9a-f]{32}(\..+)?$")

# A local-store write goes through a hidden temporary file beside its destination.
_TEMP_FILE = re.compile(r"^\.[0-9a-f]{16}\.tmp$")

_MANIFEST = ".manifest.json"

# Schemas that never hold DataJoint tables.
_SYSTEM_SCHEMAS = {
    "mysql": ("mysql", "information_schema", "performance_schema", "sys"),
    "postgresql": ("pg_catalog", "information_schema", "pg_toast"),
}

#: Idle limit of the collector's session, in seconds. None means twice the
#: settle time. A collector host that disappears without closing its
#: connection then releases its unit locks within this time.
IDLE_LIMIT_SECONDS: float | None = None

_FETCH_BATCH = 1000


def _kept_in_root_level_layout(path: str) -> bool:
    """
    Return True for a root-level schema-section file that GC never treats as an orphan.

    That is a file named as 0.14 named its blobs and attachments, or a file
    directly under ``{schema}/`` (``{schema}/{name}``). 2.x schema-addressed
    paths are ``{schema}/{table}/...``, so a file with no subfolder is a 0.14
    file stored without subfolding, or a blob that 0.14 had migrated from 0.11.
    """
    return path.count("/") == 1 or bool(_LEGACY_014_NAME.match(path.rsplit("/", 1)[-1]))


def _normalized(paths: Iterable[str]) -> set[str]:
    """
    Return reference paths in the form the store listing uses.

    A ``<filepath@>`` value is stored as written, so it may hold ``./``, ``//``
    or backslashes (``./{schema}/sub/a.txt``) and still read. The store listing
    returns clean relative paths (``{schema}/sub/a.txt``).
    """
    return {posixpath.normpath(p.replace("\\", "/")).lstrip("/") for p in paths}


def _is_covered(path: str, referenced: set[str]) -> bool:
    """
    Return True if a stored file is covered by a referenced path.

    A reference covers a path equal to it, any path under it, and the
    ``.manifest.json`` beside it.
    """
    if path.endswith(_MANIFEST):
        path = path[: -len(_MANIFEST)]
    if path in referenced:
        return True
    idx = path.rfind("/")
    while idx > 0:
        if path[:idx] in referenced:
            return True
        idx = path.rfind("/", 0, idx)
    return False


def _has_reference_under(root: str, sorted_refs: list[str]) -> bool:
    """Return True if any reference lies below ``root``."""
    prefix = root + "/"
    i = bisect.bisect_left(sorted_refs, prefix)
    return i < len(sorted_refs) and sorted_refs[i].startswith(prefix)


# For each operation collection needs: the methods of an fsspec filesystem, any
# one of which, when the filesystem's class defines it, provides the operation.
# fsspec's base classes implement these operations on top of a few methods
# (``ls``, ``info``, ``_rm``, or their async forms ``_ls``, ``_info``,
# ``_rm_file``) that raise NotImplementedError unless the filesystem defines
# them, so the presence of a method alone says nothing. For an async
# filesystem, ``exists``, ``size`` and ``isdir`` are built on ``_info``, not on
# ``_ls``; and ``rm_file`` is built on ``_rm_file``. Recent fsspec releases
# build an async ``_rm_file`` on ``_rm``, which may expand the path as a
# pattern (``*``, ``?`` or ``[``), so an async filesystem must define
# ``rm_file`` or ``_rm_file``.
# Collection lists folders with ``ls`` itself (see ``gc_lock.walk_strict``),
# so a filesystem that defines ``walk`` but not ``ls`` is refused.
_SYNC_PROVIDERS = {
    "ls": ("ls",),
    "exists": ("exists", "info", "ls"),
    "rm_file": ("rm_file", "_rm"),
    "size or info": ("size", "info", "ls"),
    "isdir": ("isdir", "info", "ls"),
}
_ASYNC_PROVIDERS = {
    "ls": ("ls", "_ls"),
    "exists": ("exists", "_exists", "info", "_info"),
    "rm_file": ("rm_file", "_rm_file"),
    "size or info": ("size", "_size", "info", "_info"),
    "isdir": ("isdir", "_isdir", "info", "_info"),
}
_OPERATIONS = ("ls", "exists", "rm_file", "isdir")


def _fsspec_classes():
    try:
        from fsspec.asyn import AsyncFileSystem
        from fsspec.spec import AbstractFileSystem
    except ImportError:  # pragma: no cover - fsspec is a dependency
        return None, None
    return AbstractFileSystem, AsyncFileSystem


def _defines(fs, name: str) -> bool:
    """True if ``fs``'s class, or a parent other than fsspec's base classes, defines ``name``."""
    return gc_lock.defines_any(fs, (name,))


def _missing_operations(fs) -> list[str]:
    """
    The operations collection needs that a store's filesystem does not provide.

    A filesystem that is not an fsspec subclass must have each method. An
    fsspec subclass must define, in its own class or a parent other than
    fsspec's base classes, at least one method that provides each operation.
    """
    AbstractFileSystem, AsyncFileSystem = _fsspec_classes()
    if AbstractFileSystem is None or not isinstance(fs, AbstractFileSystem):
        missing = [op for op in _OPERATIONS[:3] if not callable(getattr(fs, op, None))]
        if not (callable(getattr(fs, "size", None)) or callable(getattr(fs, "info", None))):
            missing.append("size or info")
        if not callable(getattr(fs, "isdir", None)):
            missing.append("isdir")
        return missing
    providers = _ASYNC_PROVIDERS if isinstance(fs, AsyncFileSystem) else _SYNC_PROVIDERS
    return [op for op, names in providers.items() if not any(_defines(fs, n) for n in names)]


def store_location(spec: dict) -> tuple:
    """
    The location a store specification points to, for matching references by location.

    Two store names count as one store when their locations are equal: the
    protocol, the endpoint host, the bucket and the location; for a local
    store, the resolved path.
    """
    protocol = str(spec.get("protocol") or "").lower()
    location = str(spec.get("location") or "")
    if protocol == "file":
        return ("file", os.path.realpath(os.path.expanduser(location)))
    endpoint = str(spec.get("endpoint") or "").lower()
    host = re.sub(r"^[a-z][a-z0-9+.-]*://", "", endpoint).rstrip("/")
    bucket = str(spec.get("bucket") or spec.get("container") or "")
    extras = tuple(sorted((k, str(spec[k])) for k in ("account_name", "project", "volume") if spec.get(k)))
    return (protocol, host, bucket, location.strip("/"), extras)


def _column_attribute(name: str, comment: str | None):
    """
    Build a heading ``Attribute`` for a codec column from its stored comment.

    Returns None for a column that does not record a codec type. A codec that
    is not registered yields the placeholder, whose ``referenced_paths`` raises.
    """
    from .codecs import lookup_codec
    from .heading import Attribute, _MissingType, default_attribute_properties, split_type_comment

    declared, _ = split_type_comment(comment)
    if not declared or not declared.startswith("<"):
        return None
    try:
        codec, store = lookup_codec(declared)
    except DataJointError:
        codec, store = _MissingType(declared), None
    return Attribute(**{**default_attribute_properties, "name": name, "type": declared, "codec": codec, "store": store})


# Column types that can hold store metadata: every store-backed codec chain
# (``<hash>``, ``<object>``, ``<filepath>``) ends in ``json``, which is ``json``
# on MySQL and ``jsonb`` on PostgreSQL.
_METADATA_COLUMN_TYPES = ("json", "jsonb")


def _column_kinds(attr, sql_type: str | None = None) -> set[str]:
    """
    Which reference sets a column's values belong to: ``hash``, ``schema`` and ``filepath``.

    A codec chain that cannot be resolved (for example an unregistered codec)
    counts as both hash- and schema-addressed, so its values are read, if the
    column's SQL type can hold store metadata. A column of another type (for
    example a DataJoint 0.14 adapted attribute, stored in a ``longblob``)
    cannot reference the store and is skipped. ``sql_type`` None means unknown.
    """
    if getattr(attr.codec, "name", "") == "filepath":
        return {"filepath"}
    if attr._codec_chain() is None:
        if sql_type is not None and sql_type.strip().lower() not in _METADATA_COLUMN_TYPES:
            return set()
        return {"hash", "schema"}
    kinds = set()
    if attr.is_hash_object:
        kinds.add("hash")
    if attr.is_schema_object:
        kinds.add("schema")
    return kinds


@dataclass
class _Survey:
    """One scan of references and one listing of the store."""

    hash_refs: set = field(default_factory=set)
    schema_refs: set = field(default_factory=set)
    filepath_refs: set = field(default_factory=set)
    hash_stored: dict = field(default_factory=dict)  # path -> size
    schema_stored: dict = field(default_factory=dict)  # path -> size
    temp_files: dict = field(default_factory=dict)  # path -> full path
    units: dict = field(default_factory=dict)  # unit path -> {"schema", "kind", "files", "size"}
    orphans: set = field(default_factory=set)  # unit paths
    skipped_schemas: list = field(default_factory=list)


class _LockLost(DataJointError):
    """The collector's session no longer holds a unit lock."""


class GarbageCollector:
    """
    Garbage collector for one store and a fixed set of schemas.

    Parameters
    ----------
    *schemas : Schema
        The schemas whose files are collected. At least one is required, and
        all must share one connection. Every managed path embeds its schema,
        so files of other schemas are never listed, labeled or deleted.
    store : str, optional
        Store name. None or ``""`` is the default store.
    config : Config, optional
        Config that defines the store. Defaults to the connection's config.
    reference_schemas : list, optional
        Schemas (objects or names) whose rows are read for references. By
        default every DataJoint schema on the server is read. Narrowing it
        emits a warning: a file referenced only from an unread schema is
        collected. On MySQL, a connection that cannot read every schema on
        the server is a scan error, since MySQL's catalog leaves out the
        columns it cannot read.

    Raises
    ------
    DataJointError
        If no schema is given, the schemas use different connections, the
        store is not configured, or the store's filesystem lacks an operation
        that collection needs (``ls``, ``exists``, ``size`` or ``info``,
        ``rm_file`` and ``isdir``).
    """

    def __init__(
        self,
        *schemas: "Schema",
        store: str | None = None,
        config=None,
        reference_schemas: Iterable | None = None,
    ) -> None:
        if not schemas:
            raise DataJointError("At least one schema must be provided")
        connection = schemas[0].connection
        if any(s.connection is not connection for s in schemas[1:]):
            raise DataJointError("All schemas given to a garbage collector must share one connection.")
        if not connection.adapter.connects_to_server:
            raise DataJointError(
                "Garbage collection does not run on an in-memory database: it would delete files that "
                "schemas on a database server still reference."
            )
        self.schemas = schemas
        self.connection = connection
        # An empty name (the bare ``@`` form) means the default store, as None does.
        self.store = store or None
        self.config = config if config is not None else connection._config
        self.backend = get_store_backend(store, config=self.config)
        if getattr(self.backend, "protocol", None) in ("s3", "gcs", "azure"):
            # Every delete call must end within the settle time of the lock
            # check before it; bound the client's timeouts and retries to that.
            self.backend._fs = self.backend._create_filesystem(call_limit_seconds=gc_lock.SETTLE_SECONDS)
        spec = self.config.get_store_spec(store)
        self._spec = spec
        self._hash_prefix = spec["hash_prefix"].strip("/")  # settings applies the "_hash" default
        self._schema_prefix = spec["schema_prefix"].strip("/")  # ... "_schema" default
        self._location = store_location(spec)
        self._check_filesystem()
        if reference_schemas is not None:
            self.reference_schemas = [getattr(s, "database", s) for s in reference_schemas]
            warnings.warn(
                "reference_schemas narrows the reference scan: a file referenced only from a schema "
                "outside it is treated as unreferenced and collected.",
                stacklevel=2,
            )
        else:
            self.reference_schemas = None
        # Errors of the current run: schemas, tables or columns whose references
        # could not be read, values that could not be parsed, store names that
        # are not configured, and store listings that failed. Non-empty blocks
        # mark() and purge(). Reset at the start of each run.
        self._scan_errors: list[str] = []
        # Callables invoked at fixed points of a run, by name; used by tests to
        # interleave other sessions deterministically.
        self._hooks: dict[str, Callable] = {}
        self._session: GcSession | None = None

    def _check_filesystem(self) -> None:
        fs = self.backend.fs
        missing = _missing_operations(fs)
        if missing:
            hint = ""
            if "rm_file" in missing and _defines(fs, "_rm"):
                # An async filesystem from a release that predates single-file deletion.
                hint = " Upgrade the filesystem package (for azure, adlfs 2026.2 or later)."
            raise DataJointError(
                f"The filesystem of store {self.store or 'default'!r} lacks operations that garbage "
                f"collection needs: {', '.join(missing)}.{hint}"
            )

    @property
    def _schema_names(self) -> list[str]:
        return [s.database for s in self.schemas]

    def _hook(self, name: str, **info) -> None:
        hook = self._hooks.get(name)
        if hook is not None:
            hook(self, **info)

    # ------------------------------------------------------------------ #
    # Sessions and checks
    # ------------------------------------------------------------------ #
    def _open_session(self) -> GcSession:
        """
        Open the collector's own database session, each statement committed at once.

        Its statements never reconnect. The idle limit is set later, by
        :meth:`_set_idle_limit`, once the scan and the store listing are done.
        """
        conn = self.connection
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", ".*deprecated.*")
            raw = conn.adapter.connect(**conn._build_connect_kwargs())
        return GcSession(raw, conn.adapter)

    @staticmethod
    def _idle_limit() -> float:
        return IDLE_LIMIT_SECONDS if IDLE_LIMIT_SECONDS is not None else 2 * gc_lock.SETTLE_SECONDS

    def _set_idle_limit(self, session: GcSession) -> None:
        """
        Set the session's idle limit to twice the settle time, before the first unit lock.

        The server then releases the session's unit locks soon after the
        collector's host disappears. It is set only once the scan and the store
        listing are done: listing a large store sends no statement on the
        session and can take longer than the limit, while no lock is held. An
        error here stops that phase (mark, purge or restore) before it changes
        anything; in :meth:`collect`, an error in the purge phase leaves the
        labels the mark phase set, as any purge error does.
        """
        idle = self._idle_limit()
        if session.backend == "mysql":
            session.query(f"SET SESSION wait_timeout = {max(1, int(idle))}")
        elif session.backend == "postgresql":
            session.query(f"SET idle_session_timeout = {max(1, int(idle * 1000))}")

    @contextlib.contextmanager
    def _run_session(self):
        """A fresh collector session for one run, closed at the end."""
        session = self._open_session()
        self._session = session
        try:
            yield session
        finally:
            session.close()
            if self._session is session:
                self._session = None

    def _require_lockable(self, phase: str) -> None:
        if self.connection.in_transaction:
            raise DataJointError(f"{phase}() cannot run while the connection has a transaction open.")
        backend = self.connection.adapter.backend
        if backend not in ("mysql", "postgresql"):
            raise DataJointError(f"{phase}() is not supported on the {backend} backend.")

    @staticmethod
    def _db_now(session: GcSession) -> int:
        """The database clock, in integer seconds since the Unix epoch."""
        if session.backend == "postgresql":
            sql = "SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()))::bigint"
        else:
            sql = "SELECT UNIX_TIMESTAMP()"
        return int(session.query(sql).fetchone()[0])

    def _grace(self, grace_seconds: int | None) -> int:
        grace = self.config.gc.grace_seconds if grace_seconds is None else int(grace_seconds)
        if grace < 0:
            raise DataJointError("grace_seconds must be zero or positive.")
        if grace == 0:
            warnings.warn(
                "grace_seconds=0: a file labeled by this run can be deleted while a write that "
                "references it is still in progress. Use it only where no other client writes.",
                stacklevel=3,
            )
        return grace

    # ------------------------------------------------------------------ #
    # References
    # ------------------------------------------------------------------ #
    def hash_references(self, verbose: bool = False) -> set[str]:
        """
        Paths of hash-addressed files that rows reference in this collector's store.

        Reads every DataJoint schema on the server (or ``reference_schemas``).
        A failure is recorded in the collector's scan errors rather than
        skipped silently; the affected references are missing from the set.
        """
        return self._references_of("hash", verbose)

    def schema_references(self, verbose: bool = False) -> set[str]:
        """
        Paths of schema-addressed objects that rows reference in this collector's store.

        For a folder-valued object the path is the folder, not its files.
        Failures are handled as in :meth:`hash_references`.
        """
        return self._references_of("schema", verbose)

    def filepath_references(self, verbose: bool = False) -> set[str]:
        """
        Paths that ``<filepath@>`` columns reference in this collector's store.

        These count as references only in the root-level layout
        (``schema_prefix=""``), where a ``<filepath@>`` file may lie inside a
        schema section. Failures are handled as in :meth:`hash_references`.
        """
        return self._references_of("filepath", verbose)

    def _references_of(self, kind: str, verbose: bool) -> set[str]:
        session = self._open_session()
        try:
            refs = self._scan(session, verbose)
        finally:
            session.close()
        return refs[kind]

    def _is_replica(self, session: GcSession) -> bool:
        """True if the session reaches a server that does not accept writes."""
        if session.backend == "postgresql":
            return bool(session.query("SELECT pg_is_in_recovery()").fetchone()[0])
        if session.backend == "mysql":
            return bool(session.query("SELECT @@global.read_only OR @@innodb_read_only").fetchone()[0])
        return False

    @staticmethod
    def _reads_every_schema(session: GcSession) -> bool:
        """
        True if a MySQL session can read every schema on the server.

        MySQL's catalog lists only the columns the session can read, so a scan
        that cannot read some schemas would miss their references without an
        error. ``SHOW GRANTS`` of the current user includes its active roles.
        """
        system = _SYSTEM_SCHEMAS["mysql"]
        reads_all = False
        for (line,) in session.query("SHOW GRANTS").fetchall():
            line = line.decode() if isinstance(line, bytes) else str(line)
            match = re.match(r"(GRANT|REVOKE) (.+?) ON (\*|`(?:[^`]|``)+`)\.\* (TO|FROM) ", line)
            if not match:
                continue
            command, privileges = match.group(1), match.group(2)
            database = match.group(3)[1:-1].replace("``", "`") if match.group(3) != "*" else "*"
            if not any(p.strip().upper() in ("SELECT", "ALL", "ALL PRIVILEGES") for p in privileges.split(",")):
                continue
            if command == "GRANT" and database == "*":
                reads_all = True
            elif command == "REVOKE" and database not in system:
                return False  # a partial revoke hides a schema
        return reads_all

    def _store_columns(self, session: GcSession) -> list[tuple[str, str, str, str | None, str]]:
        """
        ``(schema, table, column, comment, sql_type)`` of every column that records a codec type.

        Hidden (``_``-prefixed) columns are included. One catalog query covers
        every schema read by the scan.
        """
        names = self.reference_schemas
        if session.backend == "postgresql":
            sql = (
                "SELECT n.nspname, c.relname, a.attname, col_description(c.oid, a.attnum), "
                "format_type(a.atttypid, a.atttypmod) "
                "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped "
                "AND col_description(c.oid, a.attnum) LIKE ':<%%'"
            )
            column = "n.nspname"
        else:
            sql = (
                "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, COLUMN_COMMENT, DATA_TYPE FROM information_schema.COLUMNS "
                "WHERE COLUMN_COMMENT LIKE ':<%%'"
            )
            column = "TABLE_SCHEMA"
        if names is not None:
            if not names:
                return []
            sql += f" AND {column} IN ({', '.join(['%s'] * len(names))})"
            args = tuple(names)
        else:
            system = _SYSTEM_SCHEMAS.get(session.backend, ())
            sql += f" AND {column} NOT IN ({', '.join(['%s'] * len(system))})"
            args = tuple(system)
        sql += " ORDER BY 1, 2, 3"
        return [tuple(row) for row in session.query(sql, args).fetchall()]

    def _column_values(self, session: GcSession, database: str, table: str, column: str) -> Iterable:
        """The raw stored values of one column, NULLs left out."""
        q = session.adapter.quote_identifier
        cursor = session.query(f"SELECT {q(column)} FROM {q(database)}.{q(table)} WHERE {q(column)} IS NOT NULL")
        while True:
            rows = cursor.fetchmany(_FETCH_BATCH)
            if not rows:
                return
            for row in rows:
                yield row[0]

    def _reference_matches(self, ref_store: str | None, cache: dict) -> bool:
        """
        True if a reference's store resolves to this collector's store location.

        A reference with no store name covers its path in every store. A store
        name that is not configured is a scan error, recorded once per name.
        """
        if not ref_store:
            return True
        if ref_store not in cache:
            try:
                cache[ref_store] = store_location(self.config.get_store_spec(ref_store)) == self._location
            except Exception as err:
                cache[ref_store] = False
                self._scan_errors.append(f"references(store {ref_store!r}): {err}")
        return cache[ref_store]

    def _scan(self, session: GcSession, verbose: bool = False) -> dict[str, set[str]]:
        """
        Read every store-backed column of the scanned schemas in one snapshot.

        Runs in a read-only ``REPEATABLE READ`` transaction (on MySQL, with a
        consistent snapshot) and ends it. Returns the referenced paths in this
        collector's store by kind; failures are appended to the scan errors.
        """
        refs = {"hash": set(), "schema": set(), "filepath": set()}
        try:
            if self._is_replica(session):
                self._scan_errors.append(
                    "references: the connection reaches a server that does not accept writes (a replica); "
                    "connect the collector to the primary server."
                )
                return refs
        except Exception as err:
            self._scan_errors.append(f"references: {err}")
            return refs

        if session.backend == "mysql":
            try:
                reads_all = self._reads_every_schema(session)
            except Exception as err:
                self._scan_errors.append(f"references: {err}")
                return refs
            if not reads_all:
                self._scan_errors.append(
                    "references: the reference scan cannot read every schema on the server, "
                    "so it could miss references; files are kept."
                )
                return refs

        pg = session.backend == "postgresql"
        try:
            if pg:
                session.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            else:
                session.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                session.query("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
        except Exception as err:
            self._scan_errors.append(f"references: {err}")
            return refs

        store_cache: dict = {}
        try:
            try:
                columns = self._store_columns(session)
            except Exception as err:
                logger.warning(f"Error listing store-backed columns: {err}")
                self._scan_errors.append(f"references: {err}")
                columns = []
            if self.reference_schemas:
                found = {c[0] for c in columns}
                for name in self.reference_schemas:
                    try:
                        exists = session.query(session.adapter.schema_exists_sql(name)).fetchone()
                    except Exception as err:
                        exists = None
                        logger.debug(f"{err}")
                    if name not in found and not exists:
                        self._scan_errors.append(f"references({name}): the schema does not exist")
            for row in columns:
                database, table, column, comment = row[:4]
                sql_type = row[4] if len(row) > 4 else None
                attr = _column_attribute(column, comment)
                if attr is None:
                    continue
                kinds = _column_kinds(attr, sql_type)
                if not kinds:
                    continue
                if verbose:
                    logger.info(f"Scanning {database}.{table}.{column}")
                where = f"{database}.{table}.{column}"
                if pg:
                    session.query("SAVEPOINT dj_gc_scan")
                try:
                    for value in self._column_values(session, database, table, column):
                        for path, ref_store in attr.codec.referenced_paths(value):
                            if self._reference_matches(ref_store, store_cache):
                                for kind in kinds:
                                    refs[kind].add(path)
                    if pg:
                        session.query("RELEASE SAVEPOINT dj_gc_scan")
                except Exception as err:
                    logger.warning(f"Error scanning {where}: {err}")
                    self._scan_errors.append(f"references({where}): {err}")
                    if pg and not session.lost:
                        session.query("ROLLBACK TO SAVEPOINT dj_gc_scan")
        finally:
            if not session.lost:
                try:
                    session.query("COMMIT")
                except Exception as err:
                    self._scan_errors.append(f"references: {err}")
        return refs

    # ------------------------------------------------------------------ #
    # Store listings
    # ------------------------------------------------------------------ #
    def _size(self, file_path: str) -> int:
        fs = self.backend.fs
        if callable(getattr(fs, "size", None)):
            return int(fs.size(file_path))
        return int(fs.info(file_path)["size"])

    def _walk(self, section: str, label: str, keep: Callable[[str], bool], temp_files: dict | None) -> dict[str, int]:
        full_root = self.backend._full_path("")
        stored: dict[str, int] = {}
        try:
            for root, _dirs, files in gc_lock.walk_strict(self.backend.fs, self.backend._full_path(section)):
                for filename in files:
                    file_path = f"{root}/{filename}"
                    relative_path = file_path[len(full_root) :].lstrip("/")
                    if _TEMP_FILE.match(filename):
                        if temp_files is not None:
                            temp_files[relative_path] = file_path
                        continue
                    if not keep(filename):
                        continue
                    try:
                        stored[relative_path] = self._size(file_path)
                    except Exception as e:
                        logger.warning(f"Could not size {file_path}: {e}")
                        self._scan_errors.append(f"{label}: could not size {relative_path}: {e}")
                        stored[relative_path] = 0
        except FileNotFoundError:
            pass  # the section does not exist yet
        except Exception as e:
            logger.warning(f"Error listing {section}: {e}")
            self._scan_errors.append(f"{label}: {e}")
        return stored

    def list_hash_paths(self, schema_name: str, _temp_files: dict | None = None) -> dict[str, int]:
        """
        List one schema's hash-addressed files: ``{hash_prefix}/{schema}/...``.

        Only names of 26 lowercase Base32 characters are listed, and only under
        the currently configured prefix. Returns a dict mapping each file's
        relative store path to its size.
        """
        hp = self._hash_prefix
        section = f"{hp}/{schema_name}/" if hp else f"{schema_name}/"
        return self._walk(section, f"list_hash_paths({schema_name})", lambda name: bool(_BASE32_HASH.match(name)), _temp_files)

    def list_schema_paths(self, schema_name: str, _temp_files: dict | None = None) -> dict[str, int]:
        """
        List one schema's schema-addressed files: ``{schema_prefix}/{schema}/...``.

        Every file is listed, ``.manifest.json`` sidecars included; hidden
        temporary files of interrupted local writes are not. Objects under a
        partition pattern lie outside this section and are not listed. Returns
        a dict mapping each file's relative store path to its size.
        """
        sp = self._schema_prefix
        rel = f"{sp}/{schema_name}" if sp else schema_name
        return self._walk(rel, f"list_schema_paths({schema_name})", lambda name: True, _temp_files)

    @staticmethod
    def _has_legacy_tracking_tables(schema: "Schema") -> bool:
        """Return True if the schema has DataJoint 0.14 ``~external_<store>`` tracking tables."""
        if schema.connection.adapter.backend != "mysql":
            return False  # DataJoint 0.14 ran on MySQL only
        return bool(
            schema.connection.query(
                "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME LIKE %s",
                args=(schema.database, "~external\\_%"),
            ).fetchone()[0]
        )

    def _object_root(self, path: str) -> str:
        """
        The unit a schema-section file belongs to: its object root.

        The root is the first path component below the primary-key
        (``attr=value``) folders; a ``.manifest.json`` belongs to the root it
        names. Writers use the same rule (``gc_lock.object_root``).
        """
        return gc_lock.object_root(path, self._schema_prefix)

    def _survey(self, session: GcSession, verbose: bool) -> _Survey:
        """Scan references, then list the store and group its files into units."""
        refs = self._scan(session, verbose)
        survey = _Survey(hash_refs=refs["hash"], schema_refs=refs["schema"], filepath_refs=refs["filepath"])
        root_level = not self._schema_prefix
        for schema in self.schemas:
            db = schema.database
            if "=" in db:
                # A section whose schema name contains "=" cannot be told apart from
                # a partition folder (attr=value), so writes clear no label there.
                if not gc_lock.section_holds_partitions(self._spec, hash_section=True):
                    survey.hash_stored.update(self.list_hash_paths(db, survey.temp_files))
                logger.warning(
                    f"Not listing the schema-addressed files of {db} in store {self.store or 'default'}: "
                    "a schema name that contains '=' cannot be told apart from a partition folder."
                )
                survey.skipped_schemas.append(db)
                continue
            survey.hash_stored.update(self.list_hash_paths(db, survey.temp_files))
            if root_level and self._has_legacy_tracking_tables(schema):
                logger.warning(
                    f"Not listing {db}/ in store {self.store or 'default'}: the schema has "
                    f"DataJoint 0.14 tracking tables (~external_*), and its 0.14 files share this folder."
                )
                survey.skipped_schemas.append(db)
                continue
            listed = self.list_schema_paths(db, survey.temp_files)
            if root_level:
                listed = {p: s for p, s in listed.items() if not _kept_in_root_level_layout(p)}
            survey.schema_stored.update(listed)

        for path, size in survey.hash_stored.items():
            schema = path.split("/")[len([p for p in self._hash_prefix.split("/") if p])]
            survey.units[path] = {"schema": schema, "kind": "hash", "files": [path], "sizes": {path: size}, "size": size}
            if path not in survey.hash_refs:
                survey.orphans.add(path)

        covering = self._schema_covering(survey)
        schema_pos = len([p for p in self._schema_prefix.split("/") if p])
        for path, size in survey.schema_stored.items():
            root = self._object_root(path)
            unit = survey.units.setdefault(
                root,
                {
                    "schema": root.split("/")[schema_pos],
                    "kind": "schema",
                    "files": [],
                    "sizes": {},
                    "size": 0,
                    "covered": False,
                },
            )
            unit["files"].append(path)
            unit["sizes"][path] = size
            unit["size"] += size
            if _is_covered(path, covering):
                unit["covered"] = True
        for root, unit in survey.units.items():
            if unit["kind"] == "schema" and not unit.pop("covered"):
                survey.orphans.add(root)
        return survey

    def _schema_covering(self, survey: _Survey) -> set[str]:
        if not self._schema_prefix:
            # The schema section is {schema}/, where DataJoint 0.14 stored its
            # files and where <filepath@> files may lie. Hash and filepath
            # references count too.
            return _normalized(survey.schema_refs | survey.hash_refs | survey.filepath_refs)
        return survey.schema_refs

    def _unit_referenced(self, path: str, survey: _Survey, sorted_covering: list[str]) -> bool:
        """True if a reference covers any file of the unit at ``path``."""
        unit = survey.units.get(path)
        is_hash = unit["kind"] == "hash" if unit is not None else self._is_hash_path(path)
        if is_hash:
            return path in survey.hash_refs
        covering = self._schema_covering(survey)
        if unit is not None:
            return any(_is_covered(f, covering) for f in unit["files"]) or _has_reference_under(path, sorted_covering)
        return _is_covered(path, covering) or _has_reference_under(path, sorted_covering)

    def _is_hash_path(self, path: str) -> bool:
        """True if a unit path lies in the hash section, also with an empty ``hash_prefix``."""
        return gc_lock.is_hash_path(path, self._spec)

    def _section_refs(self, refs: set[str]) -> set[str]:
        """References that lie in the sections of this collector's schemas."""
        names = set(self._schema_names)
        return {p for p in refs if gc_lock.unit_schema(p, self._spec) in names}

    # ------------------------------------------------------------------ #
    # Labels
    # ------------------------------------------------------------------ #
    def _labels(self, query: Callable, database: str) -> list[tuple[str, str, int, bool, int]]:
        """``(path_hash, path, marked_at, claimed, size)`` of every label of a schema; none without ``~gc_mark``."""
        from .errors import MissingTableError

        adapter = self.connection.adapter
        q = adapter.quote_identifier
        sql = (
            f"SELECT {q('path_hash')}, {q('path')}, {q('marked_at')}, {q('claimed')}, {q('size')} "
            f"FROM {gc_mark_table_name(adapter, database)}"
        )
        try:
            rows = query(sql).fetchall()
        except MissingTableError:
            return []
        return [(r[0], r[1], int(r[2]), bool(r[3]), int(r[4] or 0)) for r in rows]

    def _gc_mark_exists(self, database: str) -> bool:
        adapter = self.connection.adapter
        sql = adapter.list_tables_sql(database, pattern=gc_lock.GC_MARK_TABLE)
        return bool(self.connection.query(sql).fetchall())

    def _status(self, query: Callable, grace: int) -> dict[str, Any]:
        per_schema = []
        for db in self._schema_names:
            labels = self._labels(query, db)
            # Claimed labels are left out of the next purge time: the claimed
            # label of an object root with no files left is kept indefinitely.
            marks = [m for _, _, m, c, _ in labels if not c]
            per_schema.append(
                {
                    "schema": db,
                    "pending": len(labels),
                    "pending_bytes": sum(s for *_, s in labels),
                    "claimed": sum(1 for _, _, _, c, _ in labels if c),
                    "oldest_mark": min(marks) if marks else None,
                }
            )
        marks = [s["oldest_mark"] for s in per_schema if s["oldest_mark"] is not None]
        oldest = min(marks) if marks else None
        return {
            "pending": sum(s["pending"] for s in per_schema),
            "pending_bytes": sum(s["pending_bytes"] for s in per_schema),
            "claimed": sum(s["claimed"] for s in per_schema),
            "oldest_mark": oldest,
            "next_purge_at": None if oldest is None else oldest + grace,
            "schemas": per_schema,
        }

    def status(self) -> dict[str, Any]:
        """
        Report the labels of this collector's schemas without scanning references.

        Returns
        -------
        dict
            ``pending`` (labels), ``pending_bytes``, ``claimed`` (interrupted
            deletions), ``oldest_mark`` and ``next_purge_at`` (of unclaimed labels; database clock,
            seconds since the Unix epoch; None without labels), and
            ``schemas``, the same figures per schema.
        """
        return self._status(lambda sql: self.connection.query(sql), self.config.gc.grace_seconds)

    def _insert_label(self, session: GcSession, database: str, path: str, size: int) -> bool:
        adapter = session.adapter
        q = adapter.quote_identifier
        table = gc_mark_table_name(adapter, database)
        cols = ", ".join(q(c) for c in ("path_hash", "path", "marked_at", "claimed", "size"))
        if session.backend == "postgresql":
            sql = (
                f"INSERT INTO {table} ({cols}) VALUES "
                f"(%s, %s, FLOOR(EXTRACT(EPOCH FROM clock_timestamp()))::bigint, FALSE, %s) "
                f"ON CONFLICT ({q('path_hash')}) DO NOTHING"
            )
        else:
            sql = f"INSERT IGNORE INTO {table} ({cols}) VALUES (%s, %s, UNIX_TIMESTAMP(), FALSE, %s)"
        return session.query(sql, (path_hash(path), path, int(size))).rowcount == 1

    def _claim_label(self, session: GcSession, database: str, digest: str) -> bool:
        """Claim an unclaimed label; False if there was none to claim (a purge of another store removed it)."""
        q = session.adapter.quote_identifier
        table = gc_mark_table_name(session.adapter, database)
        sql = f"UPDATE {table} SET {q('claimed')} = TRUE WHERE {q('path_hash')} = %s AND {q('claimed')} = FALSE"
        return session.query(sql, (digest,)).rowcount == 1

    def _unclaim_label(self, session: GcSession, database: str, digest: str) -> None:
        q = session.adapter.quote_identifier
        table = gc_mark_table_name(session.adapter, database)
        session.query(f"UPDATE {table} SET {q('claimed')} = FALSE WHERE {q('path_hash')} = %s", (digest,))

    def _delete_unclaimed_label(self, session: GcSession, database: str, digest: str) -> int:
        q = session.adapter.quote_identifier
        table = gc_mark_table_name(session.adapter, database)
        sql = f"DELETE FROM {table} WHERE {q('path_hash')} = %s AND {q('claimed')} = FALSE"
        return session.query(sql, (digest,)).rowcount

    @staticmethod
    def _holds_lock(session: GcSession, digest: str) -> bool:
        """Check, with one statement, that the session still holds a unit lock; fails if the session is gone."""
        if session.backend == "mysql":
            row = session.query("SELECT IS_USED_LOCK(%s) = CONNECTION_ID()", (gc_lock.mysql_lock_name(digest),)).fetchone()
            return bool(row and row[0])
        key = gc_lock.pg_lock_key(digest)
        unsigned = key & 0xFFFFFFFFFFFFFFFF
        hi, lo = unsigned >> 32, unsigned & 0xFFFFFFFF
        row = session.query(
            "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid() "
            "AND granted AND classid::bigint = %s AND objid::bigint = %s AND objsubid = 1",
            (hi, lo),
        ).fetchone()
        return bool(row and row[0])

    # ------------------------------------------------------------------ #
    # Reports
    # ------------------------------------------------------------------ #
    def _survey_report(self, survey: _Survey) -> dict[str, Any]:
        orphaned_hash = sorted(p for p in survey.orphans if survey.units[p]["kind"] == "hash")
        orphaned_schema = sorted(
            f for p in survey.orphans if survey.units[p]["kind"] == "schema" for f in survey.units[p]["files"]
        )
        hash_refs = self._section_refs(survey.hash_refs)
        schema_refs = self._section_refs(survey.schema_refs)
        return {
            "hash_paths_referenced": len(hash_refs),
            "hash_paths_stored": len(survey.hash_stored),
            "hash_paths_orphaned": len(orphaned_hash),
            "hash_paths_orphaned_bytes": sum(survey.hash_stored.get(h, 0) for h in orphaned_hash),
            "orphaned_hash_paths": orphaned_hash,
            "schema_paths_referenced": len(schema_refs),
            "schema_paths_stored": len(survey.schema_stored),
            "schema_paths_orphaned": len(orphaned_schema),
            "schema_paths_orphaned_bytes": sum(survey.schema_stored.get(p, 0) for p in orphaned_schema),
            "orphaned_schema_paths": orphaned_schema,
            "scan_errors": list(self._scan_errors),
            "skipped_schemas": list(survey.skipped_schemas),
        }

    @staticmethod
    def _empty_deletion() -> dict[str, Any]:
        return {
            "hash_paths_deleted": 0,
            "schema_paths_deleted": 0,
            "deleted": 0,
            "bytes_freed": 0,
            "errors": 0,
            "delete_errors": [],
            "unmarked": 0,
            "skipped_locked": 0,
            "missing": 0,
        }

    def _refuse_on_scan_errors(self, phase: str) -> None:
        if self._scan_errors:
            raise DataJointError(
                f"Refusing to {phase}: {len(self._scan_errors)} scan error(s); an incomplete scan "
                f"could treat referenced files as unreferenced. Errors: {self._scan_errors}"
            )

    # ------------------------------------------------------------------ #
    # Mark
    # ------------------------------------------------------------------ #
    def mark(self, dry_run: bool = True, verbose: bool = False) -> dict[str, Any]:
        """
        Label the unreferenced units of this collector's schemas, and delete old temporary files.

        Deletes no unit. Each label is inserted under the unit's lock, taken
        without waiting (a unit whose lock is held is skipped and counted in
        ``skipped_locked``); a unit that is already labeled keeps its
        ``marked_at``. A hidden temporary file of an interrupted local write
        is deleted once it is older than ``gc.grace_seconds``.

        Parameters
        ----------
        dry_run : bool
            If True (default), scan and report what would be labeled, changing nothing.
        verbose : bool
            If True, log each unit labeled.

        Returns
        -------
        dict
            The 2.3 report keys (orphans found by the scan, ``scan_errors``,
            ``skipped_schemas``), plus ``marked``, ``marked_bytes`` (units
            newly labeled, or that would be), ``temp_files_removed``,
            ``skipped_locked``, ``errors`` and ``dry_run``.

        Raises
        ------
        DataJointError
            If the connection has a transaction open, or, with
            ``dry_run=False``, if the scan recorded errors.
        """
        self._require_lockable("mark")
        self._scan_errors = []
        with self._run_session() as session:
            survey = self._survey(session, verbose)
            if not dry_run:
                self._refuse_on_scan_errors("mark")
                self._set_idle_limit(session)
            return self._mark(session, survey, dry_run, verbose)

    def _mark(self, session: GcSession, survey: _Survey, dry_run: bool, verbose: bool) -> dict[str, Any]:
        report = self._survey_report(survey)
        report.update(marked=0, marked_bytes=0, temp_files_removed=0, skipped_locked=0, errors=0, dry_run=dry_run)
        now = self._db_now(session)
        report["temp_files_removed"] = self._remove_temp_files(survey, now, dry_run, report)

        existing: dict[str, set[str]] = {}
        for db in self._schema_names:
            existing[db] = {r[0] for r in self._labels(session.query, db)}
        created: set[str] = set()
        for path in sorted(survey.orphans):
            unit = survey.units[path]
            db = unit["schema"]
            digest = path_hash(path)
            if dry_run:
                if digest not in existing.get(db, set()):
                    report["marked"] += 1
                    report["marked_bytes"] += unit["size"]
                continue
            if db not in created:
                ensure_gc_mark_table(self.connection, db)
                created.add(db)
            if not acquire_lock(session, digest, 0):
                report["skipped_locked"] += 1
                continue
            try:
                self._hook("mark_locked", path=path)
                if self._insert_label(session, db, path, unit["size"]):
                    report["marked"] += 1
                    report["marked_bytes"] += unit["size"]
                    if verbose:
                        logger.info(f"Labeled {path} ({unit['size']} bytes)")
            finally:
                if not session.lost:
                    release_lock(session, digest)
        return report

    def _remove_temp_files(self, survey: _Survey, now: int, dry_run: bool, report: dict) -> int:
        """Delete hidden temporary files older than the grace period; without ``modified``, keep them."""
        fs = self.backend.fs
        if not survey.temp_files or not callable(getattr(fs, "modified", None)):
            return 0
        cutoff = now - self.config.gc.grace_seconds
        removed = 0
        for rel, full in sorted(survey.temp_files.items()):
            try:
                modified = fs.modified(full).timestamp()
            except Exception as err:
                logger.debug(f"Could not read the modification time of {rel}: {err}")
                continue
            if modified >= cutoff:
                continue  # may belong to a write still running
            if dry_run:
                removed += 1
                continue
            try:
                fs.rm_file(full)
                removed += 1
            except FileNotFoundError:
                pass
            except Exception as err:
                report["errors"] += 1
                logger.warning(f"Failed to delete temporary file {rel}: {err}")
        return removed

    # ------------------------------------------------------------------ #
    # Purge
    # ------------------------------------------------------------------ #
    def purge(self, dry_run: bool = True, verbose: bool = False, *, grace_seconds: int | None = None) -> dict[str, Any]:
        """
        Remove the labels of referenced units, and delete expired unreferenced ones.

        Reads the database clock, scans references in a snapshot that starts
        after it, then, with each statement committed at once: deletes the
        unclaimed label of every referenced unit, and for each unreferenced
        unit of this store whose label is at least ``grace_seconds`` old, takes
        the unit lock without waiting, checks the label again, claims it, and
        deletes the unit's files (a folder's manifest last), checking the lock
        before each delete call. Then deletes the label and releases the lock.
        A delete call that does not end within the settle time is reported as
        an error once it ends; the lock is held until then, and the label stays
        claimed.

        Parameters
        ----------
        dry_run : bool
            If True (default), scan and report, changing nothing.
        verbose : bool
            If True, log each unit deleted.
        grace_seconds : int, optional
            Minimum age of a label. None uses ``gc.grace_seconds``; 0 warns.

        Returns
        -------
        dict
            The 2.3 report keys, with ``deleted``, ``bytes_freed``,
            ``hash_paths_deleted`` and ``schema_paths_deleted`` counting purged
            files; plus ``unmarked``, ``skipped_locked``, ``missing`` (expired
            labels of units with no file in this store: each is removed unless
            another configured store holds the unit; a claimed one of a hash
            file after the settle time, and a claimed one of an object root is kept),
            ``delete_errors``, ``pending``, ``pending_bytes``,
            ``claimed``, ``oldest_mark`` and ``next_purge_at`` (the labels
            after the run).

        Raises
        ------
        DataJointError
            If the connection has a transaction open; with ``dry_run=False``,
            if the scan recorded errors, or if the collector's session lost a
            unit lock while deleting (the run stops).
        """
        self._require_lockable("purge")
        grace = self._grace(grace_seconds)
        self._scan_errors = []
        with self._run_session() as session:
            now = self._db_now(session)
            survey = self._survey(session, verbose)
            if not dry_run:
                self._refuse_on_scan_errors("purge")
                self._set_idle_limit(session)
            return self._purge(session, survey, now, grace, dry_run, verbose)

    def _purge(
        self, session: GcSession, survey: _Survey, now: int, grace: int, dry_run: bool, verbose: bool
    ) -> dict[str, Any]:
        report = self._survey_report(survey)
        report.update(self._empty_deletion())
        report["dry_run"] = dry_run
        self._hook("after_scan")
        sorted_covering = sorted(self._schema_covering(survey))
        cutoff = now - grace
        for db in self._schema_names:
            for digest, path, marked_at, claimed, size in self._labels(session.query, db):
                if self._unit_referenced(path, survey, sorted_covering):
                    if not claimed:
                        if dry_run:
                            report["unmarked"] += 1
                        else:
                            report["unmarked"] += self._delete_unclaimed_label(session, db, digest)
                    continue
                if marked_at > cutoff:
                    continue
                unit = survey.units.get(path)
                if unit is None:
                    # No file of the unit is in this store: a purge that stopped
                    # after its last delete, or a label that another store's
                    # mark set (labels carry no store).
                    report["missing"] += 1
                    if not dry_run:
                        self._purge_missing(session, db, path, cutoff, report)
                    continue
                if dry_run:
                    continue
                self._purge_unit(session, db, path, unit, cutoff, report, verbose)
        report.update({k: v for k, v in self._status(session.query, grace).items() if k != "schemas"})
        return report

    def _purge_unit(
        self, session: GcSession, db: str, path: str, unit: dict, cutoff: int, report: dict, verbose: bool
    ) -> None:
        digest = path_hash(path)
        self._hook("before_lock", path=path)
        if not acquire_lock(session, digest, 0):
            report["skipped_locked"] += 1
            return
        try:
            label = read_label(session, db, digest)
            if label is None or label["marked_at"] > cutoff:
                return  # a write cleared it after the scan
            if label["claimed"]:
                logger.info(
                    f"{path} was claimed by an interrupted deletion; waiting {gc_lock.SETTLE_SECONDS} s before finishing it."
                )
                time.sleep(gc_lock.SETTLE_SECONDS)
            elif not self._claim_label(session, db, digest):
                # A purge of another store that references the unit removed the
                # label after the re-read; deleting with no claim recorded would
                # leave a later write no sign of a delete still in flight.
                logger.info(f"The label of {path} was removed by another run; leaving the unit.")
                return
            self._hook("holding_lock", path=path)
            files = sorted(unit["files"], key=lambda f: (f.endswith(_MANIFEST), f))
            for rel in files:
                if not self._holds_lock(session, digest):
                    raise _LockLost(f"The garbage collection session no longer holds the lock of {path}.")
                deadline = time.monotonic() + gc_lock.SETTLE_SECONDS
                self._hook("before_delete", path=rel)
                size = unit["sizes"].get(rel, 0)
                try:
                    self._delete_file(rel, deadline, session)
                except _LockLost:
                    raise
                except Exception as err:
                    report["errors"] += 1
                    report["delete_errors"].append(f"{rel}: {err}")
                    whole = unit["kind"] == "hash" or not label["claimed"]  # no earlier purge deleted part of it
                    if isinstance(err, PermissionError) and len(files) == 1 and whole:
                        # The store refused the unit's only delete call, which has ended: no delete is in
                        # flight, so later purges and writes need not wait the settle time for it. The last
                        # file of a folder that an earlier purge partly deleted keeps the claim, which
                        # refuses a metadata insert of that folder.
                        self._unclaim_label(session, db, digest)
                        logger.warning(f"The store refused to delete {rel}: {err}; the next run retries it.")
                    else:
                        logger.warning(f"Failed to delete {rel}: {err}; its label stays claimed and the next run retries it.")
                    return
                report["deleted"] += 1
                report["bytes_freed"] += size
                report["hash_paths_deleted" if unit["kind"] == "hash" else "schema_paths_deleted"] += 1
                if verbose:
                    logger.info(f"Deleted: {rel} ({size} bytes)")
            self._hook("files_deleted", path=path)
            delete_label(session, db, digest)
        except _LockLost:
            raise
        except Exception as err:
            if session.lost:
                raise _LockLost(f"The garbage collection session was lost while deleting {path}: {err}") from err
            raise
        finally:
            if not session.lost:
                release_lock(session, digest)
            self._hook("after_release", path=path)

    def _delete_file(self, rel: str, deadline: float, session: GcSession | None = None) -> None:
        """
        Delete one file, giving up at ``deadline``; a file already missing counts as deleted.

        A call still running at the deadline raises ``TimeoutError``, but only
        once the call has ended: until then the unit lock stays held (the
        session kept alive), so that the delete cannot land after a writer has
        taken the lock, waited the settle time and found the file.
        """
        full = self.backend._full_path(rel)
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            future = executor.submit(self.backend.fs.rm_file, full)
            done, _ = concurrent.futures.wait([future], timeout=max(0.0, deadline - time.monotonic()))
            if not done:
                logger.warning(
                    f"The delete call for {rel} did not end within the settle time ({gc_lock.SETTLE_SECONDS} s); "
                    "holding the unit lock until it ends."
                )
                self._wait_holding_lock(future, session)
                raise TimeoutError(f"the delete call did not end within the settle time ({gc_lock.SETTLE_SECONDS} s)")
            try:
                future.result()
            except FileNotFoundError:
                pass
        finally:
            executor.shutdown(wait=False)

    def _wait_holding_lock(self, future: concurrent.futures.Future, session: GcSession | None) -> None:
        """Wait for a delete call to end, keeping the collector's session (and its locks) alive meanwhile."""
        interval = max(0.05, min(gc_lock.SETTLE_SECONDS, self._idle_limit()) / 4)
        while not concurrent.futures.wait([future], timeout=interval)[0]:
            if session is None:
                continue
            try:
                session.query("SELECT 1").fetchall()
            except Exception as err:
                raise _LockLost(f"The garbage collection session was lost while a delete call was running: {err}") from err

    def _purge_missing(self, session: GcSession, db: str, path: str, cutoff: int, report: dict) -> None:
        """
        Remove the expired, unreferenced label of a unit that has no file in this store.

        The label stays if another configured store, at another location, whose
        prefixes give the path to this schema, holds the unit: it is that
        store's label, and its own purge acts on it. Otherwise an unclaimed
        label is removed under the lock, and so is a claimed label of a
        hash-addressed file, after the settle time (a later write of the same
        contents uploads the file again). A claimed label of an object root
        stays: a purge of a store this collector cannot see may have deleted
        part of the folder there, and the label keeps a metadata insert of the
        root from referencing it.
        """
        digest = path_hash(path)
        if not acquire_lock(session, digest, 0):
            report["skipped_locked"] += 1
            return
        try:
            label = read_label(session, db, digest)
            if label is None or label["marked_at"] > cutoff:
                return
            holder = self._other_store_holding(path, db)
            if holder is not None:
                logger.info(f"Leaving the label of {path}: store {holder!r} holds the unit, and its purge acts on it.")
                return
            if label["claimed"]:
                if not self._is_hash_path(path):
                    logger.warning(
                        f"Keeping the claimed label of {path}: a deletion of this object root was interrupted, "
                        "and no configured store holds its files. A metadata insert of this path raises."
                    )
                    return
                time.sleep(gc_lock.SETTLE_SECONDS)
            delete_label(session, db, digest)
        finally:
            if not session.lost:
                release_lock(session, digest)

    def _other_store_holding(self, path: str, db: str) -> str | None:
        """
        The name of another configured store that may hold the unit at ``path``, or None.

        A store that cannot be checked counts as holding it.
        """
        stores = getattr(self.config, "stores", None)
        for name, spec in sorted(stores.items() if isinstance(stores, dict) else []):
            if not isinstance(spec, dict):
                continue  # the default-store entries name other stores
            try:
                full_spec = self.config.get_store_spec(name)
                if store_location(full_spec) == self._location or gc_lock.unit_schema(path, full_spec) != db:
                    continue
                if gc_lock._unit_present(get_store_backend(name, config=self.config), path):
                    return name
            except Exception as err:
                logger.warning(f"Could not check store {name!r} for {path}: {err}")
                return name
        return None

    # ------------------------------------------------------------------ #
    # Restore
    # ------------------------------------------------------------------ #
    def restore(
        self,
        dry_run: bool = True,
        verbose: bool = False,
        *,
        schemas: Iterable | None = None,
        paths: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        """
        Clear labels, to undo a mark run that labeled the wrong files.

        Clears every label of this collector's schemas, or only those of the
        ``schemas`` or unit ``paths`` given. Each label is cleared under the
        unit lock, waiting up to three times the settle time. A claimed label
        of a hash-addressed file is cleared after waiting the settle time; a
        claimed label of an object root is left in place, counted in
        ``claimed``; the next purge deletes any of its files left. A schema without
        ``~gc_mark`` has no labels; the table is not created.

        Parameters
        ----------
        dry_run : bool
            If True (default), count the labels that would be cleared.
        verbose : bool
            If True, log each label cleared and each claimed object root left.
        schemas : list, optional
            A subset of the collector's schemas (objects or names).
        paths : list of str, optional
            Unit paths, as ``mark(verbose=True)`` logs them.

        Returns
        -------
        dict
            ``restored``, ``restored_bytes``, ``claimed``, ``errors``, ``dry_run``.

        Raises
        ------
        DataJointError
            If the connection has a transaction open, or a schema or path lies
            outside the collector's schemas.
        """
        self._require_lockable("restore")
        names = self._schema_names
        selected = list(names)
        if schemas is not None:
            selected = [getattr(s, "database", s) for s in schemas]
            outside = [s for s in selected if s not in names]
            if outside:
                raise DataJointError(f"restore(): schemas {outside} are not among the collector's schemas {names}.")
        wanted: set[str] | None = None
        if paths is not None:
            wanted = set()
            for p in paths:
                db = gc_lock.unit_schema(p, self._spec)
                if db is None or db not in names or not self._is_unit_path(p):
                    raise DataJointError(f"restore(): {p!r} is not a unit path of the collector's schemas {names}.")
                wanted.add(p)
            selected = [s for s in selected if s in {gc_lock.unit_schema(p, self._spec) for p in wanted}] or []

        report = {"restored": 0, "restored_bytes": 0, "claimed": 0, "errors": 0, "dry_run": dry_run}
        targets = []
        for db in selected:
            if not self._gc_mark_exists(db):
                continue
            for digest, path, _marked_at, claimed, size in self._labels(self.connection.query, db):
                if wanted is None or path in wanted:
                    targets.append((db, digest, path, claimed, size))
        if dry_run:
            for _db, _digest, path, claimed, size in targets:
                if claimed and not self._is_hash_path(path):
                    report["claimed"] += 1
                else:
                    report["restored"] += 1
                    report["restored_bytes"] += size
            return report

        with self._run_session() as session:
            self._set_idle_limit(session)
            for db, digest, path, _claimed, _size in targets:
                try:
                    if not acquire_lock(session, digest, 3 * gc_lock.SETTLE_SECONDS):
                        report["errors"] += 1
                        logger.warning(f"Timed out waiting for the lock of {path}; its label stays.")
                        continue
                except Exception as err:
                    report["errors"] += 1
                    logger.warning(f"Could not take the lock of {path}: {err}")
                    if session.lost:
                        break
                    continue
                try:
                    label = read_label(session, db, digest)
                    if label is None:
                        continue
                    if label["claimed"]:
                        if not self._is_hash_path(path):
                            report["claimed"] += 1
                            if verbose:
                                logger.info(
                                    f"Left the label of {path}: its deletion had started; purge deletes any files left."
                                )
                            continue
                        time.sleep(gc_lock.SETTLE_SECONDS)
                    delete_label(session, db, digest)
                    report["restored"] += 1
                    report["restored_bytes"] += int(label["size"] or 0)
                    if verbose:
                        logger.info(f"Cleared the label of {path}")
                except Exception as err:
                    report["errors"] += 1
                    logger.warning(f"Could not clear the label of {path}: {err}")
                finally:
                    if not session.lost:
                        release_lock(session, digest)
        return report

    def _is_unit_path(self, path: str) -> bool:
        if self._is_hash_path(path):
            return True
        if path.endswith(_MANIFEST):
            return False
        sp = [p for p in self._schema_prefix.split("/") if p]
        parts = [p for p in path.strip("/").split("/") if p]
        if parts[: len(sp)] != sp or len(parts) < len(sp) + 3:
            return False
        return self._object_root(path) == path

    # ------------------------------------------------------------------ #
    # Collect
    # ------------------------------------------------------------------ #
    def collect(self, dry_run: bool = True, verbose: bool = False, *, grace_seconds: int | None = None) -> dict[str, Any]:
        """
        Report, or with ``dry_run=False`` run :meth:`mark` and then :meth:`purge`.

        ``dry_run=True`` (the default) runs one scan and reports what mark and
        purge would do, changing nothing. With ``dry_run=False``, a unit
        labeled by this run is not deleted by it unless ``grace_seconds`` is 0:
        it is deleted by the first run after its label is older than the grace
        period, if nothing references it then.

        Returns
        -------
        dict
            The keys of :meth:`mark` and :meth:`purge`. The orphan figures are
            those of the mark scan; ``errors`` counts both phases.

        Raises
        ------
        DataJointError
            As :meth:`mark` and :meth:`purge`.
        """
        if not dry_run:
            grace = self._grace(grace_seconds)
            marked = self.mark(dry_run=False, verbose=verbose)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                purged = self.purge(dry_run=False, verbose=verbose, grace_seconds=grace)
            report = dict(purged)
            for key in self._survey_report_keys():
                report[key] = marked[key]
            for key in ("marked", "marked_bytes", "temp_files_removed"):
                report[key] = marked[key]
            report["errors"] = marked["errors"] + purged["errors"]
            report["skipped_locked"] = marked["skipped_locked"] + purged["skipped_locked"]
            return report

        grace = self._grace(grace_seconds)
        self._scan_errors = []
        with self._run_session() as session:
            now = self._db_now(session)
            survey = self._survey(session, verbose)
            marked = self._mark(session, survey, True, verbose)
            purged = self._purge(session, survey, now, grace, True, verbose)
        report = dict(purged)
        for key in ("marked", "marked_bytes", "temp_files_removed"):
            report[key] = marked[key]
        report["errors"] = marked["errors"] + purged["errors"]
        return report

    @staticmethod
    def _survey_report_keys() -> tuple[str, ...]:
        return (
            "hash_paths_referenced",
            "hash_paths_stored",
            "hash_paths_orphaned",
            "hash_paths_orphaned_bytes",
            "orphaned_hash_paths",
            "schema_paths_referenced",
            "schema_paths_stored",
            "schema_paths_orphaned",
            "schema_paths_orphaned_bytes",
            "orphaned_schema_paths",
            "scan_errors",
            "skipped_schemas",
        )

    # ------------------------------------------------------------------ #
    # Deprecated
    # ------------------------------------------------------------------ #
    def delete_schema_path(self, path: str) -> bool:
        """
        Delete a single schema-addressed object file (not a directory).

        .. deprecated:: 2.4
            Deletes a file without labeling it first, so a concurrent write
            can lose it. Use :meth:`collect` or :meth:`purge`.

        Empty parent directories are pruned best-effort. Returns True if
        deleted, False if not found.
        """
        warnings.warn(
            "delete_schema_path() is deprecated: it deletes a file without labeling it first. "
            "Use collect() or purge() instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        try:
            full_path = self.backend._full_path(path)
            if self.backend.fs.exists(full_path):
                # rm_file deletes the one path; rm may expand *, ? or [ as a pattern.
                self.backend.fs.rm_file(full_path)
                logger.debug(f"Deleted schema object: {path}")
                root = self.backend._full_path("").rstrip("/")
                parent = full_path.rsplit("/", 1)[0]
                while parent and parent != root and parent.startswith(root):
                    try:
                        if self.backend.fs.ls(parent):
                            break  # not empty
                        self.backend.fs.rmdir(parent)
                    except Exception:
                        break
                    parent = parent.rsplit("/", 1)[0]
                return True
        except Exception as e:
            logger.warning(f"Error deleting schema object {path}: {e}")
        return False


def collect_jobs_tables(*schemas: "Schema", dry_run: bool = True) -> dict[str, Any]:
    """
    Drop jobs tables (``~~name``) whose Compute (dj.Computed) or Ingest (dj.Imported) table no longer exists.

    A jobs table holds only scheduling state, which ``populate()`` rebuilds, so
    no labels are needed.

    Parameters
    ----------
    *schemas : Schema
        The schemas to inspect.
    dry_run : bool
        If True (default), report the orphaned jobs tables without dropping them.

    Returns
    -------
    dict
        ``orphaned`` (full table names), ``dropped``, ``errors`` and ``dry_run``.
    """
    report: dict[str, Any] = {"orphaned": [], "dropped": 0, "errors": 0, "dry_run": dry_run}
    for schema in schemas:
        conn = schema.connection
        adapter = conn.adapter
        db = schema.database
        names = {row[0] for row in conn.query(adapter.list_tables_sql(db)).fetchall()}
        for name in sorted(n for n in names if n.startswith("~~")):
            base = name[2:]
            if f"_{base}" in names or f"__{base}" in names:
                continue
            full_name = adapter.make_full_table_name(db, name)
            report["orphaned"].append(full_name)
            if dry_run:
                continue
            try:
                conn.query(adapter.drop_table_sql(full_name))
                report["dropped"] += 1
            except Exception as err:
                report["errors"] += 1
                logger.warning(f"Failed to drop {full_name}: {err}")
    return report
