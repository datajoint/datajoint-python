"""
Unit locks and labels shared by writers and garbage collection.

Garbage collection labels an unreferenced store unit (a hash file, or an object
root) with a row in the hidden ``~gc_mark`` table of the schema named by the
unit's path, and deletes the unit only after a grace period. A write that reuses
a unit removes its label first, under a database lock named after the unit's
path, so that a purge running at the same time cannot delete the unit after the
write found it. See the garbage collection specification for the protocol.

This module is internal. Writers reach it through ``put_hash``, the ``<object>``
codec and ``Table.insert``.
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
from typing import Any

from . import errors
from .errors import DataJointError

logger = logging.getLogger(__name__.split(".")[0])

#: The settle time, in seconds. Whoever takes the lock of a claimed unit waits
#: this long, still holding the lock, before touching the unit's files or
#: removing the claim. Writers wait up to three times this long for a unit lock.
SETTLE_SECONDS = 300

#: Name of the hidden label table in each schema.
GC_MARK_TABLE = "~gc_mark"

_MYSQL_LOCK_PREFIX = "dj_gc:"

#: Suffix of the manifest written beside a folder object, last, and deleted last.
MANIFEST_SUFFIX = ".manifest.json"

# Base32 content-hash filename: 26 lowercase alphanumeric chars.
_BASE32_HASH = re.compile(r"^[a-z2-7]{26}$")


# --------------------------------------------------------------------------- #
# Paths
# --------------------------------------------------------------------------- #
def path_hash(path: str) -> str:
    """MD5 hex digest of a unit path: the label's primary key and the lock name."""
    return hashlib.md5(path.encode("utf-8")).hexdigest()


def _after_prefix(parts: list[str], prefix: str) -> str | None:
    """The path component right after ``prefix``, or None if the path is not under it."""
    pre = [p for p in prefix.strip("/").split("/") if p]
    if not pre or parts[: len(pre)] != pre or len(parts) <= len(pre) + 1:
        return None
    return parts[len(pre)]


def unit_schema(path: str, spec: dict) -> str | None:
    """
    The schema named by a store unit path, which says where the unit's label lives.

    Parameters
    ----------
    path : str
        A hash file path (``{hash_prefix}/{schema}/...``) or an object root
        (``{schema_prefix}/{schema}/...``), relative to the store location.
    spec : dict
        The store's specification, with ``hash_prefix`` and ``schema_prefix``.

    Returns
    -------
    str or None
        The schema name, or None when the path carries no label: a path outside
        the hash and schema sections, or a schema-section path whose component
        after the prefix contains ``=``. Such a component is a partition folder
        (``attr=value``) or the name of a schema that contains ``=``; the two
        cannot be told apart, so neither is ever labeled
        (see :func:`section_holds_partitions`). In the hash section, which holds
        no partition folders, a schema name may contain ``=``.
    """
    parts = [p for p in str(path).strip("/").split("/") if p]
    hash_prefix = (spec.get("hash_prefix") or "").strip("/")
    schema_prefix = (spec.get("schema_prefix") or "").strip("/")
    schema = None
    if hash_prefix:
        schema = _after_prefix(parts, hash_prefix)
    if schema is None and schema_prefix:
        schema = _after_prefix(parts, schema_prefix)
    if schema is None and (not hash_prefix or not schema_prefix) and len(parts) > 1:
        # Root-level layout: the schema is the first component.
        if parts[0] not in (hash_prefix, schema_prefix):
            schema = parts[0]
    if schema is None:
        return None
    if "=" in schema and (not is_hash_path(path, spec) or section_holds_partitions(spec, hash_section=True)):
        return None
    return schema


def section_holds_partitions(spec: dict, *, hash_section: bool) -> bool:
    """
    True if partition folders (``attr=value``) can lie where a schema's section of the store begins.

    Objects under a ``partition_pattern`` are stored at
    ``{schema_prefix}/{attr=value}/.../{schema}/...``, so the schema section of a
    schema whose name contains ``=`` cannot be told apart from a partition
    folder. The hash section can hold them only when it shares its prefix with
    the schema section, which happens only when both prefixes are empty
    (settings reject any other overlap). Garbage collection never lists or
    labels such a section, and writes find no label to clear there.
    """
    if not hash_section:
        return True
    return (spec.get("hash_prefix") or "").strip("/") == (spec.get("schema_prefix") or "").strip("/")


def object_root(path: str, schema_prefix: str) -> str:
    """
    The object root that a schema-section path belongs to.

    The root is the first path component below the primary-key (``attr=value``)
    folders: ``{schema_prefix}/{schema}/{table}/{k=v}/.../{root}``. A
    ``.manifest.json`` belongs to the root it names, and a path inside a folder
    object belongs to the folder. A path too short to hold a root is returned
    as given, without leading or trailing slashes.
    """
    path = str(path).strip("/")
    if path.endswith(MANIFEST_SUFFIX):
        path = path[: -len(MANIFEST_SUFFIX)]
    parts = path.split("/")
    n = len([p for p in schema_prefix.split("/") if p]) + 1  # prefix + schema
    rest = parts[n:]  # [table, k=v, ..., root, ...]
    if len(rest) <= 1:
        return path
    i = 1
    while i < len(rest) and "=" in rest[i]:
        i += 1
    if i >= len(rest):
        return path
    return "/".join(parts[:n] + rest[: i + 1])


def is_hash_path(path: str, spec: dict) -> bool:
    """
    True if a unit path lies in the hash section: ``{hash_prefix}/{schema}/[folds/]{hash}``.

    With an empty ``hash_prefix`` the hash section is ``{schema}/...``; a path
    under a non-empty ``schema_prefix`` is then never a hash path.
    """
    parts = [p for p in str(path).strip("/").split("/") if p]
    if len(parts) < 2 or not _BASE32_HASH.match(parts[-1]):
        return False
    hash_prefix = [p for p in (spec.get("hash_prefix") or "").split("/") if p]
    if hash_prefix:
        return parts[: len(hash_prefix)] == hash_prefix and len(parts) > len(hash_prefix) + 1
    schema_prefix = [p for p in (spec.get("schema_prefix") or "").split("/") if p]
    return not schema_prefix or parts[: len(schema_prefix)] != schema_prefix


def unit_path(path: str, spec: dict) -> str:
    """
    The unit a referenced path belongs to: the hash file itself, or the object root.

    Labels are keyed by the unit path, so a write that references a file inside
    a folder object, or a path written with a trailing slash, clears the label
    of the unit the collector labeled.
    """
    path = str(path).strip("/")
    if is_hash_path(path, spec):
        return path
    schema_prefix = (spec.get("schema_prefix") or "").strip("/")
    if schema_prefix and not path.startswith(schema_prefix + "/"):
        return path  # outside the schema section: no object root to find
    return object_root(path, schema_prefix)


# --------------------------------------------------------------------------- #
# The label table
# --------------------------------------------------------------------------- #
def gc_mark_table_name(adapter, database: str) -> str:
    """Fully qualified, quoted name of a schema's ``~gc_mark`` table."""
    return f"{adapter.quote_identifier(database)}.{adapter.quote_identifier(GC_MARK_TABLE)}"


def ensure_gc_mark_table(connection, database: str) -> None:
    """
    Create the ``~gc_mark`` label table in the schema if it does not exist.

    Parameters
    ----------
    connection : Connection
        A DataJoint connection object.
    database : str
        The schema name.
    """
    adapter = connection.adapter
    if not adapter.connects_to_server:
        return  # an in-memory database has no labels: see clear_label
    columns = [
        adapter.format_column_definition("path_hash", "CHAR(32)", comment="MD5 of path"),
        adapter.format_column_definition("path", "TEXT", comment="hash file or object root"),
        adapter.format_column_definition("marked_at", "BIGINT", comment="database clock when labeled, epoch seconds"),
        adapter.format_column_definition(
            "claimed", "BOOLEAN", default="NOT NULL DEFAULT FALSE", comment="set just before the files are deleted"
        ),
        adapter.format_column_definition("size", "BIGINT", comment="bytes in the unit when labeled"),
    ]
    pk_clause = f"PRIMARY KEY ({adapter.quote_identifier('path_hash')})"
    sql = (
        f"CREATE TABLE IF NOT EXISTS {gc_mark_table_name(adapter, database)} (\n"
        + ",\n".join(columns + [pk_clause])
        + f"\n) {adapter.table_options_clause()}"
    )
    connection.query(sql)


# --------------------------------------------------------------------------- #
# The clearing session
# --------------------------------------------------------------------------- #
class GcSession:
    """
    A second database session of a ``Connection``, each statement committed at once.

    Statements never reconnect: a reconnect would silently drop a unit lock
    while the caller carries on as if it held it. A lost session is marked
    ``lost``, and the owning connection opens a new one on its next need.
    """

    def __init__(self, raw_connection, adapter):
        self._conn = raw_connection
        self.adapter = adapter
        self.lost = False

    @property
    def backend(self) -> str:
        return self.adapter.backend

    def query(self, sql: str, args: tuple = ()):
        """Run one statement and return its cursor; errors are translated, never retried."""
        if self.lost:
            raise errors.LostConnectionError("The garbage collection lock session was lost.")
        cursor = self.adapter.get_cursor(self._conn)
        try:
            cursor.execute(sql, args)
        except Exception as err:
            translated = self.adapter.translate_error(err, sql)
            if isinstance(translated, errors.LostConnectionError):
                self.lost = True
            raise translated from err
        return cursor

    def close(self) -> None:
        try:
            self._conn.close()
        except Exception:
            pass
        self.lost = True


# --------------------------------------------------------------------------- #
# Unit locks
# --------------------------------------------------------------------------- #
def mysql_lock_name(digest: str) -> str:
    """MySQL user-level lock name of a unit (38 characters, under the 64 limit)."""
    return f"{_MYSQL_LOCK_PREFIX}{digest}"


def pg_lock_key(digest: str) -> int:
    """PostgreSQL advisory lock key: the first 16 hex digits read as a signed 64-bit integer."""
    key = int(digest[:16], 16)
    return key - (1 << 64) if key >= (1 << 63) else key


def acquire_lock(session: GcSession, digest: str, timeout: float) -> bool:
    """
    Take a unit lock, waiting up to ``timeout`` seconds.

    Returns
    -------
    bool
        True if the lock was taken, False if the wait ran out.
    """
    if session.backend == "mysql":
        row = session.query("SELECT GET_LOCK(%s, %s)", (mysql_lock_name(digest), float(timeout))).fetchone()
        if row is None or row[0] is None:
            raise DataJointError(f"Could not take the garbage collection lock for {digest}.")
        return bool(row[0])
    if session.backend == "postgresql":
        key = pg_lock_key(digest)
        if timeout <= 0:
            return bool(session.query("SELECT pg_try_advisory_lock(%s)", (key,)).fetchone()[0])
        session.query(f"SET lock_timeout = {max(1, int(timeout * 1000))}")
        try:
            session.query("SELECT pg_advisory_lock(%s)", (key,))
            return True
        except Exception as err:
            if getattr(err, "pgcode", None) == "55P03":  # lock_not_available
                return False
            raise
        finally:
            if not session.lost:
                session.query("SET lock_timeout = 0")
    raise DataJointError(f"Garbage collection locks are not supported on the {session.backend} backend.")


def release_lock(session: GcSession, digest: str) -> None:
    """Release a unit lock taken by :func:`acquire_lock`."""
    if session.backend == "mysql":
        session.query("SELECT RELEASE_LOCK(%s)", (mysql_lock_name(digest),))
    elif session.backend == "postgresql":
        session.query("SELECT pg_advisory_unlock(%s)", (pg_lock_key(digest),))


# --------------------------------------------------------------------------- #
# Labels
# --------------------------------------------------------------------------- #
def read_label(session: GcSession, database: str, digest: str, *, _raise_missing: bool = False) -> dict[str, Any] | None:
    """
    Read a unit's label, or None if it has none.

    A schema without a ``~gc_mark`` table has no labels.
    """
    table = gc_mark_table_name(session.adapter, database)
    q = session.adapter.quote_identifier
    sql = f"SELECT {q('marked_at')}, {q('claimed')}, {q('size')} FROM {table} WHERE {q('path_hash')} = %s"
    try:
        row = session.query(sql, (digest,)).fetchone()
    except errors.MissingTableError:
        if _raise_missing:
            raise
        return None
    if row is None:
        return None
    return {"marked_at": row[0], "claimed": bool(row[1]), "size": row[2]}


def gc_mark_exists(session: GcSession, database: str) -> bool:
    """True if the schema has a ``~gc_mark`` table, asked of the catalog so a missing table raises no server error."""
    args: tuple[str, ...]
    if session.backend == "postgresql":
        sql, args = "SELECT to_regclass(%s) IS NOT NULL", (gc_mark_table_name(session.adapter, database),)
    else:
        sql = "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s"
        args = (database, GC_MARK_TABLE)
    row = session.query(sql, args).fetchone()
    return bool(row and row[0])


def _read_label_for_write(connection, session: GcSession, database: str, digest: str) -> dict[str, Any] | None:
    """
    Read a unit's label for a write.

    A schema created before labels existed has no ``~gc_mark`` until a table is
    declared in it or a mark run creates it. Reading a missing table makes the
    server log an error on every write, so the catalog is asked first. That the
    table exists is remembered on the connection; that it is missing never is,
    since a mark run can create it at any time (a label set in a new table is
    younger than the write, and the grace period covers it).
    """
    known = connection.__dict__.setdefault("_gc_mark_tables", set())
    if database not in known:
        if not gc_mark_exists(session, database):
            return None
        known.add(database)
    try:
        return read_label(session, database, digest, _raise_missing=True)
    except errors.MissingTableError:
        known.discard(database)  # the schema was dropped and declared again
        return None


def delete_label(session: GcSession, database: str, digest: str) -> None:
    """Delete a unit's label, if any."""
    table = gc_mark_table_name(session.adapter, database)
    q = session.adapter.quote_identifier
    try:
        session.query(f"DELETE FROM {table} WHERE {q('path_hash')} = %s", (digest,))
    except errors.MissingTableError:
        pass


def clear_label(connection, database: str, path: str, *, refuse_claimed: bool) -> None:
    """
    Remove a unit's label before a write reuses the unit.

    Runs on the connection's clearing session, each statement committed at
    once, so the cleared label is visible to a purge before the lock is
    released, whatever transaction the write itself has open.

    1. Takes the unit lock, waiting up to three times the settle time.
    2. Reads the label.
    3. If the label is claimed (a purge stopped while deleting the unit): with
       ``refuse_claimed``, raises and leaves the label in place; otherwise
       waits the settle time, so that a delete call still in flight lands first.
    4. Deletes the label.
    5. Releases the lock.

    An in-memory database has no labels, and this does nothing: garbage
    collection does not run on one, and no other process can see it.

    Parameters
    ----------
    connection : Connection
        The connection the write runs on.
    database : str
        Schema named by the unit's path; its ``~gc_mark`` holds the label.
    path : str
        The unit path: a hash file or an object root.
    refuse_claimed : bool
        True for a write that references the unit without uploading it (an
        ``<object>`` value given as metadata, or a copy): a claimed unit may be
        partly deleted, so the write fails.

    Raises
    ------
    DataJointError
        If the lock cannot be taken, the session fails, or the unit is claimed
        and ``refuse_claimed`` is set.
    """
    if not connection.adapter.connects_to_server:
        return
    digest = path_hash(path)
    try:
        session = connection._gc_session()
        try:
            taken = acquire_lock(session, digest, 3 * SETTLE_SECONDS)
        except errors.LostConnectionError:
            # The server ended the idle session (an idle timeout, a restart, or
            # an administrator). No lock was taken, so a new session is safe.
            session = connection._gc_session()
            taken = acquire_lock(session, digest, 3 * SETTLE_SECONDS)
        if not taken:
            raise DataJointError(
                f"Timed out waiting for the garbage collection lock of {path}: "
                "a garbage collection run may be deleting it. Try the write again later."
            )
        try:
            label = _read_label_for_write(connection, session, database, digest)
            if label is not None:
                if label["claimed"]:
                    if refuse_claimed:
                        raise DataJointError(
                            f"Deletion of {path} by garbage collection was interrupted; "
                            "the object may be partly deleted and cannot be referenced."
                        )
                    logger.info(f"{path} is claimed by an interrupted garbage collection run; waiting {SETTLE_SECONDS} s.")
                    time.sleep(SETTLE_SECONDS)
                delete_label(session, database, digest)
                logger.debug(f"Cleared garbage collection label of {path}")
        finally:
            if not session.lost:
                release_lock(session, digest)
    except DataJointError:
        raise
    except Exception as err:
        raise DataJointError(f"Could not clear the garbage collection label of {path}: {err}") from err


def check_unit(connection, path: str, store_name: str | None, config) -> None:
    """
    Clear the label of a unit that a write references without uploading, then check it exists.

    Used for ``<object>`` values given as metadata with a ``path``, and for
    the store-backed values copied by ``insert(query_expression)``. The label
    cleared is that of the unit the path belongs to (the object root of a path
    inside a folder object).

    Raises
    ------
    DataJointError
        If the unit is claimed by an interrupted deletion, or does not exist in
        the store. A folder exists only while its manifest, or at least one
        file under it, does: a finished purge leaves its empty folders behind.
    """
    from .hash_registry import get_store_backend

    spec = config.get_store_spec(store_name)
    unit = unit_path(path, spec)
    database = unit_schema(unit, spec)
    if database is not None:
        clear_label(connection, database, unit, refuse_claimed=True)
    if not _unit_present(get_store_backend(store_name, config=config), str(path).strip("/")):
        raise DataJointError(f"Object {path} does not exist in store {config.resolve_store_name(store_name)!r}.")


def walk_strict(fs, path: str):
    """
    Walk the folder ``path`` by listing each folder with ``ls``, raising an error in listing a folder.

    fsspec's ``walk`` treats a folder it cannot list as empty, and its
    ``on_error`` option reaches only the top folder, so collection does not
    use it. Each folder is listed with ``fs.ls(folder, detail=True)``, which
    returns entries with a ``name`` and a ``type`` (``"directory"`` for a
    folder). A folder that is missing (``path`` itself, or one deleted
    meanwhile) counts as empty, and any other error is raised.

    Yields ``(folder, subfolder names, file names)``.
    """
    from fsspec.spec import AbstractFileSystem

    root = fs._strip_protocol(path) if isinstance(fs, AbstractFileSystem) else str(path)
    pending = [root.rstrip("/")]
    while pending:
        folder = pending.pop()
        try:
            listing = fs.ls(folder, detail=True)
        except FileNotFoundError:
            continue
        dirs, files = [], []
        for info in listing:
            name = info["name"].rstrip("/")
            if name == folder:
                if info["type"] != "directory":
                    files.append("")
            elif info["type"] == "directory":
                dirs.append(name.rsplit("/", 1)[-1])
                pending.append(name)
            else:
                files.append(name.rsplit("/", 1)[-1])
        yield folder, dirs, files


def defines_any(fs, names) -> bool:
    """True if ``fs``'s class, or a parent other than fsspec's base classes, defines one of ``names``."""
    from fsspec.asyn import AsyncFileSystem
    from fsspec.spec import AbstractFileSystem

    for cls in type(fs).__mro__:
        if cls in (AbstractFileSystem, AsyncFileSystem) or cls is object:
            return False
        if any(n in vars(cls) for n in names):
            return True
    return False


def _unit_present(backend, path: str) -> bool:
    """True if a file exists at ``path``, or a folder with its manifest or at least one file."""
    if not backend.exists(path):
        return False
    if not backend.isdir(path):
        return True
    if backend.exists(f"{path}{MANIFEST_SUFFIX}"):
        return True
    for _root, _dirs, files in walk_strict(backend.fs, backend._full_path(path)):
        if files:
            return True
    return False
