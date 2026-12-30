"""
Two-phase garbage collection: mark, purge, restore and status, on MySQL and PostgreSQL.

These are the required tests of the garbage collection specification. The
settle time is shortened to one or two seconds, and purges run with a zero grace
period, so that a label set by mark can be purged at once. Concurrent writers
use their own ``dj.Connection`` (a separate database session) and threads;
interleavings are driven by the collector's hook points rather than by timing.
"""

import json
import os
import shutil
import threading
import time
from pathlib import Path

import numpy as np
import pytest

import datajoint as dj
from datajoint import gc, gc_lock
from datajoint.errors import DataJointError
from datajoint.hash_registry import get_store_backend

pytestmark = [
    pytest.mark.filterwarnings("ignore:grace_seconds=0"),
    pytest.mark.requires_server(reason="garbage collection does not run on an in-memory database"),
]


class Gc2Blob(dj.Entry):
    definition = """
    rid : int32
    ---
    payload : <blob@local>
    """


class Gc2Object(dj.Entry):
    definition = """
    rid : int32
    ---
    results : <object@local>
    """


class Gc2BlobOther(dj.Entry):
    definition = """
    rid : int32
    ---
    payload : <blob@local2>
    """


class Gc2ObjectCopy(dj.Entry):
    definition = """
    rid : int32
    ---
    results : <object@local>
    """


class Gc2BlobCopy(dj.Entry):
    definition = """
    rid : int32
    ---
    payload : <blob@local>
    """


_TABLES = (Gc2Blob, Gc2Object, Gc2BlobOther, Gc2ObjectCopy, Gc2BlobCopy)


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def _share_files(target, source):
    """
    Copy rows with their references on the server, so that both tables use the same files.

    Earlier versions did this for ``insert(query_expression)``, which now raises: such rows exist.
    """
    target, source = target(), source if isinstance(source, dj.expression.QueryExpression) else source()
    fields = target.heading.names
    columns = ", ".join(target.adapter.quote_identifier(name) for name in fields)
    target.connection.query(f"INSERT INTO {target.full_table_name} ({columns}) {source.make_sql(fields)}")


def _stored(table, attr, rid):
    """The raw stored metadata of one row's attribute."""
    conn = table.connection
    q = conn.adapter.quote_identifier
    value = conn.query(f"SELECT {q(attr)} FROM {table.full_table_name} WHERE {q('rid')} = {int(rid)}").fetchone()[0]
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def _labels(conn, database):
    """{path: (claimed, marked_at)} of a schema's labels."""
    table = gc_lock.gc_mark_table_name(conn.adapter, database)
    rows = conn.query(f"SELECT path, claimed, marked_at FROM {table}").fetchall()
    return {r[0]: (bool(r[1]), int(r[2])) for r in rows}


def _set_label(conn, database, path, *, claimed=False, marked_at=1, size=0):
    gc_lock.ensure_gc_mark_table(conn, database)
    table = gc_lock.gc_mark_table_name(conn.adapter, database)
    conn.query(
        f"INSERT INTO {table} (path_hash, path, marked_at, claimed, size) VALUES (%s, %s, %s, %s, %s)",
        (gc_lock.path_hash(path), path, marked_at, bool(claimed), size),
    )


def _claim(conn, database, path):
    table = gc_lock.gc_mark_table_name(conn.adapter, database)
    conn.query(f"UPDATE {table} SET claimed = TRUE WHERE path_hash = %s", (gc_lock.path_hash(path),))


def _new_connection(creds):
    return dj.Connection(host=creds["host"], user=creds["user"], password=creds["password"], backend=creds["backend"])


def _exists(path, store="local"):
    return get_store_backend(store, config=dj.config).exists(path)


def _session_id(session):
    sql = "SELECT pg_backend_pid()" if session.backend == "postgresql" else "SELECT CONNECTION_ID()"
    return session.query(sql).fetchone()[0]


def _kill(conn, session_id):
    """End another session and wait until the server has removed it."""
    if conn.adapter.backend == "postgresql":
        conn.query("SELECT pg_terminate_backend(%s)", (session_id,))
        sql = "SELECT COUNT(*) FROM pg_stat_activity WHERE pid = %s"
    else:
        conn.query(f"KILL {int(session_id)}")
        sql = "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = %s"
    _wait_for(lambda: conn.query(sql, (session_id,)).fetchone()[0] == 0, message="the session to end")


def _lock_holder(conn, path):
    """The id of the session holding a unit lock, or None."""
    digest = gc_lock.path_hash(path)
    if conn.adapter.backend == "mysql":
        return conn.query("SELECT IS_USED_LOCK(%s)", (gc_lock.mysql_lock_name(digest),)).fetchone()[0]
    unsigned = gc_lock.pg_lock_key(digest) & 0xFFFFFFFFFFFFFFFF
    row = conn.query(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted "
        "AND classid::bigint = %s AND objid::bigint = %s AND objsubid = 1",
        (unsigned >> 32, unsigned & 0xFFFFFFFF),
    ).fetchone()
    return row[0] if row else None


def _wait_for(predicate, timeout=15, message="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {message}")


def _wait_for_lock_waiter(conn):
    """Block until some session waits for a unit lock."""
    if conn.adapter.backend == "postgresql":
        sql = "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
    else:
        sql = (
            "SELECT COUNT(*) FROM performance_schema.metadata_locks "
            "WHERE OBJECT_TYPE = 'USER LEVEL LOCK' AND LOCK_STATUS = 'PENDING'"
        )
    _wait_for(lambda: conn.query(sql).fetchone()[0] > 0, message="a session waiting for a unit lock")


class _Thread(threading.Thread):
    """A thread that records its result or exception."""

    def __init__(self, target):
        super().__init__(daemon=True)
        self._target_fn = target
        self.result = None
        self.error = None

    def run(self):
        try:
            self.result = self._target_fn()
        except BaseException as err:  # noqa: BLE001 - reported to the test
            self.error = err


def _orphan_blob(payload, rid=1):
    """Insert a blob row, delete it, and return the path of its now-unreferenced file."""
    Gc2Blob.insert1(dict(rid=rid, payload=payload))
    path = _stored(Gc2Blob, "payload", rid)["path"]
    (Gc2Blob & {"rid": rid}).delete_quick()
    return path


# --------------------------------------------------------------------------- #
# fixtures
# --------------------------------------------------------------------------- #
@pytest.fixture
def settle(monkeypatch):
    """A one-second settle time, so claimed-label waits are quick."""
    monkeypatch.setattr(gc_lock, "SETTLE_SECONDS", 1)
    monkeypatch.setattr(gc, "IDLE_LIMIT_SECONDS", 120)
    return 1


@pytest.fixture
def schemas(connection_by_backend, backend, prefix, mock_stores, tmp_path_factory):
    """A source schema and a copy target on one connection, with stores local, local2 and alias."""
    dj.config.stores["default"] = "local"  # restored by mock_stores
    dj.config.stores["local2"] = dict(protocol="file", location=str(tmp_path_factory.mktemp("local2")))
    dj.config.stores["alias"] = dict(dj.config.stores["local"])
    names = [f"{prefix}_test_gc2_{part}_{backend}" for part in ("src", "dst")]
    _clear_sections(names)
    context = {cls.__name__: cls for cls in _TABLES}
    source = dj.Schema(f"{prefix}_test_gc2_src_{backend}", context=context, connection=connection_by_backend)
    target = dj.Schema(f"{prefix}_test_gc2_dst_{backend}", context=context, connection=connection_by_backend)
    for cls in (Gc2Blob, Gc2Object, Gc2BlobOther):
        source(cls)
    for cls in (Gc2ObjectCopy, Gc2BlobCopy):
        target(cls)
    yield source, target
    target.drop(prompt=False)
    source.drop(prompt=False)
    _clear_sections(names)


def _clear_sections(names, stores=("local", "local2")):
    """Remove the schemas' files from the local stores, which every test shares."""
    for store in stores:
        root = Path(dj.config.stores[store]["location"])
        for name in names:
            for section in ("_hash", "_schema"):
                shutil.rmtree(root / section / name, ignore_errors=True)


@pytest.fixture
def other(db_creds_by_backend):
    """A second connection: another client writing to the same schemas."""
    conn = _new_connection(db_creds_by_backend)
    yield conn
    conn.close()


def _collector(schema, store="local", **kwargs):
    return gc.GarbageCollector(schema, store=store, **kwargs)


# --------------------------------------------------------------------------- #
# reference model
# --------------------------------------------------------------------------- #
def test_reference_model_of_orphans_and_units(schemas, tmp_path):
    """Mark labels exactly the unreferenced units; purge deletes exactly them, a folder object as one unit."""
    source, target = schemas
    conn = source.connection
    folder = tmp_path / "folder"
    folder.mkdir()
    (folder / "a.txt").write_text("a")
    (folder / "b.txt").write_text("b")

    Gc2Blob.insert([dict(rid=1, payload=np.arange(10)), dict(rid=2, payload=np.arange(11))])
    Gc2Blob.insert1(dict(rid=3, payload=np.arange(10)))  # shares the file of rid=1
    Gc2Object.insert([dict(rid=1, results=b"one"), dict(rid=2, results=folder), dict(rid=3, results=b"copied")])
    shared = _stored(Gc2Blob, "payload", 1)["path"]
    dead_blob = _stored(Gc2Blob, "payload", 2)["path"]
    dead_file = _stored(Gc2Object, "results", 1)["path"]
    dead_folder = _stored(Gc2Object, "results", 2)["path"]
    copied = _stored(Gc2Object, "results", 3)["path"]
    store = get_store_backend("local", config=conn._config)
    folder_files = [p for p in store.fs.find(store._full_path(dead_folder))]
    assert len(folder_files) == 2

    # A row copied into another schema keeps its file after the source row goes,
    # when that schema is named in reference_schemas.
    _share_files(Gc2ObjectCopy, Gc2Object & {"rid": 3})
    (Gc2Blob & "rid in (1, 2)").delete_quick()
    Gc2Object.delete_quick()

    assert copied in _collector(source).collect()["orphaned_schema_paths"]
    collector = _collector(source, reference_schemas=[target])
    report = collector.collect()  # dry run
    assert report["scan_errors"] == []
    assert set(report["orphaned_hash_paths"]) == {dead_blob}
    orphan_files = set(report["orphaned_schema_paths"])
    assert dead_file in orphan_files and copied not in orphan_files
    assert {f for f in orphan_files if f.startswith(dead_folder)} >= {dead_folder + "/a.txt", dead_folder + "/b.txt"}
    assert report["marked"] == 3  # the blob, the file object and the folder object

    marked = collector.mark(dry_run=False)
    assert marked["marked"] == 3
    assert set(_labels(conn, source.database)) == {dead_blob, dead_file, dead_folder}
    status = collector.status()
    assert status["pending"] == 3 and status["claimed"] == 0
    assert status["schemas"][0]["schema"] == source.database
    assert status["next_purge_at"] == status["oldest_mark"] + dj.config["gc.grace_seconds"]

    # A second mark keeps the labels and their marked_at
    before = _labels(conn, source.database)
    assert collector.mark(dry_run=False)["marked"] == 0
    assert _labels(conn, source.database) == before

    # Not yet expired: the default grace period protects them
    assert collector.purge(dry_run=False)["deleted"] == 0
    assert all(_exists(p) for p in (dead_blob, dead_file, dead_folder + "/a.txt"))

    purged = collector.purge(dry_run=False, grace_seconds=0)
    assert purged["errors"] == 0 and purged["delete_errors"] == []
    assert purged["hash_paths_deleted"] == 1
    assert not _exists(dead_blob) and not _exists(dead_file)
    assert not _exists(dead_folder + "/a.txt") and not _exists(dead_folder + "/b.txt")
    assert not _exists(dead_folder + ".manifest.json")
    assert _exists(shared) and _exists(copied)
    assert _labels(conn, source.database) == {}
    assert purged["pending"] == 0
    np.testing.assert_array_equal((Gc2Blob & "rid=3").fetch1("payload"), np.arange(10))
    assert (Gc2ObjectCopy & "rid=3").fetch1("results").read() == b"copied"


def test_collect_runs_mark_then_purge(schemas):
    source, _ = schemas
    path = _orphan_blob(np.arange(21))
    collector = _collector(source)

    report = collector.collect(dry_run=False)  # default grace: labels only
    assert report["marked"] == 1 and report["deleted"] == 0 and report["pending"] == 1
    assert _exists(path)
    for key in (
        "hash_paths_orphaned",
        "orphaned_hash_paths",
        "bytes_freed",
        "unmarked",
        "skipped_locked",
        "missing",
        "delete_errors",
        "temp_files_removed",
        "oldest_mark",
        "next_purge_at",
    ):
        assert key in report

    report = collector.collect(dry_run=False, grace_seconds=0)
    assert report["deleted"] == 1 and report["bytes_freed"] > 0 and report["pending"] == 0
    assert not _exists(path)


def test_schema_name_with_equals(connection_by_backend, backend, prefix, mock_stores, caplog):
    """An existing schema whose name contains "=": its hash files are collected, its schema-addressed section is skipped.

    New schemas with such names are refused, so the schema is created with SQL, as one made before 2.4 would be.
    """
    dj.config.stores["default"] = "local"  # restored by mock_stores
    name = f"{prefix}_test_gc2_k=v_{backend}"
    _clear_sections([name], stores=("local",))
    connection_by_backend.query(connection_by_backend.adapter.create_schema_sql(name))
    schema = dj.Schema(name, context={c.__name__: c for c in _TABLES}, connection=connection_by_backend)
    try:
        schema(Gc2Blob)
        schema(Gc2Object)
        Gc2Blob.insert1(dict(rid=1, payload=np.arange(7)))
        Gc2Blob.insert1(dict(rid=2, payload=np.arange(8)))
        Gc2Object.insert1(dict(rid=1, results=b"kept"))
        kept = _stored(Gc2Blob, "payload", 1)["path"]
        orphan = _stored(Gc2Blob, "payload", 2)["path"]
        obj = _stored(Gc2Object, "results", 1)["path"]
        (Gc2Blob & {"rid": 2}).delete_quick()
        (Gc2Object & {"rid": 1}).delete_quick()
        assert gc_lock.unit_schema(orphan, dj.config.get_store_spec("local")) == name

        report = _collector(schema).collect(dry_run=False, grace_seconds=0)
        assert "cannot be told apart from a partition folder" in caplog.text
        assert name in report["skipped_schemas"]
        assert report["hash_paths_referenced"] == 1
        assert report["deleted"] == 1 and not _exists(orphan) and _exists(kept)
        assert _exists(obj)  # not listed, so never labeled or deleted
        assert _labels(connection_by_backend, name) == {}
    finally:
        schema.drop(prompt=False)
        _clear_sections([name], stores=("local",))


@pytest.mark.parametrize("infix", ["k=v", "k/v"])
def test_new_schema_name_with_equals_or_slash_is_refused(connection_by_backend, backend, prefix, infix):
    """Creating a schema whose name contains "=" or "/" raises, and creates nothing on the server."""
    name = f"{prefix}_test_gc2_{infix}_{backend}"
    with pytest.raises(DataJointError, match="must not contain '=' or '/'"):
        dj.Schema(name, connection=connection_by_backend)
    assert name not in dj.list_schemas(connection=connection_by_backend)


def test_grace_seconds_zero_warns(schemas):
    source, _ = schemas
    with pytest.warns(UserWarning, match="grace_seconds=0"):
        _collector(source).purge(grace_seconds=0)


def test_purge_unlabels_referenced_units(schemas):
    source, _ = schemas
    conn = source.connection
    Gc2Blob.insert1(dict(rid=1, payload=np.arange(31)))
    path = _stored(Gc2Blob, "payload", 1)["path"]
    _set_label(conn, source.database, path)  # a wrong label on a referenced file

    report = _collector(source).purge(dry_run=True, grace_seconds=0)
    assert report["unmarked"] == 1 and path in _labels(conn, source.database)

    report = _collector(source).purge(dry_run=False, grace_seconds=0)
    assert report["unmarked"] == 1 and report["deleted"] == 0
    assert _labels(conn, source.database) == {}
    assert _exists(path)


def test_mark_skips_locked_units(schemas, other):
    source, _ = schemas
    path = _orphan_blob(np.arange(41))
    holder = other._gc_session()
    digest = gc_lock.path_hash(path)
    assert gc_lock.acquire_lock(holder, digest, 0)
    try:
        report = _collector(source).mark(dry_run=False)
        assert report["skipped_locked"] == 1 and report["marked"] == 0
    finally:
        gc_lock.release_lock(holder, digest)
    assert _collector(source).mark(dry_run=False)["marked"] == 1


def test_purge_skips_locked_units(schemas, other):
    source, _ = schemas
    path = _orphan_blob(np.arange(42))
    collector = _collector(source)
    collector.mark(dry_run=False)
    holder = other._gc_session()
    digest = gc_lock.path_hash(path)
    assert gc_lock.acquire_lock(holder, digest, 0)
    try:
        report = collector.purge(dry_run=False, grace_seconds=0)
        assert report["skipped_locked"] == 1 and report["deleted"] == 0
    finally:
        gc_lock.release_lock(holder, digest)
    assert _exists(path)


# --------------------------------------------------------------------------- #
# store matching
# --------------------------------------------------------------------------- #
def test_two_store_names_for_one_location(schemas):
    """References recorded under ``local`` count for a collector of ``alias``, the same location."""
    source, _ = schemas
    Gc2Blob.insert1(dict(rid=1, payload=np.arange(51)))
    path = _stored(Gc2Blob, "payload", 1)["path"]
    report = _collector(source, store="alias").collect()
    assert report["scan_errors"] == []
    assert path not in report["orphaned_hash_paths"]
    assert report["hash_paths_referenced"] == 1


def test_store_at_another_location_does_not_count(schemas):
    """A reference into ``local2`` does not cover the same path in ``local``."""
    source, _ = schemas
    payload = np.arange(52)
    Gc2Blob.insert1(dict(rid=1, payload=payload))
    Gc2BlobOther.insert1(dict(rid=1, payload=payload))
    path = _stored(Gc2Blob, "payload", 1)["path"]
    assert _stored(Gc2BlobOther, "payload", 1)["path"] == path
    (Gc2Blob & "rid=1").delete_quick()

    report = _collector(source, store="local").collect()
    assert path in report["orphaned_hash_paths"]
    report = _collector(source, store="local2").collect()
    assert path not in report["orphaned_hash_paths"]


def test_renamed_store_is_a_scan_error(schemas):
    """After ``local`` is renamed, rows that name it are a scan error until the old name resolves again."""
    source, _ = schemas
    path = _orphan_blob(np.arange(53))
    Gc2Blob.insert1(dict(rid=2, payload=np.arange(54)))
    original = dj.config.stores.pop("local")
    dj.config.stores["renamed"] = dict(original)
    try:
        collector = _collector(source, store="renamed")
        report = collector.collect()
        assert any("store 'local'" in e for e in report["scan_errors"])
        with pytest.raises(DataJointError, match="Refusing to mark"):
            collector.mark(dry_run=False)
        assert collector.status()["pending"] == 0
    finally:
        dj.config.stores["local"] = original
    report = _collector(source, store="renamed").collect()
    assert report["scan_errors"] == []
    assert report["orphaned_hash_paths"] == [path]


def test_reference_with_empty_store_name_covers_every_store(schemas):
    source, _ = schemas
    conn = source.connection
    Gc2Blob.insert1(dict(rid=1, payload=np.arange(55)))
    meta = _stored(Gc2Blob, "payload", 1)
    meta["store"] = ""
    q = conn.adapter.quote_identifier
    conn.query(
        f"UPDATE {Gc2Blob.full_table_name} SET {q('payload')} = %s WHERE {q('rid')} = 1",
        (json.dumps(meta),),
    )
    for store in ("local", "local2"):
        report = _collector(source, store=store).collect()
        assert report["scan_errors"] == []
        assert meta["path"] not in report["orphaned_hash_paths"]
    assert _collector(source, store="local").hash_references() >= {meta["path"]}


# --------------------------------------------------------------------------- #
# hash write against purge
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("point", ["after_scan", "before_lock", "holding_lock", "after_release"])
def test_hash_write_against_purge(schemas, settle, other, point):
    """
    A write of the same contents, committed by another client at each point of
    a purge: the committed row's file exists afterwards.
    """
    source, _ = schemas
    payload = np.arange(61)
    path = _orphan_blob(payload)
    collector = _collector(source)
    collector.mark(dry_run=False)
    writer = dj.FreeTable(other, Gc2Blob.full_table_name)
    state = {}

    def write():
        writer.insert1(dict(rid=2, payload=payload))

    def hook(c, **info):
        if state.get("done"):
            return
        state["done"] = True
        if point == "holding_lock":
            # Purge holds the unit lock: the write waits for it in another thread.
            thread = _Thread(write)
            thread.start()
            _wait_for_lock_waiter(source.connection)
            state["thread"] = thread
        else:
            write()

    collector._hooks[point] = hook
    collector.purge(dry_run=False, grace_seconds=0)
    if "thread" in state:
        state["thread"].join(30)
        assert state["thread"].error is None, state["thread"].error
    assert state.get("done")
    assert _stored(Gc2Blob, "payload", 2)["path"] == path
    assert _exists(path), f"the committed row's file is missing (write at {point})"
    np.testing.assert_array_equal((Gc2Blob & "rid=2").fetch1("payload"), payload)


def test_write_against_mark_then_long_transaction(schemas, settle, other):
    """
    The write clears while mark is labeling the unit, then keeps its
    transaction open; purge never deletes the unit before the write commits.
    """
    source, _ = schemas
    payload = np.arange(62)
    path = _orphan_blob(payload)
    writer = dj.FreeTable(other, Gc2Blob.full_table_name)
    inserted = threading.Event()
    commit = threading.Event()

    def write():
        other.start_transaction()
        try:
            writer.insert1(dict(rid=2, payload=payload))
            inserted.set()
            assert commit.wait(30)
        except BaseException:
            other.cancel_transaction()
            raise
        other.commit_transaction()

    thread = _Thread(write)
    collector = _collector(source)

    def hook(c, **info):
        if not thread.is_alive() and thread.ident is None:
            thread.start()
            _wait_for_lock_waiter(source.connection)

    collector._hooks["mark_locked"] = hook
    assert collector.mark(dry_run=False)["marked"] == 1
    assert inserted.wait(30)
    assert path not in _labels(source.connection, source.database)  # the write cleared it after mark

    report = _collector(source).purge(dry_run=False, grace_seconds=0)
    assert report["deleted"] == 0
    assert _exists(path)
    commit.set()
    thread.join(30)
    assert thread.error is None, thread.error
    np.testing.assert_array_equal((Gc2Blob & "rid=2").fetch1("payload"), payload)
    assert _collector(source).collect(dry_run=False, grace_seconds=0)["deleted"] == 0
    assert _exists(path)


def test_purge_skips_a_unit_labeled_again_after_it_read_the_labels(schemas, settle, other):
    """
    Purge has read an old label; then a write in an open transaction clears it
    and a new mark labels the unit again. Purge re-reads the label under the
    unit lock, finds the newer label, and leaves the unit to the write.
    """
    source, _ = schemas
    conn = source.connection
    payload = np.arange(63)
    path = _orphan_blob(payload)
    _collector(source).mark(dry_run=False)
    table = gc_lock.gc_mark_table_name(conn.adapter, source.database)
    conn.query(f"UPDATE {table} SET marked_at = marked_at - 100")
    old_mark = _labels(conn, source.database)[path][1]
    writer = dj.FreeTable(other, Gc2Blob.full_table_name)
    inserted = threading.Event()
    commit = threading.Event()

    def write():
        other.start_transaction()
        try:
            writer.insert1(dict(rid=2, payload=payload))
            inserted.set()
            assert commit.wait(30)
        except BaseException:
            other.cancel_transaction()
            raise
        other.commit_transaction()

    thread = _Thread(write)

    def hook(c, **info):
        if info["path"] == path and thread.ident is None:
            thread.start()
            assert inserted.wait(30)
            assert path not in _labels(conn, source.database)  # the write cleared the label
            _collector(source).mark(dry_run=False)  # the open transaction's row is not seen
            assert _labels(conn, source.database)[path][1] > old_mark

    collector = _collector(source)
    collector._hooks["before_lock"] = hook
    report = collector.purge(dry_run=False, grace_seconds=50)  # the old label is due, the new one is not
    assert thread.ident is not None
    assert report["deleted"] == 0
    assert _exists(path)
    commit.set()
    thread.join(30)
    assert thread.error is None, thread.error
    np.testing.assert_array_equal((Gc2Blob & "rid=2").fetch1("payload"), payload)


# --------------------------------------------------------------------------- #
# interrupted purges
# --------------------------------------------------------------------------- #
class _Stop(Exception):
    pass


def _stopped_purge(collector, point="holding_lock"):
    """Run a purge that stops at ``point`` of its first unit."""

    def stop(c, **info):
        raise _Stop()

    collector._hooks[point] = stop
    with pytest.raises(_Stop):
        collector.purge(dry_run=False, grace_seconds=0)
    collector._hooks.clear()


def test_stopped_purge_leaves_claim_and_write_waits(schemas, settle):
    source, _ = schemas
    conn = source.connection
    payload = np.arange(71)
    path = _orphan_blob(payload)
    collector = _collector(source)
    collector.mark(dry_run=False)
    _stopped_purge(collector)
    assert _labels(conn, source.database)[path][0] is True
    assert collector.status()["claimed"] == 1
    assert _lock_holder(conn, path) is None  # the lock was released

    start = time.monotonic()
    Gc2Blob.insert1(dict(rid=2, payload=payload))
    assert time.monotonic() - start >= settle
    assert _exists(path) and path not in _labels(conn, source.database)


def test_stopped_purge_of_object_root_refuses_metadata_insert(schemas, settle):
    source, _ = schemas
    conn = source.connection
    Gc2Object.insert1(dict(rid=1, results=b"to be purged"))
    meta = _stored(Gc2Object, "results", 1)
    Gc2Object.delete_quick()
    collector = _collector(source)
    collector.mark(dry_run=False)
    _stopped_purge(collector, point="files_deleted")
    assert _labels(conn, source.database)[meta["path"]][0] is True
    assert not _exists(meta["path"])

    with pytest.raises(DataJointError, match="interrupted"):
        Gc2Object.insert1(dict(rid=2, results=meta))
    assert len(Gc2Object()) == 0

    # With no files left in any configured store, the next purge keeps the
    # claimed label, and a metadata insert still raises.
    def no_sleep(seconds):
        pytest.fail("purge waited the settle time for a label it keeps")

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(dj.gc.time, "sleep", no_sleep)
        report = _collector(source).purge(dry_run=False, grace_seconds=0)
    assert report["errors"] == 0 and report["missing"] == 1
    assert _labels(conn, source.database)[meta["path"]][0] is True
    assert report["claimed"] == 1
    assert report["oldest_mark"] is None and report["next_purge_at"] is None
    assert _lock_holder(conn, meta["path"]) is None
    with pytest.raises(DataJointError, match="interrupted"):
        Gc2Object.insert1(dict(rid=3, results=meta))


def test_next_purge_removes_claimed_label_of_deleted_hash_file(schemas, settle):
    """A hash file whose purge stopped after its delete: the next purge waits the settle time, then removes the label."""
    source, _ = schemas
    conn = source.connection
    path = _orphan_blob(np.arange(91))
    collector = _collector(source)
    collector.mark(dry_run=False)
    _stopped_purge(collector, point="files_deleted")
    assert _labels(conn, source.database)[path][0] is True
    assert not _exists(path)

    start = time.monotonic()
    report = _collector(source).purge(dry_run=False, grace_seconds=0)
    assert time.monotonic() - start >= settle
    assert report["errors"] == 0 and report["missing"] == 1
    assert _labels(conn, source.database) == {}


def _killed_purge(collector, killer):
    """Run a purge whose session is killed just before its first delete call."""

    def kill(c, **info):
        if info["path"].endswith(".manifest.json") or getattr(c, "_killed", False):
            return
        c._killed = True
        _kill(killer, _session_id(c._session))

    collector._hooks["before_delete"] = kill
    with pytest.raises(DataJointError):
        collector.purge(dry_run=False, grace_seconds=0)
    collector._hooks.clear()


def test_killed_purge_then_hash_write_waits(schemas, settle):
    source, _ = schemas
    conn = source.connection
    payload = np.arange(72)
    path = _orphan_blob(payload)
    collector = _collector(source)
    collector.mark(dry_run=False)
    _killed_purge(collector, conn)
    assert not _exists(path)  # the delete call in flight landed
    assert _labels(conn, source.database)[path][0] is True

    start = time.monotonic()
    Gc2Blob.insert1(dict(rid=2, payload=payload))
    assert time.monotonic() - start >= settle
    assert _exists(path)
    np.testing.assert_array_equal((Gc2Blob & "rid=2").fetch1("payload"), payload)


def test_killed_purge_then_killed_write_then_second_write(schemas, settle, other, monkeypatch):
    """The first write is killed while it waits the settle time; a second write still waits and uploads."""
    monkeypatch.setattr(gc_lock, "SETTLE_SECONDS", 2)
    source, _ = schemas
    conn = source.connection
    payload = np.arange(73)
    path = _orphan_blob(payload)
    collector = _collector(source)
    collector.mark(dry_run=False)
    _killed_purge(collector, conn)
    assert _labels(conn, source.database)[path][0] is True

    writer = dj.FreeTable(other, Gc2Blob.full_table_name)
    first = _Thread(lambda: writer.insert1(dict(rid=2, payload=payload)))
    first.start()
    _wait_for(lambda: _lock_holder(conn, path) is not None, message="the first write to take the lock")
    time.sleep(0.3)  # inside its settle wait
    _kill(conn, _lock_holder(conn, path))
    first.join(30)
    assert isinstance(first.error, DataJointError)
    assert _labels(conn, source.database)[path][0] is True

    start = time.monotonic()
    Gc2Blob.insert1(dict(rid=3, payload=payload))
    assert time.monotonic() - start >= 2
    assert _exists(path) and path not in _labels(conn, source.database)
    np.testing.assert_array_equal((Gc2Blob & "rid=3").fetch1("payload"), payload)


def test_killed_purge_of_object_root_refuses_metadata_insert(schemas, settle):
    source, _ = schemas
    Gc2Object.insert1(dict(rid=1, results=b"killed during delete"))
    meta = _stored(Gc2Object, "results", 1)
    Gc2Object.delete_quick()
    collector = _collector(source)
    collector.mark(dry_run=False)
    _killed_purge(collector, source.connection)
    with pytest.raises(DataJointError, match="interrupted"):
        Gc2Object.insert1(dict(rid=2, results=meta))


def test_delete_timeout_leaves_label_claimed(schemas, settle):
    source, _ = schemas
    conn = source.connection
    payload = np.arange(74)
    path = _orphan_blob(payload)
    collector = _collector(source)
    collector.mark(dry_run=False)
    fs = collector.backend.fs
    real_rm = fs.rm_file

    def slow_rm(full_path):
        time.sleep(settle + 0.5)  # past the deadline; the stray call still lands
        real_rm(full_path)

    fs.rm_file = slow_rm
    try:
        report = collector.purge(dry_run=False, grace_seconds=0)
    finally:
        del fs.rm_file
    assert report["errors"] == 1 and len(report["delete_errors"]) == 1
    assert "settle time" in report["delete_errors"][0]
    assert report["deleted"] == 0
    assert _labels(conn, source.database)[path][0] is True
    assert _lock_holder(conn, path) is None

    start = time.monotonic()
    Gc2Blob.insert1(dict(rid=2, payload=payload))
    assert time.monotonic() - start >= settle
    assert _exists(path)
    np.testing.assert_array_equal((Gc2Blob & "rid=2").fetch1("payload"), payload)


def test_refused_delete_of_a_hash_file_leaves_label_unclaimed(schemas, settle):
    """A store that refuses a hash file's one delete call leaves no delete in flight: writes need not wait."""
    source, _ = schemas
    conn = source.connection
    payload = np.arange(75)
    path = _orphan_blob(payload)
    collector = _collector(source)
    collector.mark(dry_run=False)
    fs = collector.backend.fs

    def refuse(full_path):
        raise PermissionError("access denied")

    fs.rm_file = refuse
    try:
        report = collector.purge(dry_run=False, grace_seconds=0)
    finally:
        del fs.rm_file
    assert report["errors"] == 1 and report["deleted"] == 0
    assert _labels(conn, source.database)[path][0] is False
    assert _exists(path)

    start = time.monotonic()
    Gc2Blob.insert1(dict(rid=2, payload=payload))
    assert time.monotonic() - start < settle
    assert path not in _labels(conn, source.database)
    np.testing.assert_array_equal((Gc2Blob & "rid=2").fetch1("payload"), payload)


def test_refused_delete_of_the_last_file_of_a_folder_keeps_the_claim(schemas, settle, tmp_path):
    """A folder that an earlier purge left with one file is still partly deleted when that file is refused."""
    source, _ = schemas
    conn = source.connection
    folder = tmp_path / "folder"
    folder.mkdir()
    (folder / "a.txt").write_text("a")
    (folder / "b.txt").write_text("b")
    Gc2Object.insert1(dict(rid=1, results=folder))
    stored = _stored(Gc2Object, "results", 1)
    path = stored["path"]
    Gc2Object.delete_quick()
    collector = _collector(source)
    collector.mark(dry_run=False)
    fs = collector.backend.fs
    rm_file = fs.rm_file

    def refuse_manifest(full_path):
        if full_path.endswith(".manifest.json"):
            raise PermissionError("access denied")
        rm_file(full_path)

    fs.rm_file = refuse_manifest
    try:
        for deleted in (2, 0):  # the second run finds the manifest alone
            report = collector.purge(dry_run=False, grace_seconds=0)
            assert report["errors"] == 1 and report["deleted"] == deleted
            assert _labels(conn, source.database)[path][0] is True
    finally:
        del fs.rm_file
    with pytest.raises(DataJointError, match="interrupted"):
        Gc2Object.insert1(dict(rid=2, results=stored))
    assert len(Gc2Object()) == 0


def test_label_shared_by_two_stores_claimed_by_one(schemas, settle):
    """A purge of the other store leaves the claimed label in place."""
    source, _ = schemas
    conn = source.connection
    payload = np.arange(75)
    # The same path in both stores: referenced in local, unreferenced in local2.
    Gc2BlobOther.insert1(dict(rid=1, payload=payload))
    path = _stored(Gc2BlobOther, "payload", 1)["path"]
    Gc2BlobOther.delete_quick()
    Gc2Blob.insert1(dict(rid=1, payload=payload))
    assert _exists(path, "local") and _exists(path, "local2")

    collector2 = _collector(source, store="local2")
    collector2.mark(dry_run=False)
    _stopped_purge(collector2)  # local2's purge claimed the label and stopped
    assert _labels(conn, source.database)[path][0] is True

    report = _collector(source, store="local").purge(dry_run=False, grace_seconds=0)
    assert report["deleted"] == 0 and report["unmarked"] == 0
    assert _labels(conn, source.database)[path][0] is True
    assert _exists(path, "local")

    # local2's own next purge finishes the deletion.
    report = collector2.purge(dry_run=False, grace_seconds=0)
    assert report["deleted"] == 1
    assert not _exists(path, "local2") and _exists(path, "local")
    assert _labels(conn, source.database) == {}


def test_clear_then_rollback_is_labeled_again(schemas, settle):
    source, _ = schemas
    conn = source.connection
    payload = np.arange(76)
    path = _orphan_blob(payload)
    collector = _collector(source)
    collector.mark(dry_run=False)
    table = gc_lock.gc_mark_table_name(conn.adapter, source.database)
    conn.query(f"UPDATE {table} SET marked_at = marked_at - 100")
    first_mark = _labels(conn, source.database)[path][1]

    conn.start_transaction()
    Gc2Blob.insert1(dict(rid=2, payload=payload))
    conn.cancel_transaction()
    assert path not in _labels(conn, source.database)

    collector.mark(dry_run=False)
    assert _labels(conn, source.database)[path][1] > first_mark

    Gc2Blob.insert1(dict(rid=2, payload=payload))  # now committed: never purged while referenced
    report = collector.collect(dry_run=False, grace_seconds=0)
    assert report["deleted"] == 0
    assert _exists(path) and _labels(conn, source.database) == {}


# --------------------------------------------------------------------------- #
# restore
# --------------------------------------------------------------------------- #
def test_restore_waiting_for_purge_finds_label_gone(schemas, settle, other):
    source, _ = schemas
    conn = source.connection
    path = _orphan_blob(np.arange(91))
    collector = _collector(source)
    collector.mark(dry_run=False)
    restorer = _collector(dj.Schema(source.database, connection=other, create_schema=False))
    state = {}

    def hook(c, **info):
        thread = _Thread(lambda: restorer.restore(dry_run=False))
        thread.start()
        _wait_for_lock_waiter(conn)
        state["thread"] = thread

    collector._hooks["holding_lock"] = hook
    assert collector.purge(dry_run=False, grace_seconds=0)["deleted"] == 1
    state["thread"].join(30)
    assert state["thread"].error is None, state["thread"].error
    assert state["thread"].result == {
        "restored": 0,
        "restored_bytes": 0,
        "claimed": 0,
        "errors": 0,
        "dry_run": False,
    }
    assert not _exists(path)


def test_restore_of_claimed_hash_label_waits(schemas, settle):
    source, _ = schemas
    conn = source.connection
    path = _orphan_blob(np.arange(92))
    collector = _collector(source)
    collector.mark(dry_run=False)
    _claim(conn, source.database, path)

    start = time.monotonic()
    report = collector.restore(dry_run=False)
    assert time.monotonic() - start >= settle
    assert report["restored"] == 1 and report["claimed"] == 0 and report["restored_bytes"] > 0
    assert _labels(conn, source.database) == {}


def test_restore_leaves_claimed_object_root(schemas, settle, caplog):
    source, _ = schemas
    conn = source.connection
    Gc2Object.insert1(dict(rid=1, results=b"claimed root"))
    meta = _stored(Gc2Object, "results", 1)
    Gc2Object.delete_quick()
    collector = _collector(source)
    collector.mark(dry_run=False)
    _claim(conn, source.database, meta["path"])

    with caplog.at_level("INFO", logger="datajoint"):
        report = collector.restore(dry_run=False, verbose=True)
    assert report["claimed"] == 1 and report["restored"] == 0
    assert any(meta["path"] in r.getMessage() for r in caplog.records)
    assert _labels(conn, source.database)[meta["path"]][0] is True

    report = collector.purge(dry_run=False, grace_seconds=0)
    assert report["deleted"] >= 1
    assert not _exists(meta["path"])
    assert _labels(conn, source.database) == {}


def test_restored_units_are_not_purged_and_are_labeled_again(schemas):
    source, _ = schemas
    conn = source.connection
    path = _orphan_blob(np.arange(93))
    collector = _collector(source)
    collector.mark(dry_run=False)
    table = gc_lock.gc_mark_table_name(conn.adapter, source.database)
    conn.query(f"UPDATE {table} SET marked_at = marked_at - 100")
    first_mark = _labels(conn, source.database)[path][1]

    assert collector.restore(dry_run=False)["restored"] == 1
    assert collector.purge(dry_run=False, grace_seconds=0)["deleted"] == 0
    assert _exists(path)

    collector.mark(dry_run=False)
    assert _labels(conn, source.database)[path][1] > first_mark


def test_restore_dry_run_and_subsets(schemas, connection_by_backend, prefix, backend):
    source, target = schemas
    conn = source.connection
    first = _orphan_blob(np.arange(94), rid=1)
    second = _orphan_blob(np.arange(95), rid=2)
    Gc2ObjectCopy.insert1(dict(rid=1, results=b"target object"))
    target_path = _stored(Gc2ObjectCopy, "results", 1)["path"]
    Gc2ObjectCopy.delete_quick()
    empty = dj.Schema(f"{prefix}_test_gc2_empty_{backend}", connection=connection_by_backend)
    try:
        assert not empty.connection.query(empty.connection.adapter.list_tables_sql(empty.database)).fetchall()
        collector = gc.GarbageCollector(source, target, empty, store="local")
        collector.mark(dry_run=False)
        assert set(_labels(conn, source.database)) == {first, second}
        assert set(_labels(conn, target.database)) == {target_path}

        report = collector.restore()  # dry run
        assert report["restored"] == 3 and report["dry_run"] is True
        assert len(_labels(conn, source.database)) == 2 and len(_labels(conn, target.database)) == 1

        report = collector.restore(dry_run=False, paths=[first])
        assert report["restored"] == 1
        assert set(_labels(conn, source.database)) == {second}

        report = collector.restore(dry_run=False, schemas=[target])
        assert report["restored"] == 1
        assert _labels(conn, target.database) == {} and set(_labels(conn, source.database)) == {second}

        with pytest.raises(DataJointError, match="not among the collector's schemas"):
            collector.restore(schemas=["some_other_schema"])
        with pytest.raises(DataJointError, match="not a unit path"):
            collector.restore(paths=["_hash/some_other_schema/" + "a" * 26])
        with pytest.raises(DataJointError, match="not a unit path"):
            collector.restore(paths=[second + ".manifest.json"])

        report = collector.restore(dry_run=False, schemas=[empty])
        assert report == {"restored": 0, "restored_bytes": 0, "claimed": 0, "errors": 0, "dry_run": False}
        assert not empty.connection.query(empty.connection.adapter.list_tables_sql(empty.database)).fetchall()
    finally:
        empty.drop(prompt=False)


# --------------------------------------------------------------------------- #
# guards
# --------------------------------------------------------------------------- #
def test_scan_through_replica_is_a_scan_error(schemas, monkeypatch):
    source, _ = schemas
    _orphan_blob(np.arange(96))
    replica_sql = "SELECT pg_is_in_recovery()" if source.connection.adapter.backend == "postgresql" else "@@global.read_only"
    original = gc_lock.GcSession.query

    def query(self, sql, args=()):
        if replica_sql in sql:
            return original(self, "SELECT 1", ())
        return original(self, sql, args)

    monkeypatch.setattr(gc_lock.GcSession, "query", query)
    collector = _collector(source)
    report = collector.collect()
    assert any("replica" in e for e in report["scan_errors"])
    for phase in (collector.mark, collector.purge):
        with pytest.raises(DataJointError, match="Refusing to"):
            phase(dry_run=False)
    assert collector.status()["pending"] == 0


@pytest.fixture
def limited_login(schemas, backend, db_creds_by_backend):
    """Open a MySQL connection of a new user with the given access; ``{db}`` names the source schema."""
    if backend != "mysql":
        pytest.skip("PostgreSQL lists every column and reports an unreadable table as a scan error")
    root = schemas[0].connection
    user = "djgc_limited"
    connections = []

    def login(*access):
        root.query(f"DROP USER IF EXISTS '{user}'@'%%'")
        root.query(f"CREATE USER '{user}'@'%%' IDENTIFIED BY '{user}'")
        for line in access:
            root.query(f"GRANT {line} TO '{user}'@'%%'")
        connections.append(dj.Connection(host=db_creds_by_backend["host"], user=user, password=user, backend="mysql"))
        return connections[-1]

    yield login
    for connection in connections:
        connection.close()
    root.query(f"DROP USER IF EXISTS '{user}'@'%%'")


def test_collection_needs_only_its_own_schemas(schemas, limited_login):
    """A user with access to the collected schema alone can collect it; its live files stay."""
    source, target = schemas
    Gc2Blob.insert([dict(rid=1, payload=np.arange(77)), dict(rid=2, payload=np.arange(78))])
    Gc2BlobCopy.insert1(dict(rid=1, payload=np.arange(77)))  # a file of schema B's own
    dead, live = (_stored(Gc2Blob, "payload", rid)["path"] for rid in (1, 2))
    other = _stored(Gc2BlobCopy, "payload", 1)["path"]
    (Gc2Blob & {"rid": 1}).delete_quick()

    connection = limited_login(f"ALL PRIVILEGES ON `{source.database}`.*")
    collector = _collector(dj.Schema(source.database, connection=connection, create_tables=False))
    report = collector.collect(dry_run=False, grace_seconds=0)
    assert report["scan_errors"] == [] and report["deleted"] == 1
    assert not _exists(dead) and _exists(live) and _exists(other)


def test_schema_read_in_part_keeps_files(schemas, limited_login):
    """
    A schema that the connection cannot read in full is a scan error, and no file is deleted.

    MySQL's catalog leaves out what the user cannot read, so the references of
    the unreadable tables would be missing without an error.
    """
    source, target = schemas
    Gc2Blob.insert1(dict(rid=1, payload=np.arange(77)))
    path = _stored(Gc2Blob, "payload", 1)["path"]
    _share_files(Gc2BlobCopy, Gc2Blob)  # schema B now references the file in schema A's section

    def refused(connection, unread, **kwargs):
        collector = _collector(dj.Schema(source.database, connection=connection, create_tables=False), **kwargs)
        errors = collector.collect()["scan_errors"]
        assert len(errors) == 1 and errors[0].startswith(f"references({unread.database}): the connection cannot read every")
        for _ in range(2):  # the first run would label the file, the second delete it
            with pytest.raises(DataJointError, match="cannot read every table of the schema"):
                collector.collect(dry_run=False, grace_seconds=0)
        assert _exists(path)

    # the collected schema: every privilege except reading, which two tables have
    refused(
        limited_login(
            f"INSERT, UPDATE, DELETE, CREATE ON `{source.database}`.*",
            f"SELECT ON {Gc2Object.full_table_name}",
            f"SELECT ON `{source.database}`.`~gc_mark`",
        ),
        source,
    )
    # a schema named in reference_schemas
    (Gc2Blob & {"rid": 1}).delete_quick()
    own = f"ALL PRIVILEGES ON `{source.database}`.*"
    refused(limited_login(own), target, reference_schemas=[target.database])

    connection = limited_login(own, f"SELECT ON `{target.database}`.*")
    collector = _collector(
        dj.Schema(source.database, connection=connection, create_tables=False), reference_schemas=[target.database]
    )
    report = collector.collect(dry_run=False, grace_seconds=0)
    assert report["scan_errors"] == [] and report["deleted"] == 0
    assert _exists(path)


def test_phase_inside_transaction_raises(schemas):
    source, _ = schemas
    collector = _collector(source)
    source.connection.start_transaction()
    try:
        for phase in ("mark", "purge", "restore", "collect"):
            with pytest.raises(DataJointError, match="transaction open"):
                getattr(collector, phase)(dry_run=False)
    finally:
        source.connection.cancel_transaction()


def test_young_temporary_files_survive(schemas):
    source, _ = schemas
    conn = source.connection
    Gc2Object.insert1(dict(rid=1, results=b"live"))
    root = Path(conn._config.get_store_spec("local")["location"])
    folder = (root / _stored(Gc2Object, "results", 1)["path"]).parent
    young = folder / ".0123456789abcdef.tmp"
    old = folder / ".fedcba9876543210.tmp"
    young.write_bytes(b"in progress")
    old.write_bytes(b"abandoned")
    ten_days_ago = time.time() - 10 * 24 * 3600
    os.utime(old, (ten_days_ago, ten_days_ago))

    collector = _collector(source)
    report = collector.collect()
    assert report["temp_files_removed"] == 1
    assert not any(".tmp" in p for p in report["orphaned_schema_paths"])
    assert old.exists()

    report = collector.mark(dry_run=False)
    assert report["temp_files_removed"] == 1 and report["marked"] == 0
    assert young.exists() and not old.exists()
    assert _labels(conn, source.database) == {}


def test_collect_jobs_tables(schemas):
    source, _ = schemas
    conn = source.connection
    q = conn.adapter.quote_identifier
    db = q(source.database)
    for name in ("__real", "~~real", "~~ghost"):
        conn.query(f"CREATE TABLE {db}.{q(name)} ({q('x')} INTEGER)")
    try:
        report = gc.collect_jobs_tables(source)
        assert report["dry_run"] is True and report["dropped"] == 0
        assert [n.split(".")[-1].strip('`"') for n in report["orphaned"]] == ["~~ghost"]

        report = gc.collect_jobs_tables(source, dry_run=False)
        assert report["dropped"] == 1 and report["errors"] == 0
        names = {r[0] for r in conn.query(conn.adapter.list_tables_sql(source.database)).fetchall()}
        assert "~~ghost" not in names and "~~real" in names
    finally:
        for name in ("__real", "~~real", "~~ghost"):
            conn.query(f"DROP TABLE IF EXISTS {db}.{q(name)}")
