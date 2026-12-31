"""
Write-side rules of two-phase garbage collection, on MySQL and PostgreSQL.

A write that reuses a store unit clears the unit's garbage collection label in
the ``~gc_mark`` table of the schema named by the unit's path, under the unit's
lock and on the connection's clearing session. See the garbage collection
specification, "Writes that reuse a unit".
"""

import json
import threading
import time

import numpy as np
import pytest

import datajoint as dj
from datajoint import gc_lock
from datajoint.hash_registry import get_store_backend
from datajoint.errors import DataJointError

pytestmark = pytest.mark.requires_server(reason="garbage collection does not run on an in-memory database")


class GcwBlob(dj.Entry):
    definition = """
    rid : int32
    ---
    payload : <blob@local>
    """


class GcwObject(dj.Entry):
    definition = """
    rid : int32
    ---
    results : <object@local>
    """


class GcwObjectCopy(dj.Entry):
    definition = """
    rid : int32
    ---
    results : <object@local>
    """


class GcwBlobCopy(dj.Entry):
    definition = """
    rid : int32
    ---
    payload : <blob@local>
    """


class GcwObjectTwin(dj.Entry):
    definition = """
    rid : int32
    ---
    results : <object@local>
    """


class GcwBlobTwin(dj.Entry):
    definition = """
    rid : int32
    ---
    payload : <blob@local>
    """


class GcwPlain(dj.Entry):
    definition = """
    -> GcwObject
    ---
    note : varchar(32)
    """


_PROBE_SEEN = {}


class GcwContextProbe(dj.Codec):
    name = "gcw_context_probe"

    def get_dtype(self, is_store):
        return "<blob@>" if is_store else "<blob>"

    def encode(self, value, *, key=None, context=None, store_name=None):
        _PROBE_SEEN.update(context or {})
        return value

    def decode(self, stored, *, key=None, context=None):
        return stored


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def _stored(table, attr, **restriction):
    """The raw stored metadata dict of one row's attribute, read without decoding."""
    conn = table.connection
    q = conn.adapter.quote_identifier
    sql = f"SELECT {q(attr)} FROM {table.full_table_name}"
    if restriction:
        sql += " WHERE " + " AND ".join(f"{q(k)} = {int(v)}" for k, v in restriction.items())
    value = conn.query(sql).fetchone()[0]
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def _set_label(conn, database, path, *, claimed=False, marked_at=1, size=0):
    table = gc_lock.gc_mark_table_name(conn.adapter, database)
    conn.query(
        f"INSERT INTO {table} (path_hash, path, marked_at, claimed, size) VALUES (%s, %s, %s, %s, %s)",
        (gc_lock.path_hash(path), path, marked_at, bool(claimed), size),
    )


def _labels(conn, database):
    table = gc_lock.gc_mark_table_name(conn.adapter, database)
    return {row[0]: bool(row[1]) for row in conn.query(f"SELECT path, claimed FROM {table}").fetchall()}


def _new_connection(creds):
    return dj.Connection(host=creds["host"], user=creds["user"], password=creds["password"], backend=creds["backend"])


@pytest.fixture
def settle(monkeypatch):
    """A short settle time, so claimed-label waits and lock timeouts are quick."""
    monkeypatch.setattr(gc_lock, "SETTLE_SECONDS", 1)
    return 1


@pytest.fixture
def schemas(connection_by_backend, backend, prefix, mock_stores):
    """Two schemas on one connection: a source and a copy target."""
    dj.config.stores["default"] = "local"  # restored by mock_stores
    context = {
        cls.__name__: cls for cls in (GcwBlob, GcwObject, GcwObjectCopy, GcwBlobCopy, GcwObjectTwin, GcwBlobTwin, GcwPlain)
    }
    source = dj.Schema(f"{prefix}_test_gcw_src_{backend}", context=context, connection=connection_by_backend)
    target = dj.Schema(f"{prefix}_test_gcw_dst_{backend}", context=context, connection=connection_by_backend)
    source(GcwBlob)
    source(GcwObject)
    source(GcwPlain)
    source(GcwObjectTwin)
    source(GcwBlobTwin)
    target(GcwObjectCopy)
    target(GcwBlobCopy)
    yield source, target
    target.drop(prompt=False)
    source.drop(prompt=False)


# --------------------------------------------------------------------------- #
# settings and context
# --------------------------------------------------------------------------- #
def test_grace_seconds_setting_default():
    assert dj.config["gc.grace_seconds"] == 604800
    assert dj.settings.ENV_VAR_MAPPING["gc.grace_seconds"] == "DJ_GC_GRACE_SECONDS"


def test_encode_context_carries_connection(schemas):
    source, _ = schemas
    seen = _PROBE_SEEN
    seen.clear()

    class GcwProbe(dj.Entry):
        definition = """
        rid : int32
        ---
        value : <gcw_context_probe@local>
        """

    source(GcwProbe, context={"GcwProbe": GcwProbe})
    GcwProbe.insert1(dict(rid=1, value=np.arange(3)))
    assert seen["connection"] is source.connection
    assert seen["schema"] == source.database
    # The hash file went through put_hash on the same connection
    assert (GcwProbe & "rid=1").fetch1("value").tolist() == [0, 1, 2]


# --------------------------------------------------------------------------- #
# ~gc_mark
# --------------------------------------------------------------------------- #
def test_gc_mark_created_with_first_table_and_hidden(schemas):
    source, _ = schemas
    conn = source.connection
    assert conn.query(conn.adapter.get_table_info_sql(source.database, "~gc_mark")).fetchone() is not None
    assert "~gc_mark" not in source.list_tables()
    assert not any("gc_mark" in name for name in source.list_tables())
    diagram = dj.Diagram(source)
    assert not any("gc_mark" in node.full_table_name for node in diagram)
    assert _labels(conn, source.database) == {}


# --------------------------------------------------------------------------- #
# hash-addressed writes
# --------------------------------------------------------------------------- #
def test_put_hash_requires_connection():
    from datajoint.hash_registry import put_hash

    with pytest.raises(DataJointError, match="connection"):
        put_hash(b"data", schema_name="any_schema")


def test_hash_write_clears_label(schemas):
    source, _ = schemas
    conn = source.connection
    payload = np.arange(50)
    GcwBlob.insert1(dict(rid=1, payload=payload))
    path = _stored(GcwBlob, "payload", rid=1)["path"]
    _set_label(conn, source.database, path)
    assert path in _labels(conn, source.database)

    GcwBlob.insert1(dict(rid=2, payload=payload))  # same contents, same file

    assert _stored(GcwBlob, "payload", rid=2)["path"] == path
    assert path not in _labels(conn, source.database)


def test_update1_clears_label(schemas):
    source, _ = schemas
    conn = source.connection
    GcwBlob.insert1(dict(rid=1, payload=np.arange(5)))
    GcwBlob.insert1(dict(rid=2, payload=np.arange(6)))
    path = _stored(GcwBlob, "payload", rid=2)["path"]
    _set_label(conn, source.database, path)

    GcwBlob.update1(dict(rid=1, payload=np.arange(6)))

    assert _stored(GcwBlob, "payload", rid=1)["path"] == path
    assert path not in _labels(conn, source.database)


def test_claimed_hash_label_waits_settle_and_reuploads(schemas, settle):
    source, _ = schemas
    conn = source.connection
    payload = np.arange(77)
    GcwBlob.insert1(dict(rid=1, payload=payload))
    meta = _stored(GcwBlob, "payload", rid=1)
    path = meta["path"]
    backend = get_store_backend(meta["store"], config=conn._config)
    # A purge stopped after claiming the file and deleting it
    (GcwBlob & "rid=1").delete_quick()
    backend.remove(path)
    _set_label(conn, source.database, path, claimed=True)

    start = time.monotonic()
    GcwBlob.insert1(dict(rid=2, payload=payload))
    elapsed = time.monotonic() - start

    assert elapsed >= settle
    assert path not in _labels(conn, source.database)
    assert backend.exists(path)
    np.testing.assert_array_equal((GcwBlob & "rid=2").fetch1("payload"), payload)


def test_hash_write_waits_for_lock_then_fails(schemas, settle, db_creds_by_backend):
    """A write waits up to three times the settle time for a unit lock held elsewhere."""
    source, _ = schemas
    payload = np.arange(91)
    GcwBlob.insert1(dict(rid=1, payload=payload))
    path = _stored(GcwBlob, "payload", rid=1)["path"]
    other = _new_connection(db_creds_by_backend)
    try:
        holder = other._gc_session()
        digest = gc_lock.path_hash(path)
        assert gc_lock.acquire_lock(holder, digest, 0)
        start = time.monotonic()
        with pytest.raises(DataJointError, match="Timed out waiting for the garbage collection lock"):
            GcwBlob.insert1(dict(rid=2, payload=payload))
        assert time.monotonic() - start >= 3 * settle - 0.2
        assert len(GcwBlob & "rid=2") == 0

        # Released in time: the write proceeds once the lock is free
        timer = threading.Timer(0.5, gc_lock.release_lock, args=(holder, digest))
        timer.start()
        GcwBlob.insert1(dict(rid=2, payload=payload))
        timer.join()
        assert len(GcwBlob & "rid=2") == 1
    finally:
        other.close()


def test_clear_commits_independently_of_open_transaction(schemas, db_creds_by_backend):
    """The clear is visible to other sessions while the insert's transaction is open, and survives its rollback."""
    source, _ = schemas
    conn = source.connection
    payload = np.arange(33)
    GcwBlob.insert1(dict(rid=1, payload=payload))
    path = _stored(GcwBlob, "payload", rid=1)["path"]
    _set_label(conn, source.database, path)

    observer = _new_connection(db_creds_by_backend)
    try:
        conn.start_transaction()
        try:
            GcwBlob.insert1(dict(rid=2, payload=payload))
            # Seen from another session before the insert commits
            assert path not in _labels(observer, source.database)
            # The insert itself is not visible yet
            q = observer.adapter.quote_identifier
            count = observer.query(f"SELECT COUNT(*) FROM {GcwBlob.full_table_name} WHERE {q('rid')} = 2").fetchone()[0]
            assert count == 0
        finally:
            conn.cancel_transaction()
        assert len(GcwBlob & "rid=2") == 0
        # A rollback leaves the unit unlabeled; the next mark run labels it again
        assert path not in _labels(observer, source.database)
    finally:
        observer.close()


def test_clearing_session_reopens_after_loss(schemas):
    source, _ = schemas
    conn = source.connection
    GcwBlob.insert1(dict(rid=1, payload=np.arange(4)))
    first = conn._gc_session()
    first.close()  # as if the server dropped it
    path = _stored(GcwBlob, "payload", rid=1)["path"]
    _set_label(conn, source.database, path)
    GcwBlob.insert1(dict(rid=2, payload=np.arange(4)))
    assert conn._gc_session() is not first
    assert path not in _labels(conn, source.database)


def test_hash_write_without_gc_mark_table(schemas):
    """A schema without ~gc_mark has no labels: the write proceeds."""
    source, _ = schemas
    conn = source.connection
    conn.query(f"DROP TABLE {gc_lock.gc_mark_table_name(conn.adapter, source.database)}")
    GcwBlob.insert1(dict(rid=1, payload=np.arange(8)))
    assert len(GcwBlob()) == 1


# --------------------------------------------------------------------------- #
# <object> values given as metadata
# --------------------------------------------------------------------------- #
def test_object_metadata_insert_clears_label(schemas):
    source, _ = schemas
    conn = source.connection
    GcwObject.insert1(dict(rid=1, results=b"object contents"))
    meta = _stored(GcwObject, "results", rid=1)
    _set_label(conn, source.database, meta["path"])

    GcwObject.insert1(dict(rid=2, results=meta))

    assert meta["path"] not in _labels(conn, source.database)
    assert (GcwObject & "rid=2").fetch1("results").read() == b"object contents"


def test_object_metadata_insert_of_claimed_root_raises(schemas):
    source, _ = schemas
    conn = source.connection
    GcwObject.insert1(dict(rid=1, results=b"partly deleted"))
    meta = _stored(GcwObject, "results", rid=1)
    _set_label(conn, source.database, meta["path"], claimed=True)

    with pytest.raises(DataJointError, match="interrupted"):
        GcwObject.insert1(dict(rid=2, results=meta))

    assert _labels(conn, source.database) == {meta["path"]: True}
    assert len(GcwObject & "rid=2") == 0


def test_object_metadata_insert_of_missing_object_raises(schemas):
    source, _ = schemas
    GcwObject.insert1(dict(rid=1, results=b"to be removed"))
    meta = _stored(GcwObject, "results", rid=1)
    get_store_backend(meta["store"], config=source.connection._config).remove(meta["path"])

    with pytest.raises(DataJointError, match="does not exist"):
        GcwObject.insert1(dict(rid=2, results=meta))
    assert len(GcwObject & "rid=2") == 0


def test_unit_schema_of_paths():
    """The schema named by a unit path; a path under a partition pattern carries no label."""
    spec = {"hash_prefix": "_hash", "schema_prefix": "_schema"}
    assert gc_lock.unit_schema("_schema/subject=1/lab/t/f_tok", spec) is None
    assert gc_lock.unit_schema("_schema/lab/t/subject=1/f_tok", spec) == "lab"
    assert gc_lock.unit_schema("_hash/lab/ab/cd/hash", spec) == "lab"
    assert gc_lock.unit_schema("lab/t/subject=1/f_tok", {"hash_prefix": "_hash", "schema_prefix": ""}) == "lab"
    assert gc_lock.unit_schema("elsewhere/file.dat", spec) is None


def test_unit_schema_with_equals_in_the_schema_name():
    """A schema name may contain "="; only its schema-addressed section is unlabeled, like a partition folder."""
    h = "jqlotyk3mrdu4s2wxirlwf72vy"
    spec = {"hash_prefix": "_hash", "schema_prefix": "_schema"}
    assert gc_lock.unit_schema(f"_hash/a=b/{h}", spec) == "a=b"
    assert gc_lock.unit_schema(f"_hash/a=b/ab/cd/{h}", spec) == "a=b"
    assert gc_lock.unit_schema("_schema/a=b/t/k=1/f_tok", spec) is None
    assert gc_lock.unit_schema(f"a=b/{h}", {"hash_prefix": "", "schema_prefix": "_schema"}) == "a=b"
    # With both prefixes empty, the hash section can hold partition folders too.
    root = {"hash_prefix": "", "schema_prefix": ""}
    assert gc_lock.unit_schema(f"a=b/{h}", root) is None
    assert gc_lock.unit_schema(f"lab/{h}", root) == "lab"


# --------------------------------------------------------------------------- #
# insert(query_expression)
# --------------------------------------------------------------------------- #
def test_copy_clears_labels(schemas, backend):
    """On PostgreSQL, a copy clears the copied units' labels."""
    source, _ = schemas
    conn = source.connection
    GcwObject.insert1(dict(rid=1, results=b"copied object"))
    GcwBlob.insert1(dict(rid=1, payload=np.arange(12)))
    object_path = _stored(GcwObject, "results", rid=1)["path"]
    blob_path = _stored(GcwBlob, "payload", rid=1)["path"]
    _set_label(conn, source.database, object_path)
    _set_label(conn, source.database, blob_path)

    GcwObjectTwin.insert(GcwObject)
    GcwBlobTwin.insert(GcwBlob)

    assert len(GcwObjectTwin()) == 1 and len(GcwBlobTwin()) == 1
    labels = _labels(conn, source.database)
    if backend == "postgresql":
        assert labels == {}
    else:
        # MySQL relies on InnoDB's shared locks on the source rows instead
        assert set(labels) == {object_path, blob_path}


def test_copy_of_claimed_unit_raises_and_rolls_back(schemas, backend):
    source, _ = schemas
    conn = source.connection
    GcwObject.insert1(dict(rid=1, results=b"claimed object"))
    path = _stored(GcwObject, "results", rid=1)["path"]
    _set_label(conn, source.database, path, claimed=True)
    if backend != "postgresql":
        pytest.skip("MySQL copies rely on InnoDB source-row locks, not label checks")

    with pytest.raises(DataJointError, match="interrupted"):
        GcwObjectTwin.insert(GcwObject)
    assert len(GcwObjectTwin()) == 0
    assert _labels(conn, source.database) == {path: True}

    # Inside a caller's transaction, the copy alone is undone: the caller may handle the error and commit
    with conn.transaction:
        GcwBlob.insert1(dict(rid=1, payload=np.arange(3)))
        with pytest.raises(DataJointError, match="interrupted"):
            GcwObjectTwin.insert(GcwObject)
        GcwBlob.insert1(dict(rid=2, payload=np.arange(3)))
    assert len(GcwObjectTwin()) == 0
    assert len(GcwBlob()) == 2


def test_copy_from_outer_join_on_postgresql(schemas, backend):
    source, _ = schemas
    if backend != "postgresql":
        pytest.skip("RETURNING applies to PostgreSQL")
    GcwObject.insert([dict(rid=1, results=b"one"), dict(rid=2, results=b"two")])
    GcwPlain.insert1(dict(rid=1, note="only one"))
    GcwObjectTwin.insert((GcwObject.join(GcwPlain, left=True)).proj("results"))
    assert len(GcwObjectTwin()) == 2


def test_copy_at_read_committed_raises_on_mysql(schemas, backend):
    source, _ = schemas
    if backend != "mysql":
        pytest.skip("The isolation level check applies to MySQL")
    conn = source.connection
    GcwObject.insert1(dict(rid=1, results=b"copied at read committed"))
    conn.query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
    try:
        with pytest.raises(DataJointError, match="REPEATABLE READ"):
            GcwObjectTwin.insert(GcwObject)
        assert len(GcwObjectTwin()) == 0
        # A copy without store-backed columns is not affected
        GcwPlain.insert1(dict(rid=1, note="x"))
    finally:
        conn.query("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    GcwObjectTwin.insert(GcwObject)
    assert len(GcwObjectTwin()) == 1


def test_copy_in_transaction_set_to_read_committed_raises_on_mysql(schemas, backend):
    """SET TRANSACTION (next transaction only) then a transaction: the level checked is the transaction's."""
    source, _ = schemas
    if backend != "mysql":
        pytest.skip("The isolation level check applies to MySQL")
    conn = source.connection
    GcwObject.insert1(dict(rid=1, results=b"copied in a read committed transaction"))
    assert str(conn.query("SELECT @@transaction_isolation").fetchone()[0]).upper() == "REPEATABLE-READ"
    conn.query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
    conn.start_transaction()
    try:
        with pytest.raises(DataJointError, match="REPEATABLE READ"):
            GcwObjectTwin.insert(GcwObject)
    finally:
        conn.cancel_transaction()
    assert len(GcwObjectTwin()) == 0


def test_copy_outside_transaction_runs_at_the_checked_level_on_mysql(schemas, backend):
    """
    A pending SET TRANSACTION (next transaction only) does not apply to a copy
    made outside a transaction: the copy runs in its own transaction at the
    session's level, which was checked.
    """
    source, _ = schemas
    if backend != "mysql":
        pytest.skip("The isolation level check applies to MySQL")
    conn = source.connection
    GcwObject.insert1(dict(rid=1, results=b"copied after set transaction"))
    seen = []
    real_query = conn.query

    def spy(sql, *args, **kwargs):
        seen.append(sql)
        return real_query(sql, *args, **kwargs)

    conn.query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
    conn.query = spy
    try:
        GcwObjectTwin.insert(GcwObject)
    finally:
        del conn.query
    assert "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" in seen
    assert len(GcwObjectTwin()) == 1


def test_copy_survives_a_purge_while_it_is_open(schemas, backend, db_creds_by_backend):
    """The source row is deleted and an expired label purged before the copy commits: the file stays."""
    source, _ = schemas
    conn = source.connection
    GcwObject.insert1(dict(rid=1, results=b"copied object"))
    path = _stored(GcwObject, "results", rid=1)["path"]
    _set_label(conn, source.database, path)
    other = _new_connection(db_creds_by_backend)
    try:
        delete = f"DELETE FROM {GcwObject.full_table_name}"
        with conn.transaction:
            GcwObjectTwin.insert(GcwObject)
            if backend == "mysql":  # the copy holds a lock on the source row
                other.query("SET SESSION innodb_lock_wait_timeout = 1")
                with pytest.raises(Exception, match="Lock wait timeout"):
                    other.query(delete)
            else:
                other.query(delete)
            collector = dj.gc.GarbageCollector(dj.Schema(source.database, connection=other), store="local")
            assert collector.collect(dry_run=False)["deleted"] == 0
        if backend == "mysql":
            other.query(delete)
        assert collector.collect(dry_run=False)["deleted"] == 0
        assert len(GcwObject()) == 0
        assert GcwObjectTwin.fetch1("results").read() == b"copied object"
    finally:
        other.close()


def test_hash_write_without_gc_mark_reads_no_missing_table(schemas, monkeypatch):
    """
    A write to a schema without ~gc_mark asks the catalog instead of reading
    the missing table, so the server logs no error; once the table exists, its
    existence is remembered and the label is read directly.
    """
    source, _ = schemas
    conn = source.connection
    conn.query(f"DROP TABLE {gc_lock.gc_mark_table_name(conn.adapter, source.database)}")
    conn._gc_mark_tables.discard(source.database)
    sent = []
    real_query = gc_lock.GcSession.query

    def spy(self, sql, args=()):
        sent.append(sql)
        return real_query(self, sql, args)

    monkeypatch.setattr(gc_lock.GcSession, "query", spy)
    GcwBlob.insert1(dict(rid=1, payload=np.arange(9)))
    assert not any(
        gc_lock.GC_MARK_TABLE in sql and "information_schema" not in sql and "to_regclass" not in sql for sql in sent
    )
    assert source.database not in conn._gc_mark_tables

    gc_lock.ensure_gc_mark_table(conn, source.database)
    path = _stored(GcwBlob, "payload", rid=1)["path"]
    _set_label(conn, source.database, path)
    GcwBlob.insert1(dict(rid=2, payload=np.arange(9)))
    assert path not in _labels(conn, source.database)
    assert source.database in conn._gc_mark_tables
    sent.clear()
    GcwBlob.insert1(dict(rid=3, payload=np.arange(9)))
    assert not any("to_regclass" in sql or "information_schema" in sql for sql in sent)


def test_unit_path_of_referenced_paths():
    spec = {"hash_prefix": "_hash", "schema_prefix": "_schema"}
    root = "_schema/db/tbl/id=1/results_abc"
    assert gc_lock.unit_path(root, spec) == root
    assert gc_lock.unit_path(root + "/", spec) == root
    assert gc_lock.unit_path(root + "/sub/file.bin", spec) == root
    assert gc_lock.unit_path(root + ".manifest.json", spec) == root
    hashed = "_hash/db/ab/cd/" + "a" * 26
    assert gc_lock.unit_path(hashed, spec) == hashed
    flat = {"hash_prefix": "", "schema_prefix": "_schema"}
    assert gc_lock.is_hash_path("db/" + "b" * 26, flat)
    assert gc_lock.is_hash_path("db/ab/cd/" + "b" * 26, flat)
    assert not gc_lock.is_hash_path("_schema/db/" + "b" * 26, flat)
    assert not gc_lock.is_hash_path("db/results_abc", flat)
    assert gc_lock.unit_path("db/ab/cd/" + "b" * 26, flat) == "db/ab/cd/" + "b" * 26


def test_object_metadata_insert_with_inner_path_clears_root_label(schemas, tmp_path):
    """A metadata path with a trailing slash clears the label of the object root."""
    source, _ = schemas
    conn = source.connection
    folder = tmp_path / "f.zarr"
    folder.mkdir()
    (folder / "a.bin").write_bytes(b"a")
    GcwObject.insert1(dict(rid=1, results=folder))
    meta = _stored(GcwObject, "results", rid=1)
    _set_label(conn, source.database, meta["path"])
    GcwObjectCopy.insert1(dict(rid=1, results={**meta, "path": meta["path"] + "/"}))
    assert meta["path"] not in _labels(conn, source.database)
