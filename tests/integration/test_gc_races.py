"""
Interleavings that break two-phase garbage collection (adversarial review).

Each test states the rule of the garbage collection specification it checks.
They reuse the tables, fixtures and helpers of ``test_gc_two_phase``.
"""

# ruff: noqa: F811 - the imported fixtures are requested by name

import threading
import time

import numpy as np
import pytest

import datajoint as dj
from datajoint import gc
from datajoint.errors import DataJointError

from .test_gc_two_phase import (  # noqa: F401, F811 - fixtures are used by name
    Gc2Blob,
    Gc2BlobOther,
    Gc2Object,
    _collector,
    _exists,
    _kill,
    _labels,
    _orphan_blob,
    _session_id,
    _set_label,
    _stopped_purge,
    _stored,
    other,
    schemas,
    settle,
)

pytestmark = [
    pytest.mark.filterwarnings("ignore:grace_seconds=0"),
    pytest.mark.requires_server(reason="garbage collection does not run on an in-memory database"),
]


def test_purge_of_another_store_keeps_a_claimed_label_it_has_no_files_for(schemas, settle):
    """
    Spec: "A label shared by two stores and claimed by one: a purge of the other
    store leaves it claimed." Here the other store holds no file at the path.
    """
    source, _ = schemas
    conn = source.connection
    payload = np.arange(81)
    Gc2BlobOther.insert1(dict(rid=1, payload=payload))  # file only in local2
    path = _stored(Gc2BlobOther, "payload", 1)["path"]
    Gc2BlobOther.delete_quick()
    assert _exists(path, "local2") and not _exists(path, "local")

    collector2 = _collector(source, store="local2")
    collector2.mark(dry_run=False)
    _stopped_purge(collector2)  # local2's purge claimed the label and stopped
    assert _labels(conn, source.database)[path][0] is True

    _collector(source, store="local").purge(dry_run=False, grace_seconds=0)
    assert path in _labels(conn, source.database), "a purge of store local removed local2's claim"


def test_purge_of_another_store_keeps_an_unclaimed_label_it_has_no_files_for(schemas):
    """A purge of a store that holds none of a unit's files must not remove the label another store's mark set."""
    source, _ = schemas
    conn = source.connection
    Gc2BlobOther.insert1(dict(rid=1, payload=np.arange(82)))
    path = _stored(Gc2BlobOther, "payload", 1)["path"]
    Gc2BlobOther.delete_quick()

    _collector(source, store="local2").mark(dry_run=False)
    _collector(source, store="local").purge(dry_run=False, grace_seconds=0)
    assert path in _labels(conn, source.database), "a purge of store local removed local2's label"


def test_claim_is_not_lost_to_a_concurrent_unlabel(schemas, settle):
    """
    Purge of local2 re-reads an unclaimed label and claims it; between the two,
    a purge of local (which references the same path) deletes the unclaimed
    label without the lock (step 3). The claim must not silently miss: with no
    claim recorded, the purge must leave the unit's files alone.
    """
    source, _ = schemas
    payload = np.arange(83)
    Gc2BlobOther.insert1(dict(rid=1, payload=payload))
    path = _stored(Gc2BlobOther, "payload", 1)["path"]
    Gc2BlobOther.delete_quick()
    Gc2Blob.insert1(dict(rid=1, payload=payload))  # same path, referenced in local

    collector2 = _collector(source, store="local2")
    collector2.mark(dry_run=False)
    real_claim = collector2._claim_label
    claims = []

    def claim_after_unlabel(session, database, digest):
        _collector(source, store="local").purge(dry_run=False, grace_seconds=0)
        claims.append(real_claim(session, database, digest))
        return claims[-1]

    deletes = []
    collector2._claim_label = claim_after_unlabel
    collector2._hooks["before_delete"] = lambda c, **info: deletes.append(info["path"])
    report = collector2.purge(dry_run=False, grace_seconds=0)
    assert claims == [False], "the claim found the label already removed"
    assert deletes == [] and report["deleted"] == 0, "the purge went on to delete with no claim recorded"
    assert _exists(path, "local2") and _exists(path, "local")


def test_metadata_insert_of_a_purged_folder_object_raises(schemas, tmp_path):
    """
    Spec: an <object> metadata insert "raises if the object does not exist";
    "a finished purge leaves nothing". Purge leaves empty folders on a local
    store, and the existence check accepts the empty folder.
    """
    source, _ = schemas
    folder = tmp_path / "results.zarr"
    folder.mkdir()
    (folder / "a.bin").write_bytes(b"a" * 10)
    (folder / "b.bin").write_bytes(b"b" * 10)
    Gc2Object.insert1(dict(rid=1, results=str(folder)))
    meta = _stored(Gc2Object, "results", 1)
    Gc2Object.delete_quick()
    collector = _collector(source)
    collector.mark(dry_run=False)
    report = collector.purge(dry_run=False, grace_seconds=0)
    assert report["deleted"] >= 2

    with pytest.raises(DataJointError, match="does not exist"):
        Gc2Object.insert1(dict(rid=2, results=meta))


def test_long_store_listing_does_not_end_the_collector_session(schemas, monkeypatch):
    """
    The idle limit (2 x settle) must not end the collector's session while it
    walks the store, which issues no statements on that session.
    """
    source, _ = schemas
    _orphan_blob(np.arange(84))
    monkeypatch.setattr(gc, "IDLE_LIMIT_SECONDS", 2)
    collector = _collector(source)
    real_list = collector.list_hash_paths

    def slow_list(*args, **kwargs):
        time.sleep(4)  # a large store takes longer to walk than the idle limit
        return real_list(*args, **kwargs)

    collector.list_hash_paths = slow_list
    report = collector.mark(dry_run=False)
    assert report["marked"] >= 1


def test_hash_write_after_server_dropped_the_clearing_session(schemas, other):
    """
    The server ends an idle clearing session (wait_timeout, a proxy, an admin).
    No lock was held, so reopening it is safe; the next write must not fail.
    """
    source, _ = schemas
    Gc2Blob.insert1(dict(rid=1, payload=np.arange(85)))
    session = source.connection._gc_session()
    _kill(other, _session_id(session))
    Gc2Blob.insert1(dict(rid=2, payload=np.arange(86)))
    assert len(Gc2Blob()) == 2


def test_stray_delete_after_timeout_does_not_remove_a_reused_file(schemas, settle):
    """
    A delete call that outlives its deadline is still running when purge
    releases the lock. A hash write then waits the settle time, finds the file,
    skips the upload and commits; the stray call lands afterwards.
    """
    source, _ = schemas
    payload = np.arange(87)
    path = _orphan_blob(payload)
    collector = _collector(source)
    collector.mark(dry_run=False)
    fs = collector.backend.fs
    real_rm = fs.rm_file
    landed = threading.Event()

    def slow_rm(full_path):
        time.sleep(4 * settle)  # the store client's own timeouts allow this long
        real_rm(full_path)
        landed.set()

    fs.rm_file = slow_rm
    try:
        report = collector.purge(dry_run=False, grace_seconds=0)
        assert report["errors"] == 1
        Gc2Blob.insert1(dict(rid=2, payload=payload))  # waits the settle time, finds the file
        assert landed.wait(10)
    finally:
        del fs.rm_file
    assert _exists(path), "the committed row's file was deleted by the stray call"
    np.testing.assert_array_equal((Gc2Blob & "rid=2").fetch1("payload"), payload)


# --------------------------------------------------------------------------- #
# Review follow-ups
# --------------------------------------------------------------------------- #
class Gc2ObjectOther(dj.Entry):
    definition = """
    rid : int32
    ---
    results : <object@local2>
    """


class Gc2BlobFlat(dj.Entry):
    definition = """
    rid : int32
    ---
    payload : <blob@flat>
    """


def test_object_root_claimed_through_another_store_keeps_its_claim(schemas, settle):
    """
    An object root labeled and claimed through store local2 only: a purge of
    store local, which holds no file of it, leaves the claim, and a metadata
    insert of the root still raises.
    """
    source, _ = schemas
    conn = source.connection
    source(Gc2ObjectOther)
    Gc2ObjectOther.insert1(dict(rid=1, results=b"in local2 only"))
    meta = _stored(Gc2ObjectOther, "results", 1)
    Gc2ObjectOther.delete_quick()
    assert _exists(meta["path"], "local2") and not _exists(meta["path"], "local")

    collector2 = _collector(source, store="local2")
    collector2.mark(dry_run=False)
    _stopped_purge(collector2)  # claimed, files still in local2
    assert _labels(conn, source.database)[meta["path"]][0] is True

    report = _collector(source, store="local").purge(dry_run=False, grace_seconds=0)
    assert report["missing"] == 1 and report["deleted"] == 0
    assert _labels(conn, source.database)[meta["path"]][0] is True
    with pytest.raises(DataJointError, match="interrupted"):
        Gc2ObjectOther.insert1(dict(rid=2, results=meta))

    # local2's own purge finishes the deletion.
    report = collector2.purge(dry_run=False, grace_seconds=0)
    assert report["deleted"] >= 1 and _labels(conn, source.database) == {}


def test_empty_hash_prefix_label_of_referenced_file_is_removed(schemas, tmp_path_factory):
    """
    With hash_prefix="" (``{schema}/{hash}``), a label on a referenced hash file
    is removed by purge, and the file survives.
    """
    source, _ = schemas
    conn = source.connection
    dj.config.stores["flat"] = dict(protocol="file", location=str(tmp_path_factory.mktemp("flat")), hash_prefix="")
    source(Gc2BlobFlat)
    payload = np.arange(91)
    Gc2BlobFlat.insert1(dict(rid=1, payload=payload))
    path = _stored(Gc2BlobFlat, "payload", 1)["path"]
    assert path.startswith(f"{source.database}/")
    _set_label(conn, source.database, path)  # as a mark run with the wrong configuration would

    report = _collector(source, store="flat").purge(dry_run=False, grace_seconds=0)
    assert report["unmarked"] == 1 and report["deleted"] == 0
    assert path not in _labels(conn, source.database)
    assert _exists(path, "flat")
    np.testing.assert_array_equal((Gc2BlobFlat & "rid=1").fetch1("payload"), payload)


def _create_raw_table(conn, database, comment):
    """A table not declared through DataJoint, with one longblob/bytea column carrying a codec comment."""
    q = conn.adapter.quote_identifier
    full = f"{q(database)}.{q('raw_adapted')}"
    if conn.adapter.backend == "postgresql":
        conn.query(f"CREATE SCHEMA IF NOT EXISTS {q(database)}")
        conn.query(f"CREATE TABLE {full} (id integer PRIMARY KEY, v bytea)")
        conn.query(f"COMMENT ON COLUMN {full}.{q('v')} IS %s", (comment,))
        conn.query(f"INSERT INTO {full} VALUES (1, %s)", (b"\x00\x01opaque",))
    else:
        conn.query(f"CREATE DATABASE IF NOT EXISTS {q(database)}")
        conn.query(f"CREATE TABLE {full} (id int PRIMARY KEY, v longblob COMMENT %s)", (comment,))
        conn.query(f"INSERT INTO {full} VALUES (1, %s)", (b"\x00\x01opaque",))


def _drop_raw_schema(conn, database):
    q = conn.adapter.quote_identifier
    if conn.adapter.backend == "postgresql":
        conn.query(f"DROP SCHEMA IF EXISTS {q(database)} CASCADE")
    else:
        conn.query(f"DROP DATABASE IF EXISTS {q(database)}")


def test_unregistered_codec_in_a_binary_column_does_not_block_mark(schemas, prefix, backend):
    """
    A column whose comment names a codec not registered here, in a column that
    cannot hold store metadata (a 0.14 adapted attribute, or another project's
    plugin codec on a blob), is skipped by the scan instead of failing it.
    """
    source, _ = schemas
    conn = source.connection
    third = f"{prefix}_test_gc2_raw_{backend}"
    _drop_raw_schema(conn, third)
    _create_raw_table(conn, third, ":<no_such_codec_here>: adapted attribute")
    try:
        _orphan_blob(np.arange(92))
        report = _collector(source, reference_schemas=[third]).mark(dry_run=False)
        assert report["scan_errors"] == [] and report["marked"] >= 1
    finally:
        _drop_raw_schema(conn, third)


def test_unregistered_codec_in_a_json_column_is_a_scan_error(schemas, prefix, backend):
    """An unregistered codec on a column that can hold store metadata still blocks mark."""
    source, _ = schemas
    conn = source.connection
    q = conn.adapter.quote_identifier
    third = f"{prefix}_test_gc2_rawjson_{backend}"
    _drop_raw_schema(conn, third)
    full = f"{q(third)}.{q('raw_json')}"
    comment = ":<no_such_codec_here@local>: plugin value"
    if backend == "postgresql":
        conn.query(f"CREATE SCHEMA {q(third)}")
        conn.query(f"CREATE TABLE {full} (id integer PRIMARY KEY, v jsonb)")
        conn.query(f"COMMENT ON COLUMN {full}.{q('v')} IS %s", (comment,))
    else:
        conn.query(f"CREATE DATABASE {q(third)}")
        conn.query(f"CREATE TABLE {full} (id int PRIMARY KEY, v json COMMENT %s)", (comment,))
    conn.query(f"INSERT INTO {full} VALUES (1, %s)", ('{"path": "x", "store": "local"}',))
    try:
        with pytest.raises(DataJointError, match="scan error"):
            _collector(source, reference_schemas=[third]).mark(dry_run=False)
    finally:
        _drop_raw_schema(conn, third)
