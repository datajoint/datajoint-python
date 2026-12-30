"""
Tests for garbage collection (gc.py).
"""

import json
from contextlib import ExitStack
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

import datajoint as dj
from datajoint import gc
from datajoint.builtin_codecs.object import ObjectCodec
from datajoint.codecs import get_codec
from datajoint.errors import DataJointError


@pytest.fixture(autouse=True)
def no_grace_period():
    """
    Collection runs in two phases: collect(dry_run=False) labels unreferenced
    units, then purges labels at least gc.grace_seconds old. With a zero grace
    period, one call deletes what it labels, as a 2.3 collect did; these tests
    check what is kept and what is deleted, not the timing.
    """
    original = dj.config["gc.grace_seconds"]
    dj.config["gc.grace_seconds"] = 0
    yield
    dj.config["gc.grace_seconds"] = original


class GcCustomObjectCodec(ObjectCodec):
    """A custom schema-addressed codec — a ``SchemaCodec`` subclass with a
    non-built-in name, mirroring the user's NetCDF codec in #1469. Registered
    at import via ``Codec.__init_subclass__``. GC must recognize it by type
    (not by hardcoded name) and treat its files as referenced, not orphaned.
    """

    name = "gc_custom_object"


# Tables used by TestScanWithLiveData. Defined at module scope so dj.Schema's
# context resolution can find them by class name; bound to a schema inside
# each fixture (see schema(...) calls below).


class GcBlobTest(dj.Manual):
    definition = """
    rid : int
    ---
    payload : <blob@local>
    """


class GcNpyTest(dj.Manual):
    definition = """
    rid : int
    ---
    waveform : <npy@local>
    """


class GcObjectTest(dj.Manual):
    definition = """
    rid : int
    ---
    results : <object@local>
    """


class GcCustomCodecTest(dj.Manual):
    definition = """
    rid : int
    ---
    payload : <gc_custom_object@local>
    """


class GcHashChainCodec(dj.Codec):
    """A custom codec that stores through ``<hash@>`` (#1700)."""

    name = "gc_hashchain"

    def get_dtype(self, is_store):
        return "<hash>"

    def encode(self, value, *, key=None, context=None, store_name=None):
        return value.encode()

    def decode(self, stored, *, key=None, context=None):
        return stored.decode()


class GcBlobChainCodec(dj.Codec):
    """A custom codec that stores through ``<blob@>`` (#1700)."""

    name = "gc_blobchain"

    def get_dtype(self, is_store):
        return "<blob>"

    def encode(self, value, *, key=None, context=None, store_name=None):
        return value

    def decode(self, stored, *, key=None, context=None):
        return stored


class GcNpyChainCodec(dj.Codec):
    """A custom codec that stores through ``<npy@>``, a schema-addressed codec."""

    name = "gc_npychain"

    def get_dtype(self, is_store):
        return "<npy>"

    def encode(self, value, *, key=None, context=None, store_name=None):
        return np.asarray(value)

    def decode(self, stored, *, key=None, context=None):
        return stored


class GcChainNote(dj.Manual):
    definition = """
    note_id : int32
    ---
    text : <gc_hashchain@>
    obj : <gc_blobchain@>
    ref : <blob@>
    waveform : <gc_npychain@>
    """


def _make_attr(**overrides):
    """Build a real heading.Attribute with defaults, overriding named fields."""
    from datajoint.heading import Attribute, default_attribute_properties

    return Attribute(**{**default_attribute_properties, **overrides})


class TestAttributeIsHashObject:
    """Attribute.is_hash_object classifies external hash-addressed storage
    (moved from gc._uses_hash_storage — the classification now lives on the
    heading so GC and other modules share one source of truth)."""

    def test_false_for_no_codec(self):
        assert _make_attr(codec=None).is_hash_object is False

    def test_true_for_hash_type(self):
        # <hash> is external-only; True regardless of store attribute value
        assert _make_attr(codec=get_codec("hash"), store="mystore").is_hash_object is True

    def test_true_for_blob_external(self):
        assert _make_attr(codec=get_codec("blob"), store="mystore").is_hash_object is True

    def test_true_for_attach_external(self):
        assert _make_attr(codec=get_codec("attach"), store="mystore").is_hash_object is True

    def test_false_for_blob_internal(self):
        # inline <blob> (no store) lives in the column — not hash-addressed
        assert _make_attr(codec=get_codec("blob"), store=None).is_hash_object is False

    def test_false_for_schema_codec(self):
        assert _make_attr(codec=get_codec("object"), store="mystore").is_hash_object is False


class TestHashReferencedPaths:
    """Reference extraction for hash-addressed metadata via the codec API
    (Codec.referenced_paths — the production path used by gc.scan)."""

    def test_returns_empty_for_none(self):
        assert get_codec("hash").referenced_paths(None) == []

    def test_parses_json_string(self):
        value = '{"path": "_hash/schema/abc123", "hash": "abc123", "store": "mystore"}'
        refs = get_codec("hash").referenced_paths(value)

        assert refs == [("_hash/schema/abc123", "mystore")]

    def test_parses_dict_directly(self):
        value = {"path": "_hash/schema/def456", "hash": "def456", "store": None}
        refs = get_codec("hash").referenced_paths(value)

        assert refs == [("_hash/schema/def456", None)]

    def test_raises_for_invalid_json(self):
        # A value that cannot be parsed is a scan error, never "no references"
        with pytest.raises(DataJointError, match="not valid JSON"):
            get_codec("hash").referenced_paths("not json")

    def test_raises_for_dict_without_path(self):
        with pytest.raises(DataJointError, match="not store metadata"):
            get_codec("hash").referenced_paths({"hash": "abc123"})


class TestAttributeIsSchemaObject:
    """Attribute.is_schema_object classifies schema-addressed storage by codec
    TYPE (so custom SchemaCodec subclasses are included, #1469)."""

    def test_false_for_no_codec(self):
        assert _make_attr(codec=None).is_schema_object is False

    def test_true_for_object_type(self):
        assert _make_attr(codec=get_codec("object")).is_schema_object is True

    def test_true_for_npy_type(self):
        assert _make_attr(codec=get_codec("npy")).is_schema_object is True

    def test_true_for_custom_schema_subclass(self):
        # by type, not name — a custom ObjectCodec subclass counts (#1469)
        assert _make_attr(codec=get_codec("gc_custom_object")).is_schema_object is True

    def test_false_for_hash_codec(self):
        assert _make_attr(codec=get_codec("blob"), store="mystore").is_schema_object is False


class TestSchemaReferencedPaths:
    """Reference extraction for schema-addressed metadata via the codec API
    (inherited by every SchemaCodec subclass, including custom codecs)."""

    def test_returns_empty_for_none(self):
        assert get_codec("object").referenced_paths(None) == []

    def test_parses_json_string(self):
        value = '{"path": "schema/table/pk/field", "store": "mystore"}'
        refs = get_codec("object").referenced_paths(value)

        assert refs == [("schema/table/pk/field", "mystore")]

    def test_parses_dict_directly(self):
        refs = get_codec("object").referenced_paths({"path": "test/path", "store": None})

        assert refs == [("test/path", None)]

    def test_custom_subclass_inherits_extraction(self):
        refs = get_codec("gc_custom_object").referenced_paths({"path": "a/b/c", "store": "local"})

        assert refs == [("a/b/c", "local")]

    def test_raises_for_dict_without_path(self):
        with pytest.raises(DataJointError, match="not store metadata"):
            get_codec("object").referenced_paths({"other": "data"})


_SPEC = {"protocol": "file", "location": "/x", "hash_prefix": "_hash", "schema_prefix": "_schema"}
_H1, _H2, _H3 = ("_hash/s/" + c * 26 for c in "abc")


def _mock_collector(store="test_store"):
    """A GarbageCollector wired to mocks (no real store or database), for
    logic-only tests. The backend is resolved eagerly at construction, so
    patch it out."""
    cfg = MagicMock()
    cfg.get_store_spec.return_value = {
        "protocol": "file",
        "location": "/store",
        "hash_prefix": "_hash",
        "schema_prefix": "_schema",
    }
    cfg.gc.grace_seconds = 0
    schema = MagicMock()
    schema.database = "s"
    schema.connection.in_transaction = False
    schema.connection.adapter.backend = "mysql"
    with patch("datajoint.gc.get_store_backend", return_value=MagicMock()):
        return gc.GarbageCollector(schema, store=store, config=cfg)


def _own(refs, collector):
    """References into the collector's own schemas' files. The scan reads every
    schema on the server, so other tests' rows may reference the shared store."""
    names = {s.database for s in collector.schemas}
    return {r for r in refs if names & set(r.split("/"))}


def _gc(schema, store="local"):
    """One store-bound collector per live-data test (config from the schema)."""
    return gc.GarbageCollector(schema, store=store)


class TestGarbageCollectorConstruction:
    """The collector is store-bound and resolves its store eagerly."""

    def test_resolves_store_at_construction(self):
        cfg = MagicMock()
        cfg.get_store_spec.return_value = {
            "protocol": "file",
            "location": "/x",
            "hash_prefix": "_hash",
            "schema_prefix": "_schema",
        }
        backend = MagicMock()
        schema = MagicMock()
        with patch("datajoint.gc.get_store_backend", return_value=backend) as mock_backend:
            collector = gc.GarbageCollector(schema, store="mystore", config=cfg)
        mock_backend.assert_called_once_with("mystore", config=cfg)  # eager
        assert collector.store == "mystore"
        assert collector.backend is backend
        assert collector.connection is schema.connection
        assert collector._hash_prefix == "_hash" and collector._schema_prefix == "_schema"

    def test_schemas_must_share_one_connection(self):
        cfg = MagicMock()
        cfg.get_store_spec.return_value = {
            "protocol": "file",
            "location": "/x",
            "hash_prefix": "_hash",
            "schema_prefix": "_schema",
        }
        with patch("datajoint.gc.get_store_backend", return_value=MagicMock()):
            with pytest.raises(DataJointError, match="share one connection"):
                gc.GarbageCollector(MagicMock(), MagicMock(), config=cfg)

    def test_filesystem_without_needed_operations_raises(self):
        cfg = MagicMock()
        cfg.get_store_spec.return_value = {
            "protocol": "file",
            "location": "/x",
            "hash_prefix": "_hash",
            "schema_prefix": "_schema",
        }
        backend = MagicMock()
        backend.fs = MagicMock(spec=["ls", "exists", "info", "isdir"])  # no rm_file
        with patch("datajoint.gc.get_store_backend", return_value=backend):
            with pytest.raises(DataJointError, match="rm_file"):
                gc.GarbageCollector(MagicMock(), config=cfg)

    def test_reference_schemas_warns(self):
        cfg = MagicMock()
        cfg.get_store_spec.return_value = {
            "protocol": "file",
            "location": "/x",
            "hash_prefix": "_hash",
            "schema_prefix": "_schema",
        }
        with patch("datajoint.gc.get_store_backend", return_value=MagicMock()):
            with pytest.warns(UserWarning, match="reference_schemas"):
                collector = gc.GarbageCollector(MagicMock(), config=cfg, reference_schemas=["a", "b"])
        assert collector.reference_schemas == ["a", "b"]


class TestCollect:
    """Tests for GarbageCollector.collect (dry_run=True is the read-only scan)."""

    # Fixtures patched onto the data-gathering methods so the orphan set is
    # fixed: hashes H1,H2 referenced but H1,H3 stored → H3 orphaned; object
    # k=1 referenced but k=1,k=2 stored → k=2 orphaned.
    def _patch_data(self):
        refs = {"hash": {_H1, _H2}, "schema": {"_schema/s/t/k=1/f_tok"}, "filepath": set()}
        return [
            patch.object(gc.GarbageCollector, "_open_session", return_value=MagicMock()),
            patch.object(gc.GarbageCollector, "_db_now", return_value=1000),
            patch.object(gc.GarbageCollector, "_scan", return_value=refs),
            patch.object(gc.GarbageCollector, "_labels", return_value=[]),
            patch.object(gc.GarbageCollector, "list_hash_paths", return_value={_H1: 100, _H3: 200}),
            patch.object(
                gc.GarbageCollector,
                "list_schema_paths",
                return_value={"_schema/s/t/k=1/f_tok": 500, "_schema/s/t/k=2/f_tok": 300},
            ),
        ]

    def test_requires_at_least_one_schema(self):
        """At least one schema is required, checked before the store is resolved."""
        with pytest.raises(DataJointError, match="At least one schema must be provided"):
            gc.GarbageCollector(store="test_store")

    def test_dry_run_reports_stats_and_deletes_nothing(self):
        """dry_run=True (default) returns the full report without changing anything."""
        with ExitStack() as es:
            for p in self._patch_data():
                es.enter_context(p)
            collector = _mock_collector()
            stats = collector.collect()  # dry_run defaults True

        assert stats["dry_run"] is True
        assert stats["deleted"] == 0 and stats["bytes_freed"] == 0
        collector.backend.fs.rm_file.assert_not_called()
        # full report is present
        assert stats["hash_paths_orphaned"] == 1 and stats["orphaned_hash_paths"] == [_H3]
        assert stats["hash_paths_orphaned_bytes"] == 200
        assert stats["schema_paths_orphaned"] == 1 and stats["orphaned_schema_paths"] == ["_schema/s/t/k=2/f_tok"]
        assert stats["schema_paths_orphaned_bytes"] == 300
        # what mark would label: both orphan units, none labeled yet
        assert stats["marked"] == 2 and stats["marked_bytes"] == 500
        for key in ("unmarked", "skipped_locked", "missing", "delete_errors", "pending", "claimed", "next_purge_at"):
            assert key in stats
        # no combined totals
        for k in ("referenced", "stored", "orphaned", "orphaned_bytes"):
            assert k not in stats

    def test_phase_inside_transaction_raises(self):
        collector = _mock_collector()
        collector.connection.in_transaction = True
        for phase in (collector.mark, collector.purge, collector.restore):
            with pytest.raises(DataJointError, match="transaction open"):
                phase(dry_run=False)


class TestScanWithLiveData:
    """End-to-end tests for GarbageCollector.scan() against real schemas with external storage.

    Exercises the full production path:
        scan_*_references → table.proj(attr).cursor() → raw JSON metadata.

    These are the regression tests that would have caught issue #1442
    (silent type mismatch when scan helpers iterated decoded codec outputs
    instead of raw stored metadata).
    """

    @pytest.fixture
    def schema_blob(self, connection_test, prefix, mock_stores):
        schema_name = f"{prefix}_test_gc_e2e_blob"
        schema = dj.Schema(
            schema_name,
            context={"GcBlobTest": GcBlobTest},
            connection=connection_test,
        )
        schema(GcBlobTest)
        yield schema
        schema.drop()

    @pytest.fixture
    def schema_npy(self, connection_test, prefix, mock_stores):
        schema_name = f"{prefix}_test_gc_e2e_npy"
        schema = dj.Schema(
            schema_name,
            context={"GcNpyTest": GcNpyTest},
            connection=connection_test,
        )
        schema(GcNpyTest)
        yield schema
        schema.drop()

    @pytest.fixture
    def schema_object(self, connection_test, prefix, mock_stores):
        schema_name = f"{prefix}_test_gc_e2e_object"
        schema = dj.Schema(
            schema_name,
            context={"GcObjectTest": GcObjectTest},
            connection=connection_test,
        )
        schema(GcObjectTest)
        yield schema
        schema.drop()

    def test_scan_finds_active_blob_reference(self, schema_blob):
        """scan() must report hash_paths_referenced >= 1 for a populated <blob@> column.

        Decoded value type returned by BlobCodec.decode is numpy.ndarray, which
        does not satisfy the raw-metadata dict/JSON-string check in referenced_paths — this
        test fails before the cursor-based fix in scan_hash_references.
        """
        GcBlobTest.insert1({"rid": 1, "payload": np.arange(64, dtype="uint8")})

        collector = _gc(schema_blob)
        stats = collector.collect()

        assert stats["hash_paths_referenced"] >= 1, f"scan should find the active <blob@> reference; got {stats}"

    def test_scan_finds_active_npy_reference(self, schema_npy):
        """scan() must report schema_paths_referenced >= 1 for a populated <npy@> column.

        Decoded value type returned by NpyCodec.decode is NpyRef (lazy handle),
        which does not satisfy the raw-metadata dict check in referenced_paths — this test
        fails before the cursor-based fix in scan_schema_references.
        """
        GcNpyTest.insert1({"rid": 1, "waveform": np.arange(64, dtype="float32")})

        collector = _gc(schema_npy)
        stats = collector.collect()

        assert stats["schema_paths_referenced"] >= 1, f"scan should find the active <npy@> reference; got {stats}"

    def test_scan_finds_active_object_reference(self, schema_object):
        """scan() must report schema_paths_referenced >= 1 for a populated <object@> column.

        Decoded value type returned by ObjectCodec.decode is ObjectRef (lazy
        handle), which does not satisfy the raw-metadata dict check in referenced_paths —
        this test fails before the cursor-based fix in scan_schema_references.
        """
        GcObjectTest.insert1({"rid": 1, "results": b"hello-gc-test"})

        collector = _gc(schema_object)
        stats = collector.collect()

        assert stats["schema_paths_referenced"] >= 1, f"scan should find the active <object@> reference; got {stats}"

    @pytest.fixture
    def schema_custom(self, connection_test, prefix, mock_stores):
        schema_name = f"{prefix}_test_gc_e2e_custom"
        schema = dj.Schema(
            schema_name,
            context={"GcCustomCodecTest": GcCustomCodecTest},
            connection=connection_test,
        )
        schema(GcCustomCodecTest)
        yield schema
        schema.drop()

    def test_custom_codec_reference_not_orphaned(self, schema_custom):
        """#1469: a live custom SchemaCodec value must be recognized as
        referenced and its file path must NOT be flagged as an orphan. Before
        the fix, schema-addressed classification keyed on the hardcoded names
        object/npy, so this codec was never scanned and its live file was
        reported orphaned. Now Attribute.is_schema_object dispatches on type.

        Asserts on the specific live path (not global counts) so it is robust to
        other tests sharing the same ``local`` store.
        """
        GcCustomCodecTest.insert1({"rid": 1, "payload": b"live-payload"})

        collector = _gc(schema_custom)
        refs = _own(collector.schema_references(), collector)
        assert refs, "custom codec's live reference must be discovered (#1469)"
        live_path = next(iter(refs))

        stats = collector.collect()
        assert live_path not in stats["orphaned_schema_paths"], f"live custom-codec file wrongly flagged orphan: {live_path}"

    def test_custom_codec_survives_collect(self, schema_custom):
        """#1469 end-to-end data-loss guard: collect() must delete only the
        deleted row's file and keep the surviving row's file (checked by exact
        path, robust to a shared store)."""
        GcCustomCodecTest.insert1({"rid": 1, "payload": b"row-one"})
        GcCustomCodecTest.insert1({"rid": 2, "payload": b"row-two"})

        collector = _gc(schema_custom)
        refs_all = _own(collector.schema_references(), collector)
        assert len(refs_all) == 2, f"both live rows should be referenced; got {refs_all}"

        # Delete one row — its file becomes a genuine orphan (delete-then-GC).
        (GcCustomCodecTest & {"rid": 1}).delete(prompt=False)

        refs_live = _own(collector.schema_references(), collector)
        assert len(refs_live) == 1, f"one live row should remain referenced; got {refs_live}"
        live_path = next(iter(refs_live))
        deleted_paths = refs_all - refs_live

        collector.collect(dry_run=False)

        stored_after = set(collector.list_schema_paths(schema_custom.database))
        assert live_path in stored_after, f"collect() deleted the live custom-codec file {live_path} (#1469)"
        assert not (deleted_paths & stored_after), f"deleted row's orphan not reclaimed: {deleted_paths & stored_after}"


def _metadata_paths(query, *attrs):
    """The stored path of each of ``attrs`` in the one row of ``query``, read from
    the raw metadata (not through the collector under test)."""
    (row,) = query.proj(*attrs).cursor(as_dict=True)
    paths = {}
    for attr in attrs:
        metadata = row[attr]
        if isinstance(metadata, str):  # MySQL returns JSON as text, PostgreSQL as a dict
            metadata = json.loads(metadata)
        paths[attr] = metadata["path"]
    return paths


@pytest.mark.requires_server(reason="garbage collection does not run on an in-memory database")
class TestCustomCodecChains:
    """#1700: the objects of custom codecs that store through ``<hash@>``
    (directly or through ``<blob@>``) or through ``<npy@>`` are referenced, so
    collect(dry_run=False) keeps them and the rows still fetch. Before the fix,
    classification went by codec name, the collector never scanned these
    columns, and it deleted their objects. Runs on both backends."""

    @pytest.fixture
    def schema_chain(self, connection_by_backend, backend, prefix, mock_stores):
        dj.config.stores["default"] = "local"
        schema = dj.Schema(
            f"{prefix}_test_gc_chain_{backend}",
            context={"GcChainNote": GcChainNote},
            connection=connection_by_backend,
        )
        schema(GcChainNote)
        yield schema
        schema.drop(prompt=False)

    def test_collect_keeps_objects_of_custom_codecs(self, schema_chain):
        keep = dict(note_id=1, text="hello", obj=np.arange(7), ref=np.arange(5), waveform=np.arange(4, dtype="float32"))
        gone = dict(note_id=2, text="goodbye", obj=np.arange(9), ref=np.arange(3), waveform=np.arange(6, dtype="float32"))
        GcChainNote.insert([keep, gone])
        attrs = ("text", "obj", "ref", "waveform")
        live = set(_metadata_paths(GcChainNote & "note_id=1", *attrs).values())
        dead = set(_metadata_paths(GcChainNote & "note_id=2", *attrs).values())
        assert len(live) == len(dead) == 4 and not (live & dead)
        (GcChainNote & "note_id=2").delete(prompt=False)

        collector = _gc(schema_chain)
        db = schema_chain.database
        stored_before = set(collector.list_hash_paths(db)) | set(collector.list_schema_paths(db))
        assert live | dead <= stored_before

        stats = collector.collect(dry_run=False)

        orphaned = set(stats["orphaned_hash_paths"]) | set(stats["orphaned_schema_paths"])
        assert not (live & orphaned), f"live objects reported orphaned: {live & orphaned}"
        stored_after = set(collector.list_hash_paths(db)) | set(collector.list_schema_paths(db))
        assert live <= stored_after, f"collect() deleted live objects: {live - stored_after}"
        assert not (dead & stored_after), f"orphans of the deleted row not reclaimed: {dead & stored_after}"

        row = (GcChainNote & "note_id=1").fetch1()
        assert row["text"] == "hello"
        np.testing.assert_array_equal(row["obj"], keep["obj"])
        np.testing.assert_array_equal(row["ref"], keep["ref"])
        np.testing.assert_array_equal(np.asarray(row["waveform"]), keep["waveform"])


class GcBareNpyTest(dj.Manual):
    definition = """
    rid : int32
    ---
    waveform : <npy@>
    """


class TestBareAtUsesDefaultStore:
    """``<npy@>`` with no store name writes to, reads from, and is collected as stores.default."""

    @pytest.fixture
    def schema_bare(self, connection_test, prefix, mock_stores):
        dj.config.stores["default"] = "local"
        schema = dj.Schema(
            f"{prefix}_test_gc_bare_at",
            context={"GcBareNpyTest": GcBareNpyTest},
            connection=connection_test,
        )
        schema(GcBareNpyTest)
        yield schema
        schema.drop()

    def test_insert_without_default_store_raises(self, connection_test, prefix, mock_stores):
        """``<npy@>`` with no stores.default configured fails loudly on insert."""
        dj.config.stores.pop("default", None)
        schema = dj.Schema(
            f"{prefix}_test_gc_bare_at_no_default",
            context={"GcBareNpyTest": GcBareNpyTest},
            connection=connection_test,
        )
        try:
            schema(GcBareNpyTest)
            with pytest.raises(DataJointError, match="stores.default is not configured"):
                GcBareNpyTest.insert1({"rid": 1, "waveform": np.arange(4, dtype="float32")})
            assert len(GcBareNpyTest()) == 0
        finally:
            schema.drop()

    def test_roundtrip(self, schema_bare):
        waveform = np.arange(64, dtype="float32")
        GcBareNpyTest.insert1({"rid": 1, "waveform": waveform})

        assert np.array_equal(np.asarray((GcBareNpyTest & "rid=1").fetch1("waveform")), waveform)

    def test_collecting_the_default_store_by_name_keeps_bare_at_files(self, schema_bare):
        """A collector bound to the default store by name must count bare-@ references."""
        waveform = np.arange(64, dtype="float32")
        GcBareNpyTest.insert1({"rid": 1, "waveform": waveform})
        path = (GcBareNpyTest & "rid=1").fetch1("waveform").path

        stats = _gc(schema_bare, store="local").collect(dry_run=False)

        assert stats["schema_paths_referenced"] >= 1
        assert not any(orphan.endswith(path) for orphan in stats["orphaned_schema_paths"])
        assert np.array_equal(np.asarray((GcBareNpyTest & "rid=1").fetch1("waveform")), waveform)

    def test_metadata_records_the_resolved_store(self, schema_bare):
        """A bare-@ write records the store it went to, not the empty name."""
        GcBareNpyTest.insert1({"rid": 1, "waveform": np.arange(8, dtype="float32")})

        (raw,) = (GcBareNpyTest & "rid=1").proj("waveform").cursor(as_dict=True)
        metadata = raw["waveform"]
        if isinstance(metadata, str):  # MySQL returns JSON as text, PostgreSQL as a dict
            metadata = json.loads(metadata)

        assert metadata["store"] == "local"

    def test_repointing_the_default_store_keeps_existing_files(self, schema_bare):
        """Re-pointing stores.default leaves existing bare-@ objects readable and collected.

        References record "local", so after the default moves to "raw" they still read
        from "local", and a collector bound to "local" still counts them.
        """
        waveform = np.arange(64, dtype="float32")
        GcBareNpyTest.insert1({"rid": 1, "waveform": waveform})
        path = (GcBareNpyTest & "rid=1").fetch1("waveform").path

        dj.config.stores["default"] = "raw"
        assert np.array_equal(np.asarray((GcBareNpyTest & "rid=1").fetch1("waveform")), waveform)

        stats = _gc(schema_bare, store="local").collect(dry_run=False)

        assert not any(orphan.endswith(path) for orphan in stats["orphaned_schema_paths"])
        assert np.array_equal(np.asarray((GcBareNpyTest & "rid=1").fetch1("waveform")), waveform)

    def test_empty_store_name_is_the_default_collector(self, schema_bare):
        """``store=""`` builds the same collector as no store, and deletes no live file."""
        waveform = np.arange(64, dtype="float32")
        GcBareNpyTest.insert1({"rid": 1, "waveform": waveform})
        path = (GcBareNpyTest & "rid=1").fetch1("waveform").path

        collector = _gc(schema_bare, store="")
        assert collector.store is None

        stats = collector.collect(dry_run=False)

        assert stats["schema_paths_referenced"] >= 1
        assert not any(orphan.endswith(path) for orphan in stats["orphaned_schema_paths"])
        assert np.array_equal(np.asarray((GcBareNpyTest & "rid=1").fetch1("waveform")), waveform)


class TestDirectoryObjects:
    """Directory-valued objects (e.g. Zarr stores) — the referenced metadata
    path is a directory PREFIX whose stored form is many chunk files plus a
    `{path}.manifest.json` sidecar. Orphan matching must be coverage-based
    (exact / ancestor-prefix / manifest), not exact set difference: with exact
    matching, every chunk of a LIVE store is misclassified as an orphan and
    collect() deletes live data."""

    @pytest.fixture
    def schema_dirobj(self, connection_test, prefix, mock_stores):
        schema = dj.Schema(
            f"{prefix}_test_gc_dirobj",
            context={"GcObjectTest": GcObjectTest},
            connection=connection_test,
        )
        schema(GcObjectTest)
        yield schema
        schema.drop()

    @staticmethod
    def _make_store_dir(tmp_path, name, n_chunks=3):
        d = tmp_path / name
        d.mkdir()
        (d / ".zarray").write_bytes(b"{}")
        for i in range(n_chunks):
            (d / f"0.{i}").write_bytes(f"chunk{i}".encode())
        return d

    def test_live_directory_object_not_orphaned(self, schema_dirobj, tmp_path):
        """A live folder object's chunk files and manifest must be covered by
        its referenced prefix — none may appear in orphaned_schema_paths."""
        GcObjectTest.insert1({"rid": 1, "results": str(self._make_store_dir(tmp_path, "live.zarr"))})

        collector = _gc(schema_dirobj)
        refs = _own(collector.schema_references(), collector)
        assert len(refs) == 1
        ref = next(iter(refs))

        stored = collector.list_schema_paths(schema_dirobj.database)
        chunk_files = [p for p in stored if p.startswith(ref + "/")]
        assert len(chunk_files) >= 4, f"expected the folder's files under {ref}; got {sorted(stored)}"
        assert f"{ref}.manifest.json" in stored, "manifest sidecar must be listed (it is reclaimable state)"

        stats = collector.collect()
        flagged = [
            p for p in stats["orphaned_schema_paths"] if p == ref or p.startswith(ref + "/") or p == f"{ref}.manifest.json"
        ]
        assert not flagged, f"live directory object misclassified as orphaned: {flagged}"

    def test_orphaned_directory_object_fully_reclaimed(self, schema_dirobj, tmp_path):
        """After deleting one row, collect() must reclaim that folder object's
        chunks AND manifest while leaving the surviving row's folder intact."""
        GcObjectTest.insert1({"rid": 1, "results": str(self._make_store_dir(tmp_path, "gone.zarr"))})
        GcObjectTest.insert1({"rid": 2, "results": str(self._make_store_dir(tmp_path, "kept.zarr"))})

        collector = _gc(schema_dirobj)
        refs_all = _own(collector.schema_references(), collector)
        assert len(refs_all) == 2

        (GcObjectTest & {"rid": 1}).delete(prompt=False)
        refs_live = _own(collector.schema_references(), collector)
        assert len(refs_live) == 1
        live_ref = next(iter(refs_live))
        dead_ref = next(iter(refs_all - refs_live))

        collector.collect(dry_run=False)

        stored_after = set(collector.list_schema_paths(schema_dirobj.database))
        live_files = {p for p in stored_after if p.startswith(live_ref + "/")}
        assert len(live_files) >= 4, f"live folder object lost files: {sorted(stored_after)}"
        assert f"{live_ref}.manifest.json" in stored_after, "live object's manifest must survive collect()"

        dead_files = {p for p in stored_after if p == dead_ref or p.startswith(dead_ref + "/")}
        assert not dead_files, f"orphaned folder object not reclaimed: {sorted(dead_files)}"
        assert f"{dead_ref}.manifest.json" not in stored_after, "orphaned object's manifest must be reclaimed"


class GcProbeHash(dj.Manual):
    """Table whose name (`gc_probe_hash`) contains the substring `_hash` —
    regression guard for the schema-path walk's hash-subtree skip."""

    definition = """
    rid : int
    ---
    results : <object@local>
    """


class TestHashSubstringTableName:
    """A table whose name contains the substring `_hash` (e.g. `gc_probe_hash`)
    is listed and reclaimed normally. Per-schema scoping walks only the
    schema's own section (`{schema_prefix}/{schema}/`), so such a table's
    objects are ordinary schema-addressed files — there is no store-wide
    hash-subtree skip that a substring could trip over."""

    @pytest.fixture
    def schema_probe(self, connection_test, prefix, mock_stores):
        schema = dj.Schema(
            f"{prefix}_test_gc_hashname",
            context={"GcProbeHash": GcProbeHash},
            connection=connection_test,
        )
        schema(GcProbeHash)
        yield schema
        schema.drop()

    def test_hash_substring_table_listed_and_reclaimed(self, schema_probe):
        GcProbeHash.insert1({"rid": 1, "results": b"keep"})
        GcProbeHash.insert1({"rid": 2, "results": b"drop"})

        collector = _gc(schema_probe)
        refs = _own(collector.schema_references(), collector)
        assert len(refs) == 2
        stored = set(collector.list_schema_paths(schema_probe.database))
        missing = refs - stored
        assert not missing, (
            f"files of a table whose name contains '_hash' must be listed; missing {missing} "
            "(substring-based skip would hide them from GC forever)"
        )

        (GcProbeHash & {"rid": 2}).delete(prompt=False)
        refs_live = _own(collector.schema_references(), collector)
        dead_ref = next(iter(refs - refs_live))

        collector.collect(dry_run=False)
        stored_after = set(collector.list_schema_paths(schema_probe.database))
        assert dead_ref not in stored_after, "orphan under a '_hash'-substring table name must be reclaimed"
        assert next(iter(refs_live)) in stored_after, "live file must survive"


class TestUserFilesOutsideSchemaSectionUntouched:
    """Per-schema scoping walks only `{schema_prefix}/{schema}/`, so any file
    outside that section — including user-managed <filepath@> content anywhere
    else in the store — is structurally never a GC candidate. The old
    cohabitation hazard (user files misread as orphans) is gone by
    construction, with or without a declared filepath_prefix."""

    @pytest.fixture
    def schema_fp(self, connection_test, prefix, mock_stores):
        schema = dj.Schema(
            f"{prefix}_test_gc_userfiles",
            context={"GcObjectTest": GcObjectTest},
            connection=connection_test,
        )
        schema(GcObjectTest)
        yield schema
        schema.drop()

    def test_user_file_outside_section_never_listed_or_collected(self, schema_fp):
        from pathlib import Path

        cfg = schema_fp.connection._config
        location = Path(cfg.get_store_spec("local")["location"])
        user_file = location / "userfiles" / "deep" / "important.bin"
        user_file.parent.mkdir(parents=True, exist_ok=True)
        user_file.write_bytes(b"user-managed")

        GcObjectTest.insert1({"rid": 1, "results": b"managed-object"})

        # The user file lives outside {schema_prefix}/{schema}/, so the scoped
        # walk never lists it — no filepath_prefix declaration needed.
        collector = _gc(schema_fp)
        stored = collector.list_schema_paths(schema_fp.database)
        assert "userfiles/deep/important.bin" not in stored
        assert stored, "the schema's own managed object must still be listed"

        collector.collect(dry_run=False)
        assert user_file.exists(), "collect() must never touch files outside the schema section"


class TestPrefixSettingsHonored:
    """The per-store hash_prefix/schema_prefix settings control the layout
    (docs: how-to/configure-storage): writers place objects under the
    configured sections and GC scans the same sections — relocation without
    drift between components."""

    @pytest.fixture
    def schema_prefixed(self, connection_test, prefix, mock_stores):
        cfg = connection_test._config
        cfg.stores["local"]["hash_prefix"] = "content"
        cfg.stores["local"]["schema_prefix"] = "objects"
        schema = dj.Schema(
            f"{prefix}_test_gc_prefixes",
            context={"GcBlobTest": GcBlobTest, "GcObjectTest": GcObjectTest},
            connection=connection_test,
        )
        schema(GcBlobTest)
        schema(GcObjectTest)
        yield schema
        schema.drop()
        cfg.stores["local"].pop("hash_prefix", None)
        cfg.stores["local"].pop("schema_prefix", None)

    def test_custom_sections_written_scanned_and_collected(self, schema_prefixed):
        GcBlobTest.insert1({"rid": 1, "payload": np.arange(16, dtype="uint8")})
        GcObjectTest.insert1({"rid": 1, "results": b"payload-one"})
        GcObjectTest.insert1({"rid": 2, "results": b"payload-two"})

        # Writers honored the configured sections (metadata records the real paths)
        collector = _gc(schema_prefixed)
        hash_refs = _own(collector.hash_references(), collector)
        assert hash_refs and all(r.startswith("content/") for r in hash_refs), hash_refs
        obj_refs = _own(collector.schema_references(), collector)
        assert len(obj_refs) == 2 and all(r.startswith("objects/") for r in obj_refs), obj_refs

        # GC scans the same sections: everything referenced, nothing falsely orphaned
        stats = collector.collect()
        assert stats["hash_paths_referenced"] >= 1
        assert not (hash_refs & set(stats["orphaned_hash_paths"]))
        assert not (obj_refs & set(stats["orphaned_schema_paths"]))

        # And reclamation works within the configured sections
        (GcObjectTest & {"rid": 2}).delete(prompt=False)
        collector.collect(dry_run=False)
        stored_after = set(collector.list_schema_paths(schema_prefixed.database))
        live = _own(collector.schema_references(), collector)
        assert live <= stored_after, "live object under custom section must survive"
        assert not ((obj_refs - live) & stored_after), "orphan under custom section must be reclaimed"


class TestHashObjectsOutsideCurrentSection:
    """A live hash object is protected from GC even if it lives OUTSIDE the
    currently configured hash section — e.g. after `hash_prefix` is changed on
    a populated store. Reads always work (metadata records the full path); GC
    must not misclassify such objects as schema-addressed orphans and delete
    live data. Regression for the prefix-change corner."""

    @pytest.fixture
    def schema_pfx(self, connection_test, prefix, mock_stores):
        schema = dj.Schema(
            f"{prefix}_test_gc_hashmove",
            context={"GcBlobTest": GcBlobTest, "GcObjectTest": GcObjectTest},
            connection=connection_test,
        )
        schema(GcBlobTest)
        schema(GcObjectTest)
        yield schema
        schema.drop()

    def test_live_hash_object_survives_prefix_change(self, schema_pfx):
        cfg = schema_pfx.connection._config
        # Written under the default _hash/ section.
        GcBlobTest.insert1({"rid": 1, "payload": np.arange(8, dtype="uint8")})
        GcObjectTest.insert1({"rid": 1, "results": b"schema-obj"})

        # Relocate the hash section: new writes would go to content/, but the
        # existing object stays at _hash/ (metadata keeps its full path).
        cfg.stores["local"]["hash_prefix"] = "content"
        try:
            # Construct AFTER the flip so the collector pins the current
            # (content) prefix. The reference is the metadata path, recorded
            # when the object was written under _hash — unaffected by the flip.
            collector = _gc(schema_pfx)
            hash_ref = next(iter(_own(collector.hash_references(), collector)))
            assert hash_ref.startswith("_hash/")

            # Read still works via the metadata path.
            assert (GcBlobTest & {"rid": 1}).fetch1("payload") is not None

            stats = collector.collect()
            assert hash_ref not in set(
                stats["orphaned_schema_paths"]
            ), "live hash object outside the current hash section must not be a schema orphan"
            assert hash_ref not in set(stats["orphaned_hash_paths"])

            # End-to-end: collect must not destroy the live hash object.
            collector.collect(dry_run=False)
            from datajoint.hash_registry import get_store_backend

            backend = get_store_backend("local", config=cfg)
            assert backend.exists(hash_ref), "collect() deleted a live hash object after prefix change"
            assert (GcBlobTest & {"rid": 1}).fetch1("payload") is not None
        finally:
            cfg.stores["local"].pop("hash_prefix", None)


class TestPerSchemaScoping:
    """GC operates per schema: because every object path embeds the schema and
    hash dedup is per-schema, scanning/collecting one schema is confined to
    that schema's subfolder and can never see or delete another schema's
    objects — even when both share one store. Removes the old 'pass every
    schema or lose data' hazard."""

    @pytest.fixture
    def two_schemas(self, connection_test, prefix, mock_stores):
        # Unique names per test: the shared `local` store persists objects
        # across tests, but per-schema scoping means leftovers under other
        # schema names are invisible here — so unique names give clean counts.
        import time

        uid = str(int(time.time() * 1000))[-9:]
        a = dj.Schema(
            f"{prefix}_gcsc_a{uid}",
            context={"GcBlobTest": GcBlobTest, "GcObjectTest": GcObjectTest},
            connection=connection_test,
        )
        b = dj.Schema(
            f"{prefix}_gcsc_b{uid}",
            connection=connection_test,
        )
        a(GcBlobTest)
        a(GcObjectTest)
        # Distinct classes bound to schema b (same definitions, second schema).
        b_blob = type("GcBlobTest", (dj.Manual,), {"definition": GcBlobTest.definition})
        b_obj = type("GcObjectTest", (dj.Manual,), {"definition": GcObjectTest.definition})
        b(b_blob)
        b(b_obj)
        yield a, b, b_blob, b_obj
        b.drop()
        a.drop()

    def test_list_scoped_to_schema(self, two_schemas):
        a, b, b_blob, b_obj = two_schemas
        collector = _gc(a)
        GcBlobTest.insert1({"rid": 1, "payload": np.arange(4, dtype="uint8")})
        GcObjectTest.insert1({"rid": 1, "results": b"a-obj"})
        b_blob.insert1({"rid": 1, "payload": np.arange(4, dtype="uint8")})
        b_obj.insert1({"rid": 1, "results": b"b-obj"})

        a_hashes = set(collector.list_hash_paths(a.database))
        a_paths = set(collector.list_schema_paths(a.database))
        assert a_hashes and all(f"/{a.database}/" in h for h in a_hashes), a_hashes
        assert a_paths and all(p.split("/")[0] == a.database or f"/{a.database}/" in p for p in a_paths), a_paths
        # nothing from schema b leaked into schema a's scoped listings
        assert not any(b.database in p for p in a_hashes | a_paths)

    def test_scan_one_schema_ignores_the_other(self, two_schemas):
        a, b, b_blob, b_obj = two_schemas
        collector = _gc(a)
        GcBlobTest.insert1({"rid": 1, "payload": np.arange(4, dtype="uint8")})
        b_blob.insert1({"rid": 1, "payload": np.arange(4, dtype="uint8")})
        b_obj.insert1({"rid": 1, "results": b"b-obj"})

        stats = collector.collect()
        # b's live objects are outside a's subtree → not counted, not orphaned
        assert stats["hash_paths_orphaned"] == 0 and stats["schema_paths_orphaned"] == 0
        assert not any(b.database in p for p in stats["orphaned_schema_paths"] + stats["orphaned_hash_paths"])

    def test_collect_one_schema_never_touches_the_other(self, two_schemas):
        a, b, b_blob, b_obj = two_schemas
        collector = _gc(a)
        # a has an orphan (insert then delete); b has only live data
        GcObjectTest.insert1({"rid": 1, "results": b"a-doomed"})
        b_blob.insert1({"rid": 1, "payload": np.arange(4, dtype="uint8")})
        b_obj.insert1({"rid": 1, "results": b"b-live"})

        a_orphan = next(iter(_own(collector.schema_references(), collector)))
        (GcObjectTest & {"rid": 1}).delete(prompt=False)

        b_hashes_before = set(collector.list_hash_paths(b.database))
        b_paths_before = set(collector.list_schema_paths(b.database))
        assert b_hashes_before and b_paths_before

        collector.collect(dry_run=False)

        # a's orphan reclaimed; b entirely intact
        assert a_orphan not in set(collector.list_schema_paths(a.database))
        assert set(collector.list_hash_paths(b.database)) == b_hashes_before
        assert set(collector.list_schema_paths(b.database)) == b_paths_before
        assert len(b_obj()) == 1  # b's row (and its object) untouched


class TestScanErrorGuard:
    """A walk failure during list_*_paths (anything other than FileNotFoundError,
    which just means the section doesn't exist yet) leaves the stored listing
    partial. Comparing partial listings against complete reference sets would
    classify live files as orphaned. The scan-error guard records such errors,
    and mark() and purge() refuse to change anything."""

    def _patches(self, refs=None):
        refs = refs or {"hash": set(), "schema": set(), "filepath": set()}
        return [
            patch.object(gc.GarbageCollector, "_open_session", return_value=MagicMock()),
            patch.object(gc.GarbageCollector, "_db_now", return_value=1000),
            patch.object(gc.GarbageCollector, "_scan", return_value=refs),
            patch.object(gc.GarbageCollector, "_labels", return_value=[]),
            patch.object(gc.GarbageCollector, "list_schema_paths", return_value={}),
        ]

    def test_scan_errors_reset_between_runs(self):
        """_scan_errors is reset at the start of each run, so an error from a
        prior run never carries over into the next report."""
        with ExitStack() as es:
            for p in TestCollect._patch_data(TestCollect):
                es.enter_context(p)
            collector = _mock_collector()
            collector._scan_errors = ["stale error from previous call"]
            stats = collector.collect()  # dry_run=True

        assert stats["scan_errors"] == [], "scan_errors must be reset at the start of collect()"
        assert collector._scan_errors == [], "the collector's _scan_errors must be cleared for the new run"

    @pytest.mark.parametrize("phase", ["mark", "purge", "collect"])
    def test_changing_run_raises_when_scan_errors_present(self, phase):
        """mark/purge/collect(dry_run=False) refuse to change anything when
        list_*_paths hit a non-FileNotFoundError walk failure."""
        with ExitStack() as es:
            for p in self._patches():
                es.enter_context(p)
            collector = _mock_collector()
            collector.backend.fs.ls.side_effect = PermissionError("s3 access denied")
            collector.backend._full_path.return_value = "/root"
            ensure = es.enter_context(patch("datajoint.gc.ensure_gc_mark_table"))
            with pytest.raises(DataJointError, match="Refusing to"):
                getattr(collector, phase)(dry_run=False)

        ensure.assert_not_called()
        collector.backend.fs.rm_file.assert_not_called()

    def test_scan_errors_in_stats_dict(self):
        """The returned stats dict always includes a 'scan_errors' key: empty
        list on a clean scan, list of "<method>(<schema>): <exception>" strings
        when a walk failed."""
        with ExitStack() as es:
            for p in TestCollect._patch_data(TestCollect):
                es.enter_context(p)
            stats = _mock_collector().collect()

        assert "scan_errors" in stats
        assert stats["scan_errors"] == []

        with ExitStack() as es:
            for p in self._patches():
                es.enter_context(p)
            collector = _mock_collector()
            collector.backend.fs.ls.side_effect = PermissionError("s3 access denied")
            collector.backend._full_path.return_value = "/root"
            stats = collector.collect()  # dry_run=True → returns rather than raising

        assert len(stats["scan_errors"]) == 1
        assert stats["scan_errors"][0].startswith("list_hash_paths(s):")
        assert "s3 access denied" in stats["scan_errors"][0]

    def test_size_error_is_a_scan_error(self):
        """A file that cannot be sized leaves the byte counts wrong and is reported."""
        with ExitStack() as es:
            for p in self._patches():
                es.enter_context(p)
            collector = _mock_collector()
            collector.backend._full_path.side_effect = lambda p: f"/root/{p}".rstrip("/")
            collector.backend.fs.ls.return_value = [{"name": "/root/_hash/s/" + "a" * 26, "type": "file"}]
            collector.backend.fs.size.side_effect = OSError("no size")
            stats = collector.collect()
        assert any("could not size" in e for e in stats["scan_errors"])


@pytest.mark.requires_server(reason="garbage collection does not run on an in-memory database")
class TestReferenceScanErrorGuard:
    """#1478: a table or attribute whose references cannot be read leaves the
    reference set partial, so files referenced only from it look orphaned.
    The error is recorded as a scan error: collect(dry_run=False) refuses to
    delete and the dry-run report lists it. Runs on both backends."""

    @pytest.fixture
    def schema_blob(self, connection_by_backend, backend, prefix, mock_stores):
        schema = dj.Schema(
            f"{prefix}_test_gc_scan_err_blob_{backend}",
            context={"GcBlobTest": GcBlobTest},
            connection=connection_by_backend,
        )
        schema(GcBlobTest)
        yield schema
        schema.drop(prompt=False)

    @pytest.fixture
    def schema_object(self, connection_by_backend, backend, prefix, mock_stores):
        schema = dj.Schema(
            f"{prefix}_test_gc_scan_err_object_{backend}",
            context={"GcObjectTest": GcObjectTest},
            connection=connection_by_backend,
        )
        schema(GcObjectTest)
        yield schema
        schema.drop(prompt=False)

    def test_attribute_scan_error_blocks_deletion(self, schema_blob):
        """The codec's reference enumeration raises for the <blob@> column:
        nothing is deleted, the error names the attribute, and once the scan
        is clean the true orphan is reclaimed and the live file kept."""
        GcBlobTest.insert1({"rid": 1, "payload": np.arange(64, dtype="uint8")})
        GcBlobTest.insert1({"rid": 2, "payload": np.arange(128, dtype="uint8")})
        collector = _gc(schema_blob)
        refs_all = _own(collector.hash_references(), collector)
        assert len(refs_all) == 2
        (GcBlobTest & {"rid": 1}).delete(prompt=False)
        live = _own(collector.hash_references(), collector)
        (dead,) = refs_all - live
        (live,) = live

        codec_cls = type(GcBlobTest.heading.attributes["payload"].codec)
        with patch.object(codec_cls, "referenced_paths", side_effect=RuntimeError("codec failure")):
            stats = collector.collect()  # dry run
            with pytest.raises(DataJointError, match="Refusing to mark"):
                collector.collect(dry_run=False)

        # The scan reads every schema on the server; keep this schema's errors.
        errors = [e for e in stats["scan_errors"] if schema_blob.database in e]
        assert len(errors) == 1
        error = errors[0]
        assert error.startswith(f"references({schema_blob.database}.") and ".payload): codec failure" in error
        assert live in stats["orphaned_hash_paths"]  # the partial set inflates orphans
        stored = set(collector.list_hash_paths(schema_blob.database))
        assert {live, dead} <= stored, "a refused collect() must delete nothing"

        stats = collector.collect(dry_run=False)
        assert stats["scan_errors"] == []
        stored = set(collector.list_hash_paths(schema_blob.database))
        assert live in stored and dead not in stored

    def test_table_scan_error_blocks_deletion(self, schema_object):
        """Reading the table fails: every reference from it is missing, so
        nothing is labeled or deleted and the error names the column."""
        from pathlib import Path

        GcObjectTest.insert1({"rid": 1, "results": b"live"})
        collector = _gc(schema_object)
        (live,) = _own(collector.schema_references(), collector)
        store_root = Path(schema_object.connection._config.get_store_spec("local")["location"])
        db = schema_object.database
        original = gc.GarbageCollector._column_values

        def failing(self, session, database, table, column):
            if database == db:
                raise RuntimeError("table unavailable")
            return original(self, session, database, table, column)

        with patch.object(gc.GarbageCollector, "_column_values", failing):
            stats = collector.collect()  # dry run
            with pytest.raises(DataJointError, match="Refusing to mark"):
                collector.collect(dry_run=False)

        errors = [e for e in stats["scan_errors"] if db in e]
        assert errors == [f"references({db}.gc_object_test.results): table unavailable"]
        assert live in stats["orphaned_schema_paths"]  # the partial set inflates orphans
        assert (store_root / live).exists(), "a refused collect() must delete nothing"
        assert collector.status()["pending"] == 0, "a refused mark must label nothing"

        stats = collector.collect(dry_run=False)
        assert stats["scan_errors"] == [] and live not in stats["orphaned_schema_paths"]
        assert (store_root / live).exists()


class TestDeleteSchemaPathPruning:
    """Finding #8 (audit deferred): ``GarbageCollector.delete_schema_path``
    prunes now-empty parent directories after removing the orphaned file
    (``gc.py:277-306``). The pruning walk was previously uncovered — no test
    exercised the ``while parent and parent != root and parent.startswith(root)``
    loop, its ``fs.ls`` "not empty" break, its exception guards, or the
    stop-at-store-root boundary.

    A regression to "delete the file, leave every parent dir behind" would
    silently pass CI and gradually accumulate empty directories on every
    store, so a live-data test that inspects the on-disk tree after
    ``collect(dry_run=False)`` is the right lock.
    """

    @pytest.fixture
    def schema_prune(self, connection_test, prefix, mock_stores):
        schema = dj.Schema(
            f"{prefix}_test_gc_prune",
            context={"GcObjectTest": GcObjectTest},
            connection=connection_test,
        )
        schema(GcObjectTest)
        yield schema
        schema.drop()

    def test_pruning_removes_empty_pk_directory(self, schema_prune):
        """Deleting the only file under a pk-dir must remove the file AND
        prune the now-empty pk-dir; a sibling pk-dir with a live file survives.

        Regressing ``delete_schema_path`` to skip the ``while ... rmdir``
        pruning loop would leave the empty ``rid=1/`` directory behind and
        make this test fail.
        """
        from pathlib import Path

        # Two rows in separate pk-dirs: rid=1 will be orphaned, rid=2 stays live.
        GcObjectTest.insert1({"rid": 1, "results": b"orphan-me"})
        GcObjectTest.insert1({"rid": 2, "results": b"live"})

        collector = _gc(schema_prune)
        cfg = schema_prune.connection._config
        store_root = Path(cfg.get_store_spec("local")["location"])

        # Sanity: both pk-dirs exist on disk pre-delete.
        refs_all = _own(collector.schema_references(), collector)
        assert len(refs_all) == 2
        for ref in refs_all:
            assert (store_root / ref).exists(), f"expected {ref} to exist pre-delete"

        # Orphan rid=1 and reclaim.
        (GcObjectTest & {"rid": 1}).delete(prompt=False)
        refs_live = _own(collector.schema_references(), collector)
        live_ref = next(iter(refs_live))
        dead_ref = next(iter(refs_all - refs_live))

        stats = collector.collect(dry_run=False)
        assert stats["schema_paths_deleted"] >= 1

        # The orphaned file is gone; purge leaves its empty folder in place.
        assert not (store_root / dead_ref).exists(), f"orphaned schema file must be deleted; still present at {dead_ref}"
        dead_pk_dir = (store_root / dead_ref).parent
        assert dead_pk_dir.exists(), "purge leaves empty folders in place"

        # The deprecated delete_schema_path() still prunes empty parents.
        (dead_pk_dir / "stray").write_bytes(b"x")
        with pytest.warns(DeprecationWarning, match="delete_schema_path"):
            assert collector.delete_schema_path(str((dead_pk_dir / "stray").relative_to(store_root)))
        assert not dead_pk_dir.exists(), "delete_schema_path() prunes the now-empty pk-directory"

        # The sibling pk-dir with a live file must be preserved.
        live_pk_dir = (store_root / live_ref).parent
        assert live_pk_dir.exists(), f"pk-directory holding a live file must not be pruned; missing {live_pk_dir}"
        assert (store_root / live_ref).exists(), f"live schema file must survive collect(); missing {live_ref}"

        # The table directory (grandparent) still holds live content, so it
        # must be preserved — the pruning walk must stop at "not empty".
        assert live_pk_dir.parent.exists(), "table directory must survive when it still holds a live pk-dir"

    def test_pruning_stops_at_store_root(self, schema_prune):
        """After removing the last orphan under a schema, the pruning walk may
        remove the pk-dir, table-dir, schema-dir, and section-dir but MUST
        stop at the store root — a regression to "keep walking past the root"
        would be catastrophic (removes user's storage directory itself).

        The boundary ``while parent and parent != root and parent.startswith(root)``
        owns this invariant.
        """
        from pathlib import Path

        GcObjectTest.insert1({"rid": 1, "results": b"only-row"})

        collector = _gc(schema_prune)
        cfg = schema_prune.connection._config
        store_root = Path(cfg.get_store_spec("local")["location"])
        assert store_root.exists()

        (GcObjectTest & {"rid": 1}).delete(prompt=False)
        collector.collect(dry_run=False)

        # Store root must survive even when its entire contents were pruned.
        assert store_root.exists(), (
            f"pruning walk must stop at store root; root itself was removed at {store_root} — "
            f"the `parent != root and parent.startswith(root)` boundary in gc.py:295 owns this"
        )
