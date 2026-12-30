"""
fetch() / to_arrays() must not resolve lazy references returned by codecs.

``<npy@>`` decodes to ``NpyRef``, which implements ``__array__``. Wrapping a
column of refs in ``np.array(values)`` makes NumPy call ``__array__`` on every
ref, downloading every stored object (and, for equal shapes, stacking them
into one ``(n, ...)`` array). Column results must instead be 1-D object
arrays holding the refs, unloaded -- as ``fetch1()`` and ``to_dicts()`` return
them. In-table values (numbers, ``<blob>``) must keep their existing arrays.
"""

import warnings

import numpy as np
import pytest

import datajoint as dj
from datajoint.builtin_codecs import NpyRef
from datajoint.storage import StorageBackend


class LazyRefSignal(dj.Manual):
    definition = """
    sig_id : int32
    ---
    label : varchar(16)
    gain : float64
    waveform : <npy@local>
    trace : <blob>
    """


class LazyRefNullable(dj.Manual):
    definition = """
    item_id : int32
    ---
    waveform = null : <npy@local>
    """


LOCALS = {"LazyRefSignal": LazyRefSignal, "LazyRefNullable": LazyRefNullable}


@pytest.fixture
def schema_lazy(connection_by_backend, backend, prefix, mock_stores):
    schema = dj.Schema(
        f"{prefix}_test_fetch_lazy_refs_{backend}",
        context=dict(LOCALS),
        connection=connection_by_backend,
    )
    schema(LazyRefSignal)
    schema(LazyRefNullable)
    yield schema
    schema.drop(prompt=False)


@pytest.fixture
def store_reads(monkeypatch):
    """Count reads of stored objects through any storage backend."""
    reads = []

    def wrap(name):
        original = getattr(StorageBackend, name)

        def counted(self, *args, **kwargs):
            reads.append((name, args[0] if args else None))
            return original(self, *args, **kwargs)

        monkeypatch.setattr(StorageBackend, name, counted)

    for name in ("get_buffer", "open", "get_file", "get_fsmap"):
        wrap(name)
    return reads


def _fetch(expr, *args, **kwargs):
    """Call the deprecated fetch() without the deprecation warning."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        return expr.fetch(*args, **kwargs)


def _insert(shapes):
    LazyRefSignal.insert(
        dict(
            sig_id=i,
            label=f"s{i}",
            gain=float(i) + 0.5,
            waveform=np.full(shape, i, dtype="float32"),
            trace=np.arange(4.0) + i,
        )
        for i, shape in enumerate(shapes)
    )


def _assert_lazy_column(arr, n):
    assert isinstance(arr, np.ndarray)
    assert arr.dtype == object
    assert arr.shape == (n,)
    for ref in arr:
        assert isinstance(ref, NpyRef)
        assert not ref.is_loaded


class TestLazyRefColumns:
    @pytest.mark.parametrize("n", [1, 3])
    def test_same_shape(self, schema_lazy, store_reads, n):
        _insert([(5, 2)] * n)
        store_reads.clear()
        for arr in (
            _fetch(LazyRefSignal, "waveform", order_by="sig_id"),
            LazyRefSignal.to_arrays("waveform", order_by="sig_id"),
        ):
            _assert_lazy_column(arr, n)
        assert store_reads == []
        # The refs still resolve to the stored arrays on demand.
        arr = LazyRefSignal.to_arrays("waveform", order_by="sig_id")
        for i, ref in enumerate(arr):
            np.testing.assert_array_equal(np.asarray(ref), np.full((5, 2), i, dtype="float32"))
        assert len(store_reads) == n

    def test_differing_shapes(self, schema_lazy, store_reads):
        _insert([(3,), (4,), (2, 2)])
        store_reads.clear()
        for arr in (
            _fetch(LazyRefSignal, "waveform", order_by="sig_id"),
            LazyRefSignal.to_arrays("waveform", order_by="sig_id"),
        ):
            _assert_lazy_column(arr, 3)
            assert [ref.shape for ref in arr] == [(3,), (4,), (2, 2)]
        assert store_reads == []

    def test_zero_rows(self, schema_lazy, store_reads):
        for arr in (_fetch(LazyRefSignal, "waveform"), LazyRefSignal.to_arrays("waveform")):
            assert isinstance(arr, np.ndarray)
            assert arr.shape == (0,)
        assert store_reads == []

    def test_multiple_attributes(self, schema_lazy, store_reads):
        _insert([(6,), (6,)])
        store_reads.clear()
        for label, waveform, gain, trace in (
            _fetch(LazyRefSignal, "label", "waveform", "gain", "trace", order_by="sig_id"),
            LazyRefSignal.to_arrays("label", "waveform", "gain", "trace", order_by="sig_id"),
        ):
            _assert_lazy_column(waveform, 2)
            assert label.tolist() == ["s0", "s1"]
            assert gain.dtype == np.float64 and gain.tolist() == [0.5, 1.5]
            # In-table blobs of equal shape keep stacking into one array.
            assert trace.dtype == np.float64 and trace.shape == (2, 4)
        assert store_reads == []

    def test_include_key(self, schema_lazy, store_reads):
        _insert([(6,), (6,)])
        store_reads.clear()
        keys, waveform = LazyRefSignal.to_arrays("waveform", include_key=True, order_by="sig_id")
        assert keys == [{"sig_id": 0}, {"sig_id": 1}]
        _assert_lazy_column(waveform, 2)
        assert store_reads == []

    @pytest.mark.parametrize("n", [1, 2])
    def test_fetch_with_key(self, schema_lazy, store_reads, n):
        _insert([(6,)] * n)
        store_reads.clear()
        keys, waveform, gain = _fetch(LazyRefSignal, "KEY", "waveform", "gain", order_by="sig_id")
        assert keys == [{"sig_id": i} for i in range(n)]
        _assert_lazy_column(waveform, n)
        assert gain.dtype == np.float64
        assert store_reads == []

    def test_fetch_with_key_differing_shapes(self, schema_lazy, store_reads):
        _insert([(3,), (4,)])
        store_reads.clear()
        keys, waveform = _fetch(LazyRefSignal, "KEY", "waveform", order_by="sig_id")
        _assert_lazy_column(waveform, 2)
        assert store_reads == []

    def test_structured_array(self, schema_lazy, store_reads):
        """fetch() / to_arrays() with no attributes: the recarray field holds the refs."""
        _insert([(6,), (6,)])
        store_reads.clear()
        for rec in (_fetch(LazyRefSignal, order_by="sig_id"), LazyRefSignal.to_arrays(order_by="sig_id")):
            assert rec.shape == (2,)
            _assert_lazy_column(rec["waveform"], 2)
            assert rec["gain"].tolist() == [0.5, 1.5]
        assert store_reads == []

    def test_as_dict_and_frame(self, schema_lazy, store_reads):
        _insert([(6,), (6,)])
        store_reads.clear()
        rows = _fetch(LazyRefSignal, "waveform", "gain", as_dict=True, order_by="sig_id")
        assert all(isinstance(r["waveform"], NpyRef) and not r["waveform"].is_loaded for r in rows)
        rows = _fetch(LazyRefSignal, as_dict=True, order_by="sig_id")
        assert all(isinstance(r["waveform"], NpyRef) and not r["waveform"].is_loaded for r in rows)
        frame = _fetch(LazyRefSignal, format="frame", order_by="sig_id")
        assert all(isinstance(r, NpyRef) and not r.is_loaded for r in frame["waveform"])
        assert store_reads == []

    def test_nullable(self, schema_lazy, store_reads):
        LazyRefNullable.insert(
            [
                dict(item_id=0, waveform=np.arange(3.0)),
                dict(item_id=1, waveform=None),
                dict(item_id=2, waveform=np.arange(3.0)),
            ]
        )
        store_reads.clear()
        for arr in (
            _fetch(LazyRefNullable, "waveform", order_by="item_id"),
            LazyRefNullable.to_arrays("waveform", order_by="item_id"),
            _fetch(LazyRefNullable, "KEY", "waveform", order_by="item_id")[1],
        ):
            assert arr.dtype == object and arr.shape == (3,)
            assert arr[1] is None
            assert isinstance(arr[0], NpyRef) and isinstance(arr[2], NpyRef)
            assert not arr[0].is_loaded and not arr[2].is_loaded
        assert store_reads == []


class TestInTableColumnsUnchanged:
    """Columns without lazy references keep the arrays np.array() produced."""

    def test_blob_and_numeric_columns(self, schema_lazy):
        _insert([(1,), (1,), (1,)])
        gain, trace = LazyRefSignal.to_arrays("gain", "trace", order_by="sig_id")
        assert gain.dtype == np.float64 and gain.shape == (3,)
        assert trace.dtype == np.float64 and trace.shape == (3, 4)
        np.testing.assert_array_equal(trace, np.arange(4.0) + np.arange(3)[:, None])
        keys, trace = _fetch(LazyRefSignal, "KEY", "trace", order_by="sig_id")
        assert trace.dtype == np.float64 and trace.shape == (3, 4)
        gain = _fetch(LazyRefSignal, "gain", order_by="sig_id")
        assert gain.dtype == np.float64 and gain.shape == (3,)
