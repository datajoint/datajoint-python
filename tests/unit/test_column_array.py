"""Unit tests for the array built per fetched attribute (no database)."""

import numpy as np

from datajoint.expression import _column_array, _is_lazy_array_like


class LazyArray:
    """Stand-in for a lazy reference: ``__array__`` counts each resolution."""

    resolved = 0

    def __init__(self, data):
        self.data = data

    def __array__(self, dtype=None, copy=None):
        LazyArray.resolved += 1
        return self.data


class LazyInterface:
    """Lazy stand-in exposing ``__array_interface__`` as a class property."""

    resolved = 0

    def __init__(self, data):
        self.data = data

    @property
    def __array_interface__(self):
        LazyInterface.resolved += 1
        return self.data.__array_interface__


class LazyStruct:
    """Lazy stand-in exposing ``__array_struct__`` as a class property."""

    resolved = 0

    def __init__(self, data):
        self.data = data

    @property
    def __array_struct__(self):
        LazyStruct.resolved += 1
        return self.data.__array_struct__


def test_is_lazy_array_like():
    for cls in (LazyArray, LazyInterface, LazyStruct):
        assert _is_lazy_array_like(cls(np.zeros(2)))
    for value in (np.zeros(2), np.float64(1.0), np.int32(3), 1.0, "a", [1, 2], {"a": 1}, None, np.ma.masked_array([1])):
        assert not _is_lazy_array_like(value)


def test_lazy_values_are_not_resolved():
    for shapes in ([(3,), (3,)], [(3,), (4,)], [(2, 2)], []):
        LazyArray.resolved = 0
        values = [LazyArray(np.zeros(s)) for s in shapes]
        arr = _column_array(values + [None])
        assert arr.dtype == object and arr.shape == (len(values) + 1,)
        assert all(a is v for a, v in zip(arr, values)) and arr[-1] is None
        assert LazyArray.resolved == 0


def test_lazy_interface_values_are_not_resolved():
    for cls in (LazyInterface, LazyStruct):
        cls.resolved = 0
        values = [cls(np.zeros(3)), cls(np.zeros(3))]
        arr = _column_array(values)
        assert arr.dtype == object and arr.shape == (2,)
        assert all(a is v for a, v in zip(arr, values))
        assert cls.resolved == 0


def test_other_values_match_np_array():
    cases = [
        [1, 2, 3],
        [1.5, 2.5],
        ["a", "bc"],
        [np.zeros((2, 3)), np.ones((2, 3))],
        [np.float64(1), np.float64(2)],
        [{"a": 1}, {"b": 2}],
        [],
    ]
    for values in cases:
        expected = np.array(values)
        arr = _column_array(values)
        assert arr.dtype == expected.dtype and arr.shape == expected.shape
        np.testing.assert_array_equal(arr, expected)


def test_ragged_values_become_object_array():
    values = [np.zeros(2), np.zeros(3)]
    arr = _column_array(values)
    assert arr.dtype == object and arr.shape == (2,)
    assert arr[0] is values[0] and arr[1] is values[1]
