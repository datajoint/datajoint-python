"""Tests that blob serialization refuses NumPy masked arrays with masked elements."""

import numpy as np
import pytest

from datajoint.blob import pack, unpack
from datajoint.errors import DataJointError

RECORD = np.dtype([("a", "i4"), ("b", "f8")])

PLAIN_ARRAYS = {
    "float": np.array([1.5, 2.0, 2.5]),
    "int": np.array([1, 2, 3]),
    "bool": np.array([True, False, True]),
    "complex": np.array([1 + 2j, 3 - 4j, 5j]),
    "object": np.array([1, "x", None], dtype=object),
    "datetime64": np.array(["2020-01-01", "2020-01-02", "2020-01-03"], dtype="datetime64[D]"),
    "structured": np.array([(1, 1.5), (2, 2.5), (3, 3.5)], dtype=RECORD),
}


def one_masked(array):
    """Return a masked view of ``array`` with only its second element masked."""
    if array.dtype.names:
        mask = np.zeros(array.shape, dtype=np.ma.make_mask_descr(array.dtype))
        mask[1]["b"] = True
        return np.ma.array(array, mask=mask)
    return np.ma.array(array, mask=[False, True, False])


@pytest.mark.parametrize("kind", PLAIN_ARRAYS)
def test_masked_element_is_refused(kind):
    with pytest.raises(DataJointError, match="masked"):
        pack(one_masked(PLAIN_ARRAYS[kind]))


def test_masked_invalid_float_is_refused():
    with pytest.raises(DataJointError, match="masked"):
        pack(np.ma.masked_invalid([1.5, np.nan, 2.5]))


def test_message_suggests_filling():
    with pytest.raises(DataJointError, match=r"filled\("):
        pack(np.ma.masked_invalid([1.5, np.nan, 2.5]))


@pytest.mark.parametrize(
    "container",
    [
        lambda x: {"readings": x},
        lambda x: [0, x],
        lambda x: (0, x),
        lambda x: {"outer": [{"inner": x}]},
    ],
    ids=["dict", "list", "tuple", "nested"],
)
def test_masked_element_in_container_is_refused(container):
    with pytest.raises(DataJointError, match="masked"):
        pack(container(np.ma.masked_invalid([1.5, np.nan])))


def test_fully_masked_array_is_refused():
    with pytest.raises(DataJointError, match="masked"):
        pack(np.ma.masked_all((2, 2)))


def test_masked_constant_is_refused():
    with pytest.raises(DataJointError, match="masked"):
        pack(np.ma.masked)


def test_mean_of_fully_masked_array_is_refused():
    with pytest.raises(DataJointError, match="masked"):
        pack(np.ma.masked_all(3).mean())


@pytest.mark.parametrize("kind", PLAIN_ARRAYS)
@pytest.mark.parametrize("compress", [False, True])
def test_unmasked_array_packs_like_plain_array(kind, compress):
    plain = PLAIN_ARRAYS[kind]
    for masked in (np.ma.array(plain), np.ma.array(plain, mask=np.ma.make_mask_none(plain.shape, plain.dtype))):
        assert pack(masked, compress=compress) == pack(plain, compress=compress)


def test_filled_array_round_trips():
    readings = np.ma.masked_invalid([1.5, np.nan, 2.5])
    np.testing.assert_array_equal(unpack(pack(readings.filled(np.nan))), [1.5, np.nan, 2.5])
