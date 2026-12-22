"""
The table named by a foreign-key reference, as the user wrote it, for error messages.
"""

import pytest

from datajoint.declare import _referenced_table_text


@pytest.mark.parametrize(
    "reference, expected",
    [
        ("Y", "Y"),
        ("  Y  ", "Y"),
        ("Master.Part", "Master.Part"),
        ("ns.Y.proj(k='ix')", "ns.Y"),
        ("module.Master.Part.proj(k='ix')", "module.Master.Part"),
        ("Y().proj(k='ix')", "Y"),
        ("Y.proj(a='ix').proj(b='a')", "Y"),
    ],
)
def test_referenced_table_text(reference, expected):
    assert _referenced_table_text(reference) == expected
