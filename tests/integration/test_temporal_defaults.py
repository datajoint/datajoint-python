"""
Defaults of temporal attributes survive ``describe()`` on both backends.

A table declared from another table's ``describe()`` gets the same defaults: a
timestamp expression such as ``CURRENT_TIMESTAMP(3)`` stays an expression, and
a literal date, datetime or time default stays a quoted literal.
"""

import datetime

import pytest

import datajoint as dj


@pytest.fixture
def schema(connection_by_backend, backend, prefix):
    schema = dj.Schema(f"{prefix}_temporal_defaults_{backend}", connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


DEFINITION = """
item_id : int32
---
created = CURRENT_TIMESTAMP : datetime
created_ms = CURRENT_TIMESTAMP(3) : datetime(3)
day = "2020-01-02" : date
moment = "2020-01-02 03:04:05" : datetime
"""


def test_describe_declares_again(schema):
    @schema
    class Item(dj.Manual):
        definition = DEFINITION

    attrs = Item.heading.attributes
    assert attrs["created"].default.upper() in ("CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP()")
    assert attrs["created_ms"].default.upper() == "CURRENT_TIMESTAMP(3)"
    assert attrs["day"].default == '"2020-01-02"'
    assert attrs["moment"].default == '"2020-01-02 03:04:05"'

    described = Item.describe(printout=False)

    @schema
    class Copy(dj.Manual):
        definition = described

    Copy.insert1({"item_id": 1})
    row = Copy.fetch1()
    assert isinstance(row["created_ms"], datetime.datetime)
    assert row["day"] == datetime.date(2020, 1, 2)
    assert row["moment"] == datetime.datetime(2020, 1, 2, 3, 4, 5)
    assert {a: Copy.heading.attributes[a].default for a in attrs} == {a: attrs[a].default for a in attrs}
