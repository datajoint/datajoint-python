"""
A rename after a join, an aggregation, or a union quotes the attribute for the backend (#1676).

``Heading.join`` built the joined heading without ``table_info``, so a later ``proj()`` rename had
no adapter and fell back to backticks, which PostgreSQL rejects.
"""

import time

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def tables(connection_by_backend, db_creds_by_backend):
    """Create the two tables of the issue in a fresh schema, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_rename_join_{backend}_{test_id}"[:64]
    schema = dj.Schema(schema_name, connection=connection_by_backend)

    @schema
    class A(dj.Manual):
        definition = """
        a : int32
        ---
        x : int32
        """

    @schema
    class B(dj.Manual):
        definition = """
        -> A
        k : int32
        ---
        b : int32
        """

    A.insert([dict(a=1, x=10), dict(a=2, x=20), dict(a=3, x=30)])
    B.insert([dict(a=1, k=1, b=100), dict(a=1, k=2, b=101), dict(a=2, k=1, b=200)])
    yield A, B

    if connection_by_backend.is_connected:
        connection_by_backend.query(f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}")


def rows(query, *attrs):
    return sorted(tuple(row[attr] for attr in attrs) for row in query.to_dicts())


def test_rename_after_join(tables):
    A, B = tables
    assert rows((A * B).proj(c="b"), "a", "k", "c") == [(1, 1, 100), (1, 2, 101), (2, 1, 200)]


def test_rename_after_left_join(tables):
    A, B = tables
    assert rows(B.join(A, left=True).proj(c="x"), "a", "k", "c") == [(1, 1, 10), (1, 2, 10), (2, 1, 20)]


def test_rename_grouped_attribute_after_aggr(tables):
    A, B = tables
    assert rows(A.aggr(B, "x", n="count(k)").proj(xx="x"), "a", "xx") == [(1, 10), (2, 20), (3, 30)]


def test_rename_computed_attribute_after_aggr(tables):
    A, B = tables
    assert rows(A.aggr(B, n="count(k)").proj(m="n"), "a", "m") == [(1, 2), (2, 1), (3, 0)]


def test_rename_after_union(tables):
    A, B = tables
    union = (B & "a=1").proj() + (B & "a=2").proj()
    assert rows(union.proj(kk="k"), "a", "kk") == [(1, 1), (1, 2), (2, 1)]


def test_rename_after_join_with_a_subquery(tables):
    A, B = tables
    query = A.proj(y="x + 1") * B
    assert rows(query.proj(z="y"), "a", "k", "z") == [(1, 1, 11), (1, 2, 11), (2, 1, 21)]
