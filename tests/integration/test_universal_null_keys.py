"""
``dj.U(X) & Q`` and ``dj.U(X).aggr(Q, ...)`` leave out the rows of Q that are NULL on
any attribute of X (#1708), so the primary key of the result is never NULL.

Each query is compared with the same operation done in Python on the rows of Q.
All tests run on MySQL and PostgreSQL.
"""

from collections import Counter

import pytest

import datajoint as dj


@pytest.fixture(params=[True, False], ids=["pruned", "unpruned"])
def tables(request, connection_by_backend, backend, prefix):
    schema = dj.Schema(f"{prefix}_universal_null_keys_{backend}", connection=connection_by_backend)

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        ---
        species : varchar(16)
        nickname = null : varchar(16)
        """

    @schema
    class Session(dj.Entry):
        definition = """
        -> Subject
        session : int32
        ---
        rig = null : int32
        """

    @schema
    class Weight(dj.Entry):
        definition = """
        -> Subject
        ---
        weight : int32
        """

    Subject.insert([(1, "mouse", "a"), (2, "mouse", None), (3, "rat", "a"), (4, "rat", None), (5, "rat", "b")])
    Session.insert([(1, 1, 10), (1, 2, None), (2, 1, None), (3, 1, 20), (5, 1, 10)])
    Weight.insert([(1, 30), (2, 30), (5, 40)])
    with dj.config.override(prune_subqueries=request.param):
        yield Subject(), Session(), Weight()
    schema.drop(prompt=False)


# name: (attributes of dj.U, query)
CASES = {
    "declared nullable": (["nickname"], lambda s, r, w: s),
    "restricted": (["nickname"], lambda s, r, w: s & "subject_id > 1" & {"species": "rat"}),
    "key and nullable": (["subject_id", "nickname"], lambda s, r, w: s),
    "nullable and not nullable": (["species", "nickname"], lambda s, r, w: s),
    "padded by extend": (["weight"], lambda s, r, w: s.extend(w)),
    "padded by extend, two attributes": (["nickname", "weight"], lambda s, r, w: s.extend(w)),
    "padded by union, left": (["species"], lambda s, r, w: (s & "subject_id < 3") + (w & "subject_id > 1")),
    "padded by union, right": (["weight"], lambda s, r, w: (s & "subject_id < 3") + (w & "subject_id > 1")),
    "joined": (["nickname", "rig"], lambda s, r, w: s * r),
    "renamed": (["name"], lambda s, r, w: s.proj(name="nickname")),
    "renamed to another column": (["species"], lambda s, r, w: s.proj(species="nickname", kind="species")),
    "computed": (["high"], lambda s, r, w: r.proj(high="nullif(rig, 10)")),
    "aggregated": (["top_rig"], lambda s, r, w: s.aggr(r, top_rig="max(rig)")),
    "aggregated, restricted": (["top_rig"], lambda s, r, w: s.aggr(r, n="count(session)", top_rig="max(rig)") & "n < 2"),
    "kept by aggr": (["nickname"], lambda s, r, w: s.aggr(r, "nickname", n="count(session)")),
    "limited": (["nickname"], lambda s, r, w: s & dj.Top(3, order_by="subject_id")),
}


def in_python(query, attributes):
    """Count the rows of ``query`` by the values of ``attributes``, leaving out rows with a NULL."""
    keys = [tuple(row[a] for a in attributes) for row in query.to_dicts()]
    return Counter(key for key in keys if None not in key), len(keys)


@pytest.mark.parametrize("case", CASES)
def test_rows_with_null_are_left_out(tables, case):
    attributes, make_query = CASES[case]
    query = make_query(*tables)
    expected, n_rows = in_python(query, attributes)
    assert 0 < sum(expected.values()) < n_rows, "the query must hold rows with and without a NULL"

    distinct = dj.U(*attributes) & query
    assert distinct.primary_key == attributes
    assert sorted(tuple(row[a] for a in attributes) for row in distinct.to_dicts()) == sorted(expected)
    assert len(distinct) == len(expected)

    counts = dj.U(*attributes).aggr(query, n="count(*)")
    assert counts.primary_key == attributes
    assert {tuple(row[a] for a in attributes): row["n"] for row in counts.to_dicts()} == expected
    assert len(counts) == len(expected)
    # the result can be restricted by its key and by a computed value
    key, n = next(iter(expected.items()))
    assert (counts & dict(zip(attributes, key))).fetch1("n") == n
    assert len(counts & "n > 0") == len(expected)


@pytest.mark.parametrize("case", CASES)
def test_result_renamed_and_restricted_again(tables, case):
    """The result can be renamed and given to another dj.U, whatever the query is built from."""
    attributes, build = CASES[case]
    result = dj.U(*attributes) & build(*tables)
    expected = Counter(tuple(row[a] for a in attributes) for row in result.to_dicts())
    renamed = result.proj(**{f"new_{a}": a for a in attributes})
    assert Counter(tuple(row[f"new_{a}"] for a in attributes) for row in renamed.to_dicts()) == expected
    assert len(renamed) == len(expected)
    first = attributes[0]
    assert {row[first] for row in (dj.U(first) & result).to_dicts()} == {key[0] for key in expected}


def test_all_null(tables):
    """When every row is NULL on the attribute, nothing is left."""
    Subject, _, _ = tables
    unnamed = Subject & "nickname IS NULL"
    assert len(unnamed) == 2
    for query in (dj.U("nickname") & unnamed, dj.U("nickname").aggr(unnamed, n="count(*)")):
        assert query.to_dicts() == []
        assert len(query) == 0
        assert not query


def test_result_as_operand(tables):
    """The rows left out stay out when the result is joined, or restricts another query."""
    Subject, Session, _ = tables
    named = dj.U("subject_id", "nickname") & Subject
    assert sorted((Session * named).to_arrays("subject_id").tolist()) == [1, 1, 3, 5]
    assert sorted((Session & named).to_arrays("subject_id").tolist()) == [1, 1, 3, 5]
    assert (Session - named).to_arrays("subject_id").tolist() == [2]
    assert sorted((dj.U("nickname") & named).to_arrays("nickname").tolist()) == ["a", "b"]


def test_no_attributes(tables):
    """``dj.U()`` names no attribute, so it leaves out no row."""
    Subject, _, _ = tables
    assert dj.U().aggr(Subject, n="count(*)").fetch1("n") == 5
    # the way to count the rows that have no key value
    assert dj.U().aggr(Subject & "nickname IS NULL", n="count(*)").fetch1("n") == 2
    empty = Subject & "subject_id > 100"
    assert dj.U().aggr(empty, n="count(*)").to_dicts() == [{"n": 0}]
    assert len(dj.U() & Subject) == 1
    assert len(dj.U() & empty) == 0


def test_null_is_left_out_before_grouping(tables):
    """The condition is in the WHERE clause of a table group, with no subquery added."""
    Subject, _, _ = tables
    sql = dj.U("nickname").aggr(Subject, n="count(*)").make_sql()
    assert sql.index("IS NOT NULL") < sql.index("GROUP BY")
    assert sql.count("SELECT") == 1
    sql = (dj.U("nickname") & Subject).make_sql()
    assert "IS NOT NULL" in sql and sql.count("SELECT") == 1
