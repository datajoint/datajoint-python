"""
SQL generated for an aggregation that keeps attributes of its grouping operand (#1809).

``A.aggr(B, "attr", ...)`` groups by the primary key of ``A``. The kept attribute ``attr`` is not
in GROUP BY, and the SELECT wraps it in ANY_VALUE(...), on every backend. The primary key, the
attributes of ``B``, and computed attributes are selected as written. The integration tests in
tests/integration/test_aggr_kept_attributes.py check the results on MySQL and PostgreSQL.
"""

import importlib
from types import SimpleNamespace

import pytest


def U(*attributes):
    return importlib.import_module("datajoint").U(*attributes)


def make_table(connection, name, primary_key, secondary, lineage, hidden_key=()):
    """A table expression with a fixed heading, standing in for a declared table."""
    # Resolve the classes at call time: another unit test reimports datajoint, and
    # the query code checks isinstance against the classes currently imported.
    expression = importlib.import_module("datajoint.expression")
    heading = importlib.import_module("datajoint.heading")
    expr = expression.QueryExpression()
    expr._connection = connection
    expr._support = [connection.adapter.quote_identifier(name)]
    specs = [
        dict(heading.default_attribute_properties, name=n, type="int", in_key=True, is_hidden=True) for n in hidden_key
    ] + [
        dict(heading.default_attribute_properties, name=n, type="int", in_key=n in primary_key, lineage=lineage.get(n))
        for n in (*primary_key, *secondary)
    ]
    expr._heading = heading.Heading(specs)
    return expr


@pytest.fixture(
    params=[(backend, prune) for backend in ("mysql", "postgresql", "duckdb") for prune in (True, False)],
    ids=lambda p: f"{p[0]}-{'pruned' if p[1] else 'unpruned'}",
)
def tables(request):
    adapters = importlib.import_module("datajoint.adapters")
    backend, prune = request.param
    connection = SimpleNamespace(adapter=adapters.get_adapter(backend), _config={"prune_subqueries": prune})
    lineage = {"parent_id": "s.parent.parent_id", "child_id": "s.child.child_id"}
    parent = make_table(connection, "parent", ["parent_id"], ["label", "weight"], lineage)
    child = make_table(connection, "child", ["parent_id", "child_id"], ["color"], lineage)
    return parent, child, connection.adapter.quote_identifier


@pytest.fixture
def keyless(tables):
    """A table without a primary key, which can hold repeated rows."""
    parent, _, _ = tables
    return make_table(parent.connection, "tag", [], ["tag"], {})


@pytest.fixture
def singleton(tables):
    """A singleton table: its visible primary key is empty, its declared key the hidden _singleton."""
    parent, _, _ = tables
    return make_table(parent.connection, "settings", [], ["level"], {}, hidden_key=["_singleton"])


def test_kept_attribute_is_any_value(tables):
    parent, child, q = tables
    sql = parent.aggr(child, "label", n="count(child_id)").make_sql()
    assert f"ANY_VALUE({q('label')}) as {q('label')}" in sql
    assert f"ANY_VALUE({q('parent_id')})" not in sql
    assert f"GROUP BY {q('parent_id')}" in sql


def test_every_kept_attribute_is_any_value(tables):
    parent, child, q = tables
    sql = parent.aggr(child, ..., n="count(child_id)").make_sql()
    assert f"ANY_VALUE({q('label')}) as {q('label')}" in sql
    assert f"ANY_VALUE({q('weight')}) as {q('weight')}" in sql


def test_renamed_kept_attribute_is_any_value(tables):
    parent, child, q = tables
    sql = parent.aggr(child, name="label", n="count(child_id)").make_sql()
    assert f"ANY_VALUE({q('label')}) as {q('name')}" in sql


def test_computed_attribute_is_unchanged(tables):
    parent, child, q = tables
    sql = parent.aggr(child, n="count(child_id)", total="sum(weight)").make_sql()
    assert "ANY_VALUE" not in sql
    assert f"count(child_id) as {q('n')}" in sql


def test_group_attribute_is_not_wrapped(tables):
    """An attribute of the aggregated operand has many values per group: it is left to the server."""
    parent, child, q = tables
    sql = parent.aggr(child, "color", n="count(child_id)").make_sql()
    assert "ANY_VALUE" not in sql


def test_restriction_keeps_attribute_names(tables):
    parent, child, q = tables
    sql = (parent.aggr(child, "label", n="count(child_id)") & "label = 'a'").make_sql()
    assert f"ANY_VALUE({q('label')}) as {q('label')}" in sql
    assert "(label = 'a')" in sql


def test_universal_set_aggregation_has_no_any_value(tables):
    parent, child, q = tables
    assert "ANY_VALUE" not in U("label").aggr(parent, n="count(*)").make_sql()
    assert "ANY_VALUE" not in U().aggr(child, n="count(*)").make_sql()


def test_keyless_grouping_operand_has_no_any_value(tables, keyless):
    """Built from a table without a primary key, a group can hold different values: the server refuses."""
    parent, child, q = tables
    assert "ANY_VALUE" not in (parent * keyless).aggr(child, "tag", "label", n="count(child_id)").make_sql()
    assert "ANY_VALUE" not in keyless.aggr(parent, "tag", n="count(*)").make_sql()


def test_singleton_grouping_operand_is_any_value(tables, singleton):
    """A singleton table holds one row or none: its attributes have one value per group."""
    parent, child, q = tables
    sql = (parent * singleton).aggr(child, "level", n="count(child_id)").make_sql()
    assert f"ANY_VALUE({q('level')}) as {q('level')}" in sql
    sql = singleton.aggr(child, "level", n="count(child_id)").make_sql()
    assert f"ANY_VALUE({q('level')}) as {q('level')}" in sql


def test_computed_kept_attribute_is_computed_in_a_subquery(tables):
    """The grouping operand computes a kept attribute before grouping; the SELECT wraps the column."""
    parent, child, q = tables
    sql = parent.proj(double="weight * 2").aggr(child, "double", n="count(child_id)").make_sql()
    assert f"ANY_VALUE({q('double')}) as {q('double')}" in sql
    assert "weight * 2" in sql


def test_top_ordered_by_an_input_column_stays_in_the_grouped_query(tables):
    """On PostgreSQL and DuckDB, dj.Top moves outside the GROUP BY only when its ORDER BY names selected attributes."""
    dj = importlib.import_module("datajoint")
    parent, child, q = tables
    per_parent = parent.aggr(child, "label", n="count(child_id)")
    outer = "SELECT * FROM ("
    postgresql = per_parent.connection.adapter.backend in ("postgresql", "duckdb")
    for order_by in ("count(child_id) DESC", "count(*) DESC", "max(n) DESC", "n DESC", "KEY"):
        assert not (per_parent & dj.Top(1, order_by=order_by)).make_sql().startswith(outer), order_by
    for order_by in ("length(label) DESC", "label, n DESC"):
        assert (per_parent & dj.Top(1, order_by=order_by)).make_sql().startswith(outer) == postgresql, order_by
    renamed = parent.aggr(child, name="label", n="count(child_id)")
    assert (renamed & dj.Top(1, order_by="length(name) DESC")).make_sql().startswith(outer) == postgresql


def test_aggregation_over_a_keyless_group_is_keyed(tables, keyless):
    """GROUP BY gives one row per key of the grouping operand, whatever the aggregated operand holds."""
    parent, child, q = tables
    per_parent = parent.aggr(parent.proj() * keyless, n_tags="count(tag)")
    assert per_parent._built_from_keyed_tables()
    sql = per_parent.aggr(child, "n_tags", n="count(child_id)").make_sql()
    assert f"ANY_VALUE({q('n_tags')}) as {q('n_tags')}" in sql


def test_complement_on_kept_attribute_wraps_the_aggregation(tables):
    """
    A correlated NOT EXISTS on a kept attribute goes in a WHERE around the aggregation.

    In HAVING, MySQL resolves the name inside the subquery to the input column, not to the
    selected ANY_VALUE, and rejects it. A positive restriction stays in the grouped query.
    """
    dj = importlib.import_module("datajoint")
    expression = importlib.import_module("datajoint.expression")
    parent, child, q = tables
    labels = make_table(parent.connection, "lab", ["label"], [], {})
    per_parent = parent.aggr(child, "label", n="count(child_id)")
    for result in (
        per_parent.restrict(dj.Not(labels), semantic_check=False),
        per_parent.restrict(dj.Not(labels.proj()), semantic_check=False),
    ):
        assert not isinstance(result, expression.Aggregation)
        assert isinstance(result.support[0], expression.Aggregation)
        assert any(form in result.make_sql() for form in ("NOT EXISTS", "NOT COALESCE"))  # the latter on DuckDB
    assert isinstance(per_parent.restrict(labels, semantic_check=False), expression.Aggregation)
    # A complement on the primary key needs no wrapper.
    parents = make_table(parent.connection, "other", ["parent_id"], [], {})
    assert isinstance(per_parent.restrict(dj.Not(parents), semantic_check=False), expression.Aggregation)
