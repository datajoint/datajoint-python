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


def make_table(connection, name, primary_key, secondary, lineage):
    """A table expression with a fixed heading, standing in for a declared table."""
    # Resolve the classes at call time: another unit test reimports datajoint, and
    # the query code checks isinstance against the classes currently imported.
    expression = importlib.import_module("datajoint.expression")
    heading = importlib.import_module("datajoint.heading")
    expr = expression.QueryExpression()
    expr._connection = connection
    expr._support = [connection.adapter.quote_identifier(name)]
    specs = [
        dict(heading.default_attribute_properties, name=n, type="int", in_key=n in primary_key, lineage=lineage.get(n))
        for n in (*primary_key, *secondary)
    ]
    expr._heading = heading.Heading(specs)
    return expr


@pytest.fixture(params=["mysql", "postgresql"])
def tables(request):
    adapters = importlib.import_module("datajoint.adapters")
    connection = SimpleNamespace(adapter=adapters.get_adapter(request.param), _config={"prune_subqueries": True})
    lineage = {"parent_id": "s.parent.parent_id", "child_id": "s.child.child_id"}
    parent = make_table(connection, "parent", ["parent_id"], ["label", "weight"], lineage)
    child = make_table(connection, "child", ["parent_id", "child_id"], ["color"], lineage)
    return parent, child, connection.adapter.quote_identifier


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
