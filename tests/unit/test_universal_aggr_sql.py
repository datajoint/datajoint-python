"""
SQL generated for dj.U(...).aggr, built without a database (#1661).

A group that is a union, an aggregation, or has computed or renamed attributes (a
projection, or a join with such a projection) becomes a subquery. A table, a join of tables, or
a restriction of these does not. The
integration tests in tests/integration/test_universal_aggr_group.py check the
results on MySQL and PostgreSQL.
"""

import importlib
from types import SimpleNamespace

import pytest

BACKENDS = ["mysql", "postgresql"]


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


@pytest.fixture(params=BACKENDS)
def tables(request):
    adapters = importlib.import_module("datajoint.adapters")
    connection = SimpleNamespace(adapter=adapters.get_adapter(request.param), _config={"prune_subqueries": True})
    lineage = {"parent_id": "s.parent.parent_id", "child_id": "s.child.child_id"}
    parent = make_table(connection, "parent", ["parent_id"], ["label"], lineage)
    child = make_table(connection, "child", ["parent_id", "child_id"], ["color"], lineage)
    info = make_table(connection, "parent_info", ["parent_id"], ["info"], lineage)
    return parent, child, info


def subquery_count(sql):
    return sql.count("(SELECT ")


def test_union_group_keeps_both_operands(tables):
    parent, _, info = tables
    union = (parent.proj() & "parent_id=1") + (info.proj() & "parent_id > 1")
    sql = U().aggr(union, n="count(*)").make_sql()
    assert "UNION" in sql
    assert "parent_info" in sql


def test_aggregation_group_keeps_its_group_by_and_having(tables):
    parent, child, _ = tables
    per_parent = parent.aggr(child, n="count(child_id)")
    sql = U().aggr(per_parent & "n > 0", k="count(*)").make_sql()
    assert sql.count("GROUP BY") == 1  # the inner one; dj.U() adds none
    assert subquery_count(sql) >= 1
    sql = U("label").aggr(parent.aggr(child, "label", n="count(child_id)"), total="sum(n)").make_sql()
    assert sql.count("GROUP BY") == 2


def test_computed_group_is_subquery(tables):
    _, child, _ = tables
    sql = U("parent_id").aggr(child.proj(score="child_id * 10"), m="max(score)").make_sql()
    # The SELECT that computes score is the group's own, without dj.U's GROUP BY.
    computing_select = sql[sql.index("child_id * 10") :].split(")", 1)[0]
    assert "GROUP BY" not in computing_select, sql


@pytest.mark.parametrize(
    "make_query",
    [
        lambda p, c: U("label").aggr(p * c.proj(score="child_id * 10"), m="max(score)"),
        lambda p, c: U("color").aggr(c.proj("color", pid="parent_id"), m="max(pid)"),
    ],
    ids=["join-with-computed-operand", "renamed"],
)
def test_group_by_is_outside_the_subquery(tables, make_query):
    parent, child, _ = tables
    sql = make_query(parent, child).make_sql()
    # dj.U's GROUP BY is the only one, after the subquery that computes or renames.
    assert sql.count("GROUP BY") == 1 and sql.rindex("GROUP BY") > sql.rindex(")"), sql


def test_renamed_group_attribute_with_another_column_name_is_subquery(tables):
    parent, _, _ = tables
    # The group's parent_id is the renamed label. dj.U must group by it, not by the parent_id column.
    sql = U("parent_id").aggr(parent.proj(parent_id="label", pid="parent_id"), n="count(*)").make_sql()
    assert subquery_count(sql) == 1, sql


@pytest.mark.parametrize("make_group", [lambda p, c: c, lambda p, c: c & "color = 'blue'", lambda p, c: p * c])
def test_table_and_join_groups_have_no_subquery(tables, make_group):
    parent, child, _ = tables
    sql = U("parent_id").aggr(make_group(parent, child), n="count(*)").make_sql()
    assert subquery_count(sql) == 0, sql


def test_universal_aggr_proj_dropping_aggregates_wraps_in_subquery(tables):
    """Projecting dj.U().aggr(...) without keeping its aggregates must keep one row (#1876)."""
    parent, _, _ = tables
    total = U().aggr(parent, n="count(*)")

    # Dropping all attributes or replacing with a constant must wrap the aggregation.
    sql_empty = total.proj().make_sql()
    assert subquery_count(sql_empty) == 1, sql_empty
    assert "count(*)" in sql_empty

    sql_const = total.proj(y="1").make_sql()
    assert subquery_count(sql_const) == 1, sql_const
    assert "count(*)" in sql_const

    sql_excluded = total.proj("-n").make_sql()
    assert subquery_count(sql_excluded) == 1, sql_excluded
    assert "count(*)" in sql_excluded

    # Dropping an aggregate while keeping a constant attribute also wraps.
    mixed = U().aggr(parent, c="1", n="count(*)")
    sql_mixed = mixed.proj("c").make_sql()
    assert subquery_count(sql_mixed) == 1, sql_mixed
    assert "count(*)" in sql_mixed

    # Keeping all attributes from the universal aggregation needs no extra subquery.
    sql_keep = total.proj("n").make_sql()
    assert subquery_count(sql_keep) == 0, sql_keep
    assert "count(*)" in sql_keep

    # Computing from the aggregate continues to wrap in a subquery.
    sql_derived = total.proj(m="n + 1").make_sql()
    assert subquery_count(sql_derived) == 1, sql_derived
    assert "count(*)" in sql_derived
