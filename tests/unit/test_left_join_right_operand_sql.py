"""
SQL generated for the right operand of a left join, built without a database (#1874, #1875).

A left join fills the right side with NULL when there is no match, so a right operand that
computes an attribute (a projection) or is itself a join must be read in a subquery: a
computed expression in the outer SELECT would give unmatched rows a value instead of NULL
(#1874), and the tables of a join operand are only joined table by table, so only its first
table is left-joined and the rest drop the rows of the left operand (#1875). The integration
tests in tests/integration/test_extend_left_join_operands.py check the rows on MySQL and
PostgreSQL.
"""

import importlib
from types import SimpleNamespace

import pytest

BACKENDS = ["mysql", "postgresql"]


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
    lineage = {"subject_id": "s.subject.subject_id", "note": "s.note.note", "rate": "s.setting.rate", "room": "s.room.room"}
    subject = make_table(connection, "subject", ["subject_id"], [], lineage)
    note = make_table(connection, "note", ["subject_id"], ["note"], lineage)
    setting = make_table(connection, "setting", [], ["rate"], lineage)
    room = make_table(connection, "room", [], ["room"], lineage)
    return subject, note, setting, room


def test_extend_with_computed_attribute_reads_right_operand_in_subquery(tables):
    """#1874: the computed attribute must be evaluated for the rows of other alone."""
    subject, note, _, _ = tables
    sql = subject.extend(note.proj(has_note="1")).make_sql()
    assert "LEFT JOIN (SELECT" in sql
    assert "USING" in sql
    # The expression is computed in the subquery, not in the outer SELECT list.
    outer_select = sql[len("SELECT ") : sql.index(" FROM ")]
    assert "1 as" not in outer_select.lower()


def test_extend_with_join_without_common_attributes_reads_right_operand_in_subquery(tables):
    """#1875: the whole join operand must be left-joined as one subquery, not table by table."""
    subject, _, setting, room = tables
    sql = subject.extend(setting * room).make_sql()
    assert "LEFT JOIN (SELECT" in sql
    # The cross join belongs to the subquery: nothing is joined to subject after it but the subquery.
    after_left_join = sql[sql.index("LEFT JOIN (SELECT") :]
    assert after_left_join.count(" CROSS JOIN ") == 1
    assert after_left_join.rstrip().split(") as ")[-1].find("CROSS JOIN") == -1


def test_inner_join_with_computed_attribute_is_not_wrapped(tables):
    """Only a left join needs the subquery: an inner join drops the unmatched rows anyway."""
    subject, note, _, _ = tables
    sql = (subject * note.proj(has_note="1")).make_sql()
    assert "LEFT JOIN" not in sql
    assert "(SELECT" not in sql


def test_extend_with_plain_table_keeps_direct_left_join(tables):
    """A single table operand with no computed attribute joins directly, as before."""
    subject, _, _, room = tables
    sql = subject.extend(room).make_sql()
    assert "(SELECT" not in sql
    assert "LEFT JOIN " in sql
