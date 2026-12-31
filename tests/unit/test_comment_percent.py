"""A comment keeps a literal percent sign through the formatting of the statement.

``Connection.query`` always formats the statement with its arguments, even when
there are none, so a ``%`` written into DDL is read as a placeholder: MySQL
raises "not enough arguments for format string" and PostgreSQL "tuple index out
of range". The comment literal doubles the sign, the way ``_comment_literal`` in
migrate.py already does, so the comment is stored as declared.
"""

import pytest

from datajoint.adapters import get_adapter

PERCENT_COMMENTS = ["table 50% done", "100%% done", "50%", "%"]


@pytest.fixture
def mysql():
    return get_adapter("mysql")


@pytest.fixture
def postgres():
    pytest.importorskip("psycopg2")
    return get_adapter("postgresql")


@pytest.mark.parametrize("comment", PERCENT_COMMENTS)
def test_mysql_comment_keeps_the_percent(mysql, comment):
    """The formatted statement holds the comment as declared."""
    literal = mysql.quote_comment(comment)
    assert literal % () == f'"{comment}"'


@pytest.mark.parametrize("comment", PERCENT_COMMENTS)
def test_postgres_comment_keeps_the_percent(postgres, comment):
    """The formatted statement holds the comment as declared."""
    literal = postgres.quote_comment(comment)
    assert literal % () == f"'{comment}'"


@pytest.mark.parametrize("comment", PERCENT_COMMENTS)
def test_duckdb_comment_keeps_the_percent(comment):
    """The formatted statement holds the comment as declared."""
    pytest.importorskip("duckdb")
    assert get_adapter("duckdb").quote_comment(comment) % () == f"'{comment}'"


def test_mysql_create_table_sql_keeps_the_percent(mysql):
    """Column and table comments of a created table survive the formatting."""
    sql = mysql.create_table_sql(
        "`s`.`t`",
        [{"name": "note", "type": "varchar(16)", "nullable": False, "comment": "col 50% done"}],
        ["note"],
        [],
        [],
        comment="table 50% done",
    )

    formatted = sql % ()
    assert 'COMMENT "col 50% done"' in formatted
    assert formatted.endswith('COMMENT="table 50% done"')
