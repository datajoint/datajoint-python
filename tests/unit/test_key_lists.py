"""
Unit tests: the key lists of a delete send their keys as query parameters, in batches.

The connection is a mock that records each statement and its parameters.
"""

import datetime
import decimal
from unittest import mock

import pytest

from datajoint import delete
from datajoint.adapters import MySQLAdapter, PostgreSQLAdapter
from datajoint.delete import KeyLists
from datajoint.expand import Cond, Keys, Passed, and_, is_not_true


def _lists(keys_by_marker, adapter=None):
    conn = mock.MagicMock()
    conn.adapter = adapter or MySQLAdapter()
    conn.query.return_value.rowcount = 1
    conn.query.return_value.fetchone.return_value = (1,)
    lists = KeyLists(conn)
    terms = {}
    for name, keys in keys_by_marker.items():
        marker = f"{lists._prefix}{len(lists._lists)}"
        lists._lists[marker] = list(keys)
        terms[name] = Keys("`s`.`t`", marker, ("a", "b"))
    return lists, conn, terms


def _statements(conn):
    return [(call.args[0], call.kwargs.get("args", ())) for call in conn.query.call_args_list]


def test_a_key_list_runs_once_for_each_batch(monkeypatch):
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    keys = [(1, "x"), (2, "y"), (3, "z"), (4, "w"), (5, "v")]
    lists, conn, terms = _lists({"k": keys})
    assert lists.delete("`s`.`t`", terms["k"]) == 3  # one row for each of the three statements
    statements = _statements(conn)
    assert [sql for sql, _ in statements] == [
        "DELETE FROM `s`.`t` WHERE (`a`, `b`) IN ((%s, %s), (%s, %s))",
        "DELETE FROM `s`.`t` WHERE (`a`, `b`) IN ((%s, %s), (%s, %s))",
        "DELETE FROM `s`.`t` WHERE (`a`, `b`) IN ((%s, %s))",
    ]
    assert [args for _, args in statements] == [(1, "x", 2, "y"), (3, "z", 4, "w"), (5, "v")]


def test_a_batched_key_list_keeps_the_rest_of_the_restriction(monkeypatch):
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    lists, conn, terms = _lists({"k": [(1, "x"), (2, "y"), (3, "z")]})
    rest = Cond("`s`.`t`", ("`c` LIKE 'a%%'",))
    assert lists.count("`s`.`t`", and_([rest, terms["k"]])) == 2
    sql, args = _statements(conn)[0]
    assert sql == "SELECT COUNT(*) FROM `s`.`t` WHERE ((`c` LIKE 'a%%')) AND (`a`, `b`) IN ((%s, %s), (%s, %s))"
    assert args == (1, "x", 2, "y")


def test_a_key_list_under_renamed_attributes_is_batched(monkeypatch):
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    lists, conn, terms = _lists({"k": [(1, "x"), (2, "y"), (3, "z")]})
    lists.delete("`s`.`u`", Passed(terms["k"], (("a2", "a"), ("b2", "b"))))
    assert [sql for sql, _ in _statements(conn)] == [
        "DELETE FROM `s`.`u` WHERE (`a2`, `b2`) IN ((%s, %s), (%s, %s))",
        "DELETE FROM `s`.`u` WHERE (`a2`, `b2`) IN ((%s, %s))",
    ]


def test_the_longest_key_list_of_an_and_is_batched(monkeypatch):
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    lists, conn, terms = _lists({"short": [(9, "q")], "long": [(1, "x"), (2, "y"), (3, "z")]})
    lists.delete("`s`.`t`", and_([terms["short"], terms["long"]]))
    statements = _statements(conn)
    assert len(statements) == 2
    sql, args = statements[0]
    assert sql == "DELETE FROM `s`.`t` WHERE (((`a`, `b`) IN ((%s, %s)))) AND (`a`, `b`) IN ((%s, %s), (%s, %s))"
    assert args == (9, "q", 1, "x", 2, "y")  # in the order of the placeholders


def test_a_negated_key_list_is_sent_whole(monkeypatch):
    """A key list that a statement cannot split, such as one under a negation, is one OR of IN lists."""
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    lists, conn, terms = _lists({"k": [(1, "x"), (2, "y"), (3, "z")]})
    lists.count("`s`.`t`", is_not_true(terms["k"]))
    [(sql, args)] = _statements(conn)
    assert sql == (
        "SELECT COUNT(*) FROM `s`.`t` WHERE " "(((`a`, `b`) IN ((%s, %s), (%s, %s)) OR (`a`, `b`) IN ((%s, %s)))) IS NOT TRUE"
    )
    assert args == (1, "x", 2, "y", 3, "z")


def test_values_are_parameters_never_sql_text():
    """Strings, dates, numbers, and bytes go to the driver as parameters, whatever characters they hold."""
    keys = [
        ("a'b\\c%d_e", datetime.datetime(2026, 1, 2, 3, 4, 5, 678901)),
        (decimal.Decimal("1.10"), b"\x00\xff'"),
        (2**64 - 1, None),
    ]
    for adapter in (MySQLAdapter(), PostgreSQLAdapter()):
        lists, conn, terms = _lists({"k": keys}, adapter)
        lists.delete("t", terms["k"])
        [(sql, args)] = _statements(conn)
        assert "'" not in sql and "\\" not in sql and "2026" not in sql
        assert args == tuple(v for key in keys for v in key)


def test_an_empty_restriction_runs_nothing():
    lists, conn, terms = _lists({})
    assert lists.delete("`s`.`t`", False) == 0
    assert lists.count("`s`.`t`", False) == 0
    assert lists.materialize("`s`.`t`", ("a",), False) is False
    conn.query.assert_not_called()


def test_materialize_returns_false_when_no_row_is_selected():
    lists, conn, _ = _lists({})
    conn.query.return_value.fetchall.return_value = []
    heading = mock.MagicMock()
    heading._attributes = {"a": mock.MagicMock(sql_type="int")}
    with mock.patch("datajoint.table.FreeTable") as free:
        free.return_value.heading = heading
        assert lists.materialize("`s`.`t`", ("a",), Cond("`s`.`t`", ("`a` > 1",))) is False
    assert lists._lists == {}


def test_materialize_lists_each_key_once_and_reads_bytes():
    lists, conn, _ = _lists({}, PostgreSQLAdapter())
    conn.query.return_value.fetchall.return_value = [(1, memoryview(b"ab")), (1, memoryview(b"ab")), (2, memoryview(b"c"))]
    heading = mock.MagicMock()
    heading._attributes = {"a": mock.MagicMock(sql_type="integer"), "b": mock.MagicMock(sql_type="bytea")}
    with mock.patch("datajoint.table.FreeTable") as free:
        free.return_value.heading = heading
        keys = lists.materialize('"s"."t"', ("a", "b"), True)
    assert isinstance(keys, Keys) and keys.attrs == ("a", "b")
    assert lists._lists[keys.marker] == [(1, b"ab"), (2, b"c")]
    assert _statements(conn)[0][0] == 'SELECT DISTINCT "a", "b" FROM "s"."t"'


@pytest.mark.parametrize(
    "adapter, sql_type, expected",
    [
        (MySQLAdapter(), "float", "CAST(`x` AS DOUBLE)"),
        (MySQLAdapter(), "float unsigned", "CAST(`x` AS DOUBLE)"),
        (MySQLAdapter(), "double", "`x`"),
        (MySQLAdapter(), "int", "`x`"),
        (PostgreSQLAdapter(), "real", 'CAST("x" AS double precision)'),
        (PostgreSQLAdapter(), "double precision", '"x"'),
        (PostgreSQLAdapter(), "numeric(10,2)", '"x"'),
    ],
)
def test_single_precision_keys_are_read_as_double(adapter, sql_type, expected):
    assert adapter.exact_key_column(adapter.quote_identifier("x"), sql_type) == expected
