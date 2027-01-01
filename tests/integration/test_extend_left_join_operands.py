"""
Rows of ``extend()`` when its right operand computes an attribute or is itself a join (#1874, #1875).

``extend()`` is a left join: every row of the left operand is kept, with NULL for the right
operand's attributes when there is no match. A computed attribute must therefore be computed
for the rows of the right operand alone, inside a subquery (#1874), and a right operand that
is a join must be left-joined as a whole, not table by table (#1875). The SQL shape is checked
without a database in tests/unit/test_left_join_right_operand_sql.py. All tests run on MySQL
and PostgreSQL.
"""

import time

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """Create a fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_extend_left_{backend}_{test_id}"[:64]
    drop = f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}"
    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(drop)
        except Exception:
            pass

    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema

    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(drop)
        except Exception:
            pass


@pytest.fixture(scope="function")
def tables(schema_by_backend):
    schema = schema_by_backend

    @schema
    class Subject(dj.Manual):
        definition = """
        subject_id : int32
        """

    @schema
    class Note(dj.Manual):
        definition = """
        -> Subject
        ---
        note : varchar(20)
        """

    @schema
    class Setting(dj.Manual):
        definition = """
        ---
        rate : int32
        """

    @schema
    class Room(dj.Manual):
        definition = """
        ---
        room : int32
        """

    Subject.insert([(1,), (2,), (3,)])
    Note.insert([(1, "a"), (2, "b")])  # subject 3 has no note
    Setting.insert1({"rate": 7})  # Room stays empty
    return Subject, Note, Setting, Room


def test_extend_with_computed_attribute_nulls_unmatched_rows(tables):
    """#1874: the computed attribute is NULL for a row with no match, not a value."""
    Subject, Note, _, _ = tables
    query = Subject.extend(Note.proj(has_note="1"))
    rows = {row["subject_id"]: row["has_note"] for row in query.to_dicts()}
    assert rows == {1: 1, 2: 1, 3: None}


def test_extend_with_computed_expression_nulls_unmatched_rows(tables):
    """#1874: an expression that gives NULL a value still yields NULL for no match."""
    Subject, Note, _, _ = tables
    query = Subject.extend(Note.proj(label="coalesce(note, 'none')"))
    rows = {row["subject_id"]: row["label"] for row in query.to_dicts()}
    assert rows == {1: "a", 2: "b", 3: None}


def test_extend_by_join_without_common_attributes_keeps_left_rows(tables):
    """#1875: the left rows are kept when the join operand returns no row."""
    Subject, _, Setting, Room = tables
    query = Subject.extend(Setting * Room)
    rows = query.to_dicts()
    assert {row["subject_id"] for row in rows} == {1, 2, 3}
    assert all(row["rate"] is None and row["room"] is None for row in rows)


def test_extend_by_join_without_common_attributes_with_a_row(tables):
    """#1875: a join operand with a row extends every left row with it once."""
    Subject, _, Setting, Room = tables
    Room.insert1({"room": 5})
    query = Subject.extend(Setting * Room)
    rows = {(row["subject_id"], row["rate"], row["room"]) for row in query.to_dicts()}
    assert rows == {(1, 7, 5), (2, 7, 5), (3, 7, 5)}
