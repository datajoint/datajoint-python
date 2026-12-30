"""
Integration tests for delete_iter(): the delete of delete(), one table per next() (#1792).

The caller runs it in a ``with`` block. Leaving the block commits if every table
was deleted from; leaving it any other way, or calling cancel(), rolls back.
"""

import time
from unittest import mock

import pytest

import datajoint as dj
from datajoint.delete import KeyLists
from datajoint.errors import DataJointError, DuplicateError, LostConnectionError


@pytest.fixture
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, on each backend."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_diter_{backend}_{test_id}"
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.in_transaction:
        connection_by_backend.cancel_transaction()
    connection_by_backend.query(f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}")


@pytest.fixture
def tables(schema_by_backend):
    """Three subjects, each with two sessions, each with a master-part scan that has two fields."""
    schema = schema_by_backend

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        """

    @schema
    class Session(dj.Entry):
        definition = """
        -> Subject
        session_id : int32
        ---
        note : varchar(30)
        """

    @schema
    class Scan(dj.Entry):
        definition = """
        -> Session
        """

        class Field(dj.Part):
            definition = """
            -> master
            field_id : int32
            """

    Subject.insert([{"subject_id": s} for s in (1, 2, 3)])
    Session.insert([{"subject_id": s, "session_id": n, "note": "x"} for s in (1, 2, 3) for n in (1, 2)])
    Scan.insert(Session.keys())
    Scan.Field.insert([{**key, "field_id": f} for key in Session.keys() for f in (1, 2)])
    return Subject, Session, Scan


ALL_ROWS = [3, 6, 6, 12]
WITHOUT_ONE_SUBJECT = [2, 4, 4, 8]


def rows(tables):
    Subject, Session, Scan = tables
    return [len(t()) for t in (Subject, Session, Scan, Scan.Field)]


def leaves_first(tables):
    Subject, Session, Scan = tables
    return [t.full_table_name for t in (Scan.Field, Scan, Session, Subject)]


def assert_rolled_back_and_usable(tables):
    """Nothing was deleted, no transaction is open, and the connection still deletes and commits."""
    Subject = tables[0]
    assert not Subject.connection.in_transaction
    assert rows(tables) == ALL_ROWS
    (Subject & {"subject_id": 2}).delete(prompt=False)
    assert not Subject.connection.in_transaction
    assert rows(tables) == WITHOUT_ONE_SUBJECT


# --- iterating and committing ------------------------------------------------------


def test_deletes_one_table_per_step_leaves_first_and_commits(tables):
    Subject = tables[0]
    connection = Subject.connection
    names = leaves_first(tables)
    steps = []
    with (Subject & {"subject_id": 1}).delete_iter() as deletion:
        assert connection.in_transaction
        assert deletion.rows == {}
        for table, count in deletion:
            steps.append((table, count))
            assert deletion.rows == dict(steps)
            # this table is deleted from, and the next ones are not yet
            left = dict(zip(reversed(names), rows(tables)))
            full = dict(zip(reversed(names), ALL_ROWS))
            assert [full[t] - left[t] for t in names] == [deletion.rows.get(t, 0) for t in names]
        assert connection.in_transaction
    assert not connection.in_transaction
    assert steps == list(zip(names, [4, 2, 2, 1]))
    assert deletion.rows == dict(steps)
    # committed: a rollback now changes nothing
    connection.query("ROLLBACK")
    assert rows(tables) == WITHOUT_ONE_SUBJECT


def test_rows_equal_the_result_of_delete(tables):
    """delete_iter() and delete() report the same tables, in the same order, with the same counts."""
    Subject, Session, Scan = tables
    for seed in (
        Subject & {"subject_id": 1},
        Subject & (Session & "session_id = 1"),  # restricted by a descendant: read into a key list
        Scan.Field & {"subject_id": 3, "session_id": 1, "field_id": 1},
        Subject & {"subject_id": 99},
    ):
        with seed.delete_iter() as deletion:
            for _ in deletion:
                pass
            iterated = dict(deletion.rows)
            deletion.cancel()
        assert rows(tables) == ALL_ROWS
        Subject.connection.start_transaction()
        deleted = seed.delete(prompt=False)
        Subject.connection.cancel_transaction()
        assert list(iterated.items()) == list(deleted.items())


def test_empty_selection(tables):
    Subject = tables[0]
    with (Subject & {"subject_id": 99}).delete_iter() as deletion:
        for table, count in deletion:
            assert count == 0
    assert deletion.rows[Subject.full_table_name] == 0 and not any(deletion.rows.values())
    assert_rolled_back_and_usable(tables)


def test_called_on_a_table_class(tables):
    Subject = tables[0]
    with Subject.delete_iter() as deletion:
        assert [table for table, _ in deletion] == leaves_first(tables)
    assert rows(tables) == [0, 0, 0, 0]


# --- rolling back ------------------------------------------------------------------


def test_break_rolls_back(tables):
    Subject = tables[0]
    with Subject.delete_iter() as deletion:
        for table, count in deletion:
            assert count > 0
            break
    assert not any(deletion.rows.values())
    assert_rolled_back_and_usable(tables)


def test_leaving_without_iterating_rolls_back(tables):
    with tables[0].delete_iter() as deletion:
        pass
    assert deletion.rows == {}
    assert_rolled_back_and_usable(tables)


def test_break_on_the_last_table_rolls_back(tables):
    """The loop did not end: a caller that stops at the counts of the last table keeps every row."""
    Subject = tables[0]
    with Subject.delete_iter() as deletion:
        for table, count in deletion:
            if table == Subject.full_table_name and count > 1:
                break
    assert not any(deletion.rows.values())
    assert_rolled_back_and_usable(tables)


def test_caught_error_in_the_block(tables):
    """On PostgreSQL, a failed statement ends the transaction: leaving the block raises instead of reporting a delete."""
    Subject = tables[0]
    (Subject & {"subject_id": 3}).delete(prompt=False)
    connection = Subject.connection

    def delete():
        with (Subject & {"subject_id": 1}).delete_iter() as deletion:
            for _ in deletion:
                pass
            with pytest.raises(DuplicateError):
                Subject.insert1({"subject_id": 2})
        return deletion

    if connection.adapter.backend == "postgresql":
        with pytest.raises(DataJointError, match="not committed"):
            delete()
        assert rows(tables) == WITHOUT_ONE_SUBJECT
    else:
        assert delete().rows[Subject.full_table_name] == 1
        assert rows(tables) == [1, 2, 2, 4]
    assert not connection.in_transaction
    Subject.insert1({"subject_id": 4})  # the connection still works


@pytest.mark.parametrize("error", [RuntimeError, KeyboardInterrupt])
@pytest.mark.parametrize("finish", [False, True])
def test_exception_in_the_block_rolls_back(tables, error, finish):
    """An exception or Ctrl-C in the caller's code rolls back, also after the last table."""
    with pytest.raises(error):
        with tables[0].delete_iter() as deletion:
            for _ in deletion:
                if not finish:
                    raise error
            raise error
    assert not any(deletion.rows.values())
    assert_rolled_back_and_usable(tables)


def test_interrupt_during_a_delete_statement_rolls_back(tables):
    run = KeyLists.run
    deletes = []

    def interrupt_second_delete(self, sql, args=()):
        if sql.startswith("DELETE FROM "):
            deletes.append(sql)
            if len(deletes) == 2:
                raise KeyboardInterrupt
        return run(self, sql, args)

    with mock.patch.object(KeyLists, "run", interrupt_second_delete):
        with pytest.raises(KeyboardInterrupt):
            with tables[0].delete_iter() as deletion:
                for _ in deletion:
                    pass
    assert len(deletes) == 2
    assert_rolled_back_and_usable(tables)


def test_failed_rollback_closes_the_connection(tables):
    """If the rollback itself fails, the connection is closed, and is not left inside the transaction."""
    connection = tables[0].connection
    with mock.patch.object(connection, "cancel_transaction", side_effect=LostConnectionError("rollback failed")):
        with pytest.raises(LostConnectionError, match="rollback failed"):
            with tables[0].delete_iter() as deletion:
                next(deletion)
                deletion.cancel()
    assert not connection._in_transaction
    assert_rolled_back_and_usable(tables)


def test_blocked_by_a_foreign_key(tables):
    """The error of delete(): it rolls back at once, and the block then has nothing to commit."""
    steps = dj.Diagram._delete_steps
    Session = tables[1]

    def without_session(self, keys):
        return [(name, where) for name, where in steps(self, keys) if name != Session.full_table_name]

    with mock.patch.object(dj.Diagram, "_delete_steps", without_session):
        with tables[0].delete_iter() as deletion:
            with pytest.raises(DataJointError, match="Delete blocked by a foreign key.*Nothing was deleted"):
                for _ in deletion:
                    pass
            assert not Session.connection.in_transaction
            assert list(deletion) == []
    assert_rolled_back_and_usable(tables)


def test_transaction_ended_inside_the_block(tables):
    """If the caller ends the delete's transaction, the delete stops: later deletes would commit one by one."""
    connection = tables[0].connection
    with pytest.raises(DataJointError, match="no longer open"):
        with tables[0].delete_iter() as deletion:
            next(deletion)
            connection.cancel_transaction()
            next(deletion)
    assert rows(tables) == ALL_ROWS
    with pytest.raises(DataJointError, match="no longer open"):
        with tables[0].delete_iter() as deletion:
            for _ in deletion:
                pass
            connection.cancel_transaction()
    assert_rolled_back_and_usable(tables)


# --- cancel ------------------------------------------------------------------------


def test_cancel_after_the_loop(tables):
    connection = tables[0].connection
    with tables[0].delete_iter() as deletion:
        for _ in deletion:
            pass
        assert all(deletion.rows.values())
        deletion.cancel()
        assert not connection.in_transaction
        assert deletion.rows == dict.fromkeys(leaves_first(tables), 0)
        assert rows(tables) == ALL_ROWS
        deletion.cancel()  # has no further effect
    assert_rolled_back_and_usable(tables)


def test_cancel_inside_the_loop_stops_it(tables):
    seen = []
    with tables[0].delete_iter() as deletion:
        for table, _ in deletion:
            seen.append(table)
            deletion.cancel()
    assert seen == leaves_first(tables)[:1]
    assert deletion.rows == {seen[0]: 0}
    assert_rolled_back_and_usable(tables)


def test_cancel_leaves_later_work_in_the_block_alone(tables):
    """After cancel(), leaving the block neither commits nor rolls back a transaction the caller opened since."""
    connection = tables[0].connection
    with tables[0].delete_iter() as deletion:
        next(deletion)
        deletion.cancel()
        connection.start_transaction()
    assert connection.in_transaction
    connection.cancel_transaction()
    assert_rolled_back_and_usable(tables)


def test_cancel_outside_the_block_is_refused(tables):
    deletion = (tables[0] & {"subject_id": 1}).delete_iter()
    with pytest.raises(DataJointError, match="only inside its with block"):
        deletion.cancel()
    with deletion:
        for _ in deletion:
            pass
    with pytest.raises(DataJointError, match="only inside its with block"):
        deletion.cancel()
    assert rows(tables) == WITHOUT_ONE_SUBJECT


# --- verify ------------------------------------------------------------------------


def test_verify_match_commits(tables):
    seed = tables[0] & {"subject_id": 1}
    counts = seed.cascade().counts()
    with seed.delete_iter(verify=counts) as deletion:
        for _ in deletion:
            pass
    assert deletion.rows == counts
    assert rows(tables) == WITHOUT_ONE_SUBJECT


def test_verify_mismatch_rolls_back(tables):
    """The counts are compared after the last table."""
    Subject, Session, Scan = tables
    preview = Subject.cascade()
    preview.counts()
    Session.insert1({"subject_id": 1, "session_id": 3, "note": "new"})
    seen = []
    with pytest.raises(DataJointError, match="expected 6, deleted 7.*Nothing was deleted"):
        with preview.delete_iter(verify=True) as deletion:
            for table, _ in deletion:
                seen.append(table)
    assert seen == leaves_first(tables)
    assert not Subject.connection.in_transaction
    assert rows(tables) == [3, 7, 6, 12]


def test_verify_mismatch_caught_in_the_block_is_not_committed(tables):
    with tables[0].delete_iter(verify={}) as deletion:
        with pytest.raises(DataJointError, match="differs from the expected counts"):
            for _ in deletion:
                pass
    assert not any(deletion.rows.values())
    assert_rolled_back_and_usable(tables)


@pytest.mark.parametrize("change", ["missing", "extra"])
def test_verify_with_another_set_of_tables(tables, change):
    """A table that only one side names counts as 0 rows on the other."""
    seed = tables[0] & {"subject_id": 1}
    counts = seed.cascade().counts()
    if change == "missing":
        del counts[tables[1].full_table_name]
        message = "expected 0, deleted 2"
    else:
        counts["`other`.`table`"] = 5
        message = "`other`.`table`: expected 5, deleted 0"
    with pytest.raises(DataJointError, match=message):
        with seed.delete_iter(verify=counts) as deletion:
            for _ in deletion:
                pass
    assert_rolled_back_and_usable(tables)


def test_verify_arguments_are_checked_as_in_delete(tables):
    Subject = tables[0]
    with pytest.raises(DataJointError, match=r"delete_iter\(verify=True\) has no counts"):
        Subject.delete_iter(verify=True)
    with pytest.raises(DataJointError, match=r"delete_iter\(verify=True\).*never called"):
        Subject.cascade().delete_iter(verify=True)
    with pytest.raises(DataJointError, match="verify takes"):
        Subject.delete_iter(verify=5)
    with pytest.raises(ValueError, match="part_integrity must be"):
        Subject.delete_iter(part_integrity="other")


# --- transactions ------------------------------------------------------------------


@pytest.mark.parametrize("commit", [True, False])
def test_inside_the_callers_transaction(tables, commit):
    """With transaction=False the delete neither commits nor rolls back: the caller does."""
    connection = tables[0].connection
    connection.start_transaction()
    with (tables[0] & {"subject_id": 1}).delete_iter(transaction=False) as deletion:
        for _ in deletion:
            pass
        with pytest.raises(DataJointError, match="cannot be cancelled"):
            deletion.cancel()
    assert connection.in_transaction
    assert rows(tables) == WITHOUT_ONE_SUBJECT
    if commit:
        connection.commit_transaction()
    else:
        connection.cancel_transaction()
    assert rows(tables) == (WITHOUT_ONE_SUBJECT if commit else ALL_ROWS)
    assert list(deletion.rows.values()) == [4, 2, 2, 1]


@pytest.mark.parametrize("leave", ["break", "exception"])
def test_leaving_early_without_its_own_transaction(tables, leave):
    """The rows already deleted stay pending in the caller's transaction."""
    connection = tables[0].connection
    connection.start_transaction()
    try:
        with tables[0].delete_iter(transaction=False) as deletion:
            for _ in deletion:
                if leave == "exception":
                    raise RuntimeError
                break
    except RuntimeError:
        assert leave == "exception"
    assert connection.in_transaction
    assert rows(tables) == [3, 6, 6, 0]
    assert list(deletion.rows.values()) == [12]
    connection.cancel_transaction()
    assert_rolled_back_and_usable(tables)


def test_refused_inside_an_open_transaction(tables):
    connection = tables[0].connection
    connection.start_transaction()
    with pytest.raises(DataJointError, match="Set transaction=False"):
        with tables[0].delete_iter():
            pytest.fail("the block must not run")
    assert connection.in_transaction  # the caller's transaction is untouched
    connection.cancel_transaction()
    assert_rolled_back_and_usable(tables)


# --- using the object --------------------------------------------------------------


def test_iterating_outside_the_block_is_refused(tables):
    deletion = tables[0].delete_iter()
    with pytest.raises(DataJointError, match="with block"):
        for _ in deletion:
            pass
    assert_rolled_back_and_usable(tables)
    with deletion:
        pass
    with pytest.raises(DataJointError, match="with block"):
        next(deletion)


def test_entering_twice_is_refused(tables):
    deletion = tables[0].delete_iter()
    with deletion:
        pass
    with pytest.raises(DataJointError, match="already started"):
        with deletion:
            pytest.fail("the block must not run")
    assert_rolled_back_and_usable(tables)


# --- which rows --------------------------------------------------------------------


def test_part_integrity_enforce_raises_before_anything_is_deleted(tables):
    Scan = tables[2]
    seed = Scan.Field & {"subject_id": 1, "session_id": 1, "field_id": 1}
    with pytest.raises(DataJointError, match="before its master"):
        with seed.delete_iter(part_integrity="enforce"):
            pytest.fail("the block must not run")
    assert_rolled_back_and_usable(tables)


def test_diagram_delete_iter(tables):
    Subject = tables[0]
    diagram = (Subject & {"subject_id": 1}).cascade()
    diagram.counts()
    with diagram.delete_iter(verify=True) as deletion:
        assert [table for table, _ in deletion] == leaves_first(tables)
    assert rows(tables) == WITHOUT_ONE_SUBJECT


def test_diagram_not_closed_downward_is_refused(tables):
    with pytest.raises(DataJointError, match="not closed downward"):
        tables[1].trace().delete_iter()
    assert_rolled_back_and_usable(tables)
