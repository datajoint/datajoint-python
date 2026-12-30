"""
Integration tests for deleting a diagram.

``Diagram.delete()`` deletes exactly the rows of a diagram that is closed
downward, and refuses any other diagram. ``Table.delete()`` is
``self.cascade().delete()``. A restriction that a DELETE could not evaluate
once other tables are deleted from is read into a key list in client memory
first, so the rows deleted equal the preview's counts.
"""

import logging
import time
from unittest import mock

import pytest

import datajoint as dj
from datajoint.delete import KeyLists
from datajoint.errors import DataJointError


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, on each backend."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_dplan_{backend}_{test_id}"[:64]
    quoted = connection_by_backend.adapter.quote_identifier(schema_name)
    connection_by_backend.query(f"DROP DATABASE IF EXISTS {quoted}")
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.is_connected:
        connection_by_backend.query(f"DROP DATABASE IF EXISTS {quoted}")


def _rows(tables):
    return {t.full_table_name: len(t()) for t in tables}


def delete_matches_preview(diagram, tables):
    """Delete ``diagram`` and check that the rows removed from each table equal its preview counts."""
    counts = diagram.counts()
    before = _rows(tables)
    deleted = diagram.delete(prompt=False)
    after = _rows(tables)
    assert deleted == counts
    for name in before:
        assert counts.get(name, 0) == before[name] - after[name], name
    return counts


@pytest.fixture
def k_schema(schema_by_backend):
    """Subject, Session (with quality), Trial, and Flag, which references Subject through a nullable key."""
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
        quality : int32
        """

    @schema
    class Trial(dj.Entry):
        definition = """
        -> Session
        trial_id : int32
        """

    @schema
    class Flag(dj.Entry):
        definition = """
        flag_id : int32
        ---
        -> [nullable] Subject
        """

    Subject.insert([{"subject_id": s} for s in (1, 2, 3, 4)])
    Session.insert(
        [
            {"subject_id": 1, "session_id": 1, "quality": 0},
            {"subject_id": 1, "session_id": 2, "quality": 1},
            {"subject_id": 2, "session_id": 1, "quality": 1},
            {"subject_id": 2, "session_id": 2, "quality": 1},
            {"subject_id": 3, "session_id": 1, "quality": 0},
        ]
    )
    Trial.insert([{**k, "trial_id": t} for k in Session.keys() for t in (1, 2)])
    Flag.insert([{"flag_id": 1, "subject_id": 1}, {"flag_id": 2, "subject_id": 3}, {"flag_id": 3, "subject_id": None}])
    return Subject, Session, Trial, Flag


# --- which diagrams can be deleted -------------------------------------------------


def test_only_diagrams_closed_downward_can_be_deleted(k_schema):
    Subject, Session, Trial, Flag = k_schema
    seed = Session & {"subject_id": 1}
    refused = {
        "dj.Diagram()": dj.Diagram(Session),
        '"up"': seed.trace(),
        "max_steps=1": seed.cascade(max_steps=1),
        "remove()": seed.cascade().remove(Trial),
        "prune()": seed.cascade().prune(),
        "right operand is not closed upward": seed.cascade() - (Session & {"session_id": 2}),
        "right operand is not closed downward": seed.cascade() + dj.Diagram(Flag),
    }
    before = _rows([Subject, Session, Trial, Flag])
    for reason, diagram in refused.items():
        with pytest.raises(DataJointError, match="cannot be deleted: it is not closed downward") as error:
            diagram.delete(prompt=False)
        assert reason in str(error.value), (reason, str(error.value))
    assert _rows([Subject, Session, Trial, Flag]) == before


def test_cascade_delete_returns_counts(k_schema):
    Subject, Session, Trial, Flag = k_schema
    counts = delete_matches_preview((Session & {"subject_id": 1}).cascade(), [Subject, Session, Trial, Flag])
    assert counts[Session.full_table_name] == 2 and counts[Trial.full_table_name] == 4
    assert len(Subject()) == 4


def test_table_delete_returns_the_counts_of_every_table(k_schema):
    """Table.delete() returns the counts of every table it deleted from, as Diagram.delete() does."""
    Subject, Session, Trial, Flag = k_schema
    preview = (Subject & {"subject_id": 1}).cascade().counts()
    deleted = (Subject & {"subject_id": 1}).delete(prompt=False)
    assert isinstance(deleted, dict)
    assert deleted[Subject.full_table_name] == 1
    assert deleted[Session.full_table_name] == preview[Session.full_table_name] > 0
    assert deleted[Trial.full_table_name] == preview[Trial.full_table_name] > 0
    assert {name: n for name, n in deleted.items() if n} == {name: n for name, n in preview.items() if n}
    assert len(Session & {"subject_id": 1}) == 0 and len(Trial & {"subject_id": 1}) == 0
    assert sorted(Flag.to_arrays("flag_id").tolist()) == [2, 3]


def test_union_and_intersection_of_cascades(k_schema):
    Subject, Session, Trial, Flag = k_schema
    union = (Subject & {"subject_id": 1}).cascade() + (Session & {"subject_id": 2, "session_id": 1}).cascade()
    counts = delete_matches_preview(union, [Subject, Session, Trial, Flag])
    assert counts[Session.full_table_name] == 3
    assert sorted(Subject.to_arrays("subject_id").tolist()) == [2, 3, 4]


# --- restrictions held as keys (#1496) ------------------------------------------------


def test_seed_restricted_by_a_descendant(k_schema):
    """#1496: Subject & (Session & "quality = 0") deletes subjects 1 and 3 with all their rows."""
    Subject, Session, Trial, Flag = k_schema
    seed = Subject & (Session & "quality = 0")
    counts = delete_matches_preview(seed.cascade(), [Subject, Session, Trial, Flag])
    assert counts[Subject.full_table_name] == 2
    assert sorted(Subject.to_arrays("subject_id").tolist()) == [2, 4]
    assert Flag.to_arrays("flag_id").tolist() == [3]


def test_seed_anti_restricted_by_a_descendant(k_schema):
    """Subject - (Session & "quality = 0") deletes subjects 2 and 4 only, not the others once sessions are gone."""
    Subject, Session, Trial, Flag = k_schema
    seed = Subject - (Session & "quality = 0")
    assert seed.delete(prompt=False)[Subject.full_table_name] == 2
    assert sorted(Subject.to_arrays("subject_id").tolist()) == [1, 3]
    assert len(Session()) == 3


def test_self_referencing_seed(k_schema):
    """A seed whose restriction reads its own table: the sessions of subjects that have a quality-0 session."""
    Subject, Session, Trial, Flag = k_schema
    seed = Session & (dj.U("subject_id") & (Session & "quality = 0"))
    counts = delete_matches_preview(seed.cascade(), [Subject, Session, Trial, Flag])
    assert counts[Session.full_table_name] == 3
    assert sorted(Session.to_arrays("subject_id").tolist()) == [2, 2]


def test_restriction_on_a_table_neither_ancestor_nor_descendant(k_schema):
    """(Session - Flag).cascade() + (Flag & flag 1).cascade() keeps the sessions of subject 1, whose flag is deleted."""
    Subject, Session, Trial, Flag = k_schema
    diagram = (Session - Flag).cascade() + (Flag & {"flag_id": 1}).cascade()
    counts = delete_matches_preview(diagram, [Subject, Session, Trial, Flag])
    assert counts[Session.full_table_name] == 2 and counts[Flag.full_table_name] == 1
    assert sorted(Session.to_arrays("subject_id").tolist()) == [1, 1, 3]


def test_cascade_minus_trace(k_schema):
    """Subject.cascade() less the trace of the subjects with a quality-0 session deletes subjects 2 and 4 only."""
    Subject, Session, Trial, Flag = k_schema
    diagram = Subject.cascade() - (Subject & (Session & "quality = 0")).trace()
    counts = delete_matches_preview(diagram, [Subject, Session, Trial, Flag])
    assert counts[Subject.full_table_name] == 2
    assert sorted(Subject.to_arrays("subject_id").tolist()) == [1, 3]
    # every session, trial, and flag that references a subject is deleted
    assert len(Session()) == 0 and len(Trial()) == 0 and Flag.to_arrays("flag_id").tolist() == [3]


def test_parallel_foreign_keys_to_a_node_held_as_keys(schema_by_backend):
    """A child with two foreign keys to a node held as keys selects its own rows before anything is deleted."""
    schema = schema_by_backend

    @schema
    class Ext(dj.Entry):
        definition = """
        ext_id : int32
        """

    @schema
    class Pair(dj.Entry):
        definition = """
        -> Ext.proj(a='ext_id')
        -> Ext.proj(b='ext_id')
        """

    Ext.insert([{"ext_id": i} for i in (1, 2, 3)])
    Pair.insert([{"a": 1, "b": 2}, {"a": 2, "b": 3}, {"a": 3, "b": 3}])
    seed = Ext & (Pair & "a = 1").proj(ext_id="a")  # restricted by a descendant: held as keys
    counts = delete_matches_preview(seed.cascade(), [Ext, Pair])
    assert counts[Ext.full_table_name] == 1 and counts[Pair.full_table_name] == 1
    assert sorted(zip(*Pair.to_arrays("a", "b"))) == [(2, 3), (3, 3)]


def test_a_statement_that_refers_to_the_same_keys_twice(schema_by_backend):
    """
    A DELETE that refers to one key list twice deletes the rows the preview counts.

    An "enforce" delete deletes the parts it compares with their master as the
    parts of the masters it holds, read from a key list; a child that
    references two such parts under renamed attributes reads that list twice.
    """
    schema = schema_by_backend

    @schema
    class Lab(dj.Entry):
        definition = """
        lab_id : int32
        """

    @schema
    class Rig(dj.Entry):
        definition = """
        rig_id : int32
        ---
        -> Lab
        """

        class Left(dj.Part):
            definition = """
            -> master
            left_id : int32
            ---
            -> Lab
            """

        class Right(dj.Part):
            definition = """
            -> master
            right_id : int32
            ---
            -> Lab
            """

    @schema
    class Link(dj.Entry):
        definition = """
        -> Rig.Left.proj(rig_a='rig_id')
        -> Rig.Right.proj(rig_b='rig_id')
        """

    Lab.insert([{"lab_id": i} for i in (1, 2)])
    Rig.insert([{"rig_id": i, "lab_id": i} for i in (1, 2)])
    Rig.Left.insert([{"rig_id": i, "left_id": 0, "lab_id": i} for i in (1, 2)])
    Rig.Right.insert([{"rig_id": i, "right_id": 0, "lab_id": i} for i in (1, 2)])
    Link.insert(
        [
            {"rig_a": 1, "left_id": 0, "rig_b": 1, "right_id": 0},
            {"rig_a": 1, "left_id": 0, "rig_b": 2, "right_id": 0},
            {"rig_a": 2, "left_id": 0, "rig_b": 2, "right_id": 0},
        ]
    )
    counts = (Lab & {"lab_id": 1}).cascade(part_integrity="enforce").counts()
    deleted = (Lab & {"lab_id": 1}).delete(prompt=False, part_integrity="enforce")
    assert deleted[Lab.full_table_name] == counts[Lab.full_table_name] == 1
    assert counts[Rig.full_table_name] == 1 and counts[Link.full_table_name] == 2
    assert Link.keys() == [{"rig_a": 2, "left_id": 0, "rig_b": 2, "right_id": 0}]


def test_no_temporary_table_is_created(k_schema):
    """The keys a delete reads stay in client memory: no statement creates a table."""
    Subject, Session, Trial, Flag = k_schema
    statements = []
    run = KeyLists.run

    def recording_run(self, sql, args=()):
        statements.append(sql)
        return run(self, sql, args)

    with mock.patch.object(KeyLists, "run", recording_run):
        counts = (Subject & (Session & "quality = 0")).cascade().counts()
        deleted = (Subject & (Session & "quality = 0")).delete(prompt=False)
    assert deleted == counts and counts[Subject.full_table_name] == 2
    assert statements and not any("CREATE" in sql.upper() or "TEMPORARY" in sql.upper() for sql in statements)


def test_blocked_delete_says_whether_it_was_rolled_back(k_schema):
    """A foreign key that blocks a DELETE rolls back the delete's own transaction; without one, earlier DELETEs stand."""
    Subject, Session, Trial, Flag = k_schema
    steps = dj.Diagram._delete_steps

    def without_session(self, keys):  # Session's DELETE is skipped, so its rows block Subject's
        return [(name, where) for name, where in steps(self, keys) if name != Session.full_table_name]

    before = _rows([Subject, Session, Trial, Flag])
    with mock.patch.object(dj.Diagram, "_delete_steps", without_session):
        with pytest.raises(DataJointError, match="Delete blocked by a foreign key") as blocked:
            (Subject & {"subject_id": 1}).delete(prompt=False)
        assert "Nothing was deleted." in str(blocked.value)
        assert _rows([Subject, Session, Trial, Flag]) == before
        with pytest.raises(DataJointError, match="were not rolled back") as blocked:
            (Subject & {"subject_id": 1}).delete(prompt=False, transaction=False)
        assert "Nothing was deleted" not in str(blocked.value)
    assert len(Trial & {"subject_id": 1}) == 0  # deleted before the blocked DELETE
    assert len(Session & {"subject_id": 1}) == 2 and len(Subject & {"subject_id": 1}) == 1


# --- verify and prompt ------------------------------------------------------------


def test_verify_true_needs_counts(k_schema):
    Subject, Session, Trial, Flag = k_schema
    cascade = (Session & {"subject_id": 1}).cascade()
    with pytest.raises(DataJointError, match="counts\\(\\) was never called"):
        cascade.delete(verify=True, prompt=False)
    with pytest.raises(DataJointError, match="verify=True"):
        (Session & {"subject_id": 1}).delete(verify=True, prompt=False)
    assert len(Session()) == 5


def test_verify_passes_and_rolls_back(k_schema):
    Subject, Session, Trial, Flag = k_schema
    cascade = (Session & {"subject_id": 2}).cascade()
    cascade.counts()
    Trial.insert1({"subject_id": 2, "session_id": 1, "trial_id": 3})  # changes the count of Trial
    before = _rows([Subject, Session, Trial, Flag])
    with pytest.raises(DataJointError, match="differs from the expected counts") as error:
        cascade.delete(verify=True, prompt=False)
    assert Trial.full_table_name in str(error.value)
    assert "Nothing was deleted." in str(error.value)
    assert _rows([Subject, Session, Trial, Flag]) == before
    cascade.counts()
    assert cascade.delete(verify=True, prompt=False)[Trial.full_table_name] == 5
    # Table.delete takes the counts of a preview as a dict
    preview = (Session & {"subject_id": 1}).cascade().counts()
    assert (Session & {"subject_id": 1}).delete(verify=preview, prompt=False)[Session.full_table_name] == 2


def test_verify_mismatch_without_own_transaction_says_rows_stay_deleted(k_schema):
    """
    Without its own transaction, a delete whose counts differ from verify is not rolled back:
    the message says so, whether the delete commits at once or joins the caller's transaction.
    """
    Subject, Session, Trial, Flag = k_schema
    connection = Session.connection

    # transaction=False with no open transaction: the rows are deleted and committed
    cascade = (Session & {"subject_id": 2}).cascade()
    cascade.counts()
    Trial.insert1({"subject_id": 2, "session_id": 1, "trial_id": 3})  # changes the count of Trial
    with pytest.raises(DataJointError, match="differs from the expected counts") as error:
        cascade.delete(verify=True, prompt=False, transaction=False)
    assert "were not rolled back" in str(error.value)
    assert "Nothing was deleted" not in str(error.value)
    assert len(Session & {"subject_id": 2}) == 0  # deleted, as the message says

    # transaction=True inside the caller's transaction, with prompt=False: the deletes are
    # pending in the caller's transaction, which decides
    cascade = (Session & {"subject_id": 1}).cascade()
    cascade.counts()
    Trial.insert1({"subject_id": 1, "session_id": 1, "trial_id": 9})
    connection.start_transaction()
    try:
        with pytest.raises(DataJointError, match="differs from the expected counts") as error:
            cascade.delete(verify=True, prompt=False)
        assert "were not rolled back" in str(error.value)
        assert "caller's transaction" in str(error.value)
        assert len(Session & {"subject_id": 1}) == 0  # pending in the caller's transaction
    finally:
        connection.cancel_transaction()
    assert len(Session & {"subject_id": 1}) == 2  # the caller rolled back


def test_prompt_shows_counts_and_commits(k_schema, caplog):
    Subject, Session, Trial, Flag = k_schema
    with mock.patch("builtins.input", return_value="yes"), caplog.at_level(logging.INFO, logger="datajoint"):
        deleted = (Session & {"subject_id": 1}).cascade().delete(prompt=True)
    assert deleted[Trial.full_table_name] == 4
    assert f"{Trial.full_table_name} (4 tuples)" in caplog.text
    assert len(Session & {"subject_id": 1}) == 0


def test_prompt_declined_rolls_back(k_schema):
    Subject, Session, Trial, Flag = k_schema
    with mock.patch("builtins.input", return_value="no"):
        deleted = (Session & {"subject_id": 1}).cascade().delete(prompt=True)
    assert not any(deleted.values())
    assert len(Session()) == 5


# --- parts and part_integrity --------------------------------------------------------


@pytest.fixture
def group_schema(schema_by_backend):
    """Ext; Group, which references Ext; Group.Member, which references Ext through a secondary key."""
    schema = schema_by_backend

    @schema
    class Ext(dj.Lookup):
        definition = """
        ext_id : int32
        """

    @schema
    class Group(dj.Entry):
        definition = """
        group_id : int32
        ---
        -> Ext
        """

        class Member(dj.Part):
            definition = """
            -> master
            member_id : int32
            ---
            -> Ext
            """

    Ext.insert([{"ext_id": i} for i in (1, 2)])
    Group.insert([{"group_id": 1, "ext_id": 1}, {"group_id": 2, "ext_id": 2}])
    Group.Member.insert(
        [
            {"group_id": 1, "member_id": 1, "ext_id": 1},
            {"group_id": 1, "member_id": 2, "ext_id": 1},
            {"group_id": 2, "member_id": 1, "ext_id": 2},
        ]
    )
    return Ext, Group


def test_part_delete_deletes_whole_entity_instances(group_schema):
    """Part.delete() defaults to part_integrity="cascade": the selected members' groups go, with all members."""
    Ext, Group = group_schema
    deleted = (Group.Member & {"group_id": 1, "member_id": 1}).delete(prompt=False)
    assert deleted[Group.Member.full_table_name] == 2 and deleted[Group.full_table_name] == 1
    assert Group.to_arrays("group_id").tolist() == [2]
    assert Group.Member.to_arrays("group_id").tolist() == [2]


def test_part_delete_enforce(group_schema):
    """With "enforce", a delete from part rows raises unless the seed selects no rows."""
    Ext, Group = group_schema
    with pytest.raises(DataJointError, match="before its master"):
        (Group.Member & {"group_id": 1, "member_id": 1}).delete(prompt=False, part_integrity="enforce")
    assert len(Group.Member()) == 3
    assert (Group.Member & {"group_id": 9}).delete(prompt=False, part_integrity="enforce")[Group.Member.full_table_name] == 0


def test_part_delete_ignore_warns_once(group_schema, caplog):
    Ext, Group = group_schema
    with caplog.at_level(logging.WARNING, logger="datajoint"):
        (Group.Member & {"group_id": 1, "member_id": 1}).delete(prompt=False, part_integrity="ignore")
    assert caplog.text.count('part_integrity="ignore"') == 1
    assert len(Group()) == 2 and len(Group.Member()) == 2


def test_enforce_check_runs_again_inside_the_delete(group_schema):
    """A part row inserted after the cascade was built, whose master the cascade does not hold, makes the delete fail."""
    Ext, Group = group_schema
    cascade = (Ext & {"ext_id": 1}).cascade(part_integrity="enforce")  # group 1 with its members: no split
    Group.Member.insert1({"group_id": 2, "member_id": 2, "ext_id": 1})  # a member of group 2, held by the cascade
    before = _rows([Ext, Group, Group.Member])
    with pytest.raises(DataJointError, match="before its master"):
        cascade.delete(prompt=False)
    assert _rows([Ext, Group, Group.Member]) == before


def test_enforce_delete_deletes_parts_with_their_masters(group_schema):
    Ext, Group = group_schema
    cascade = (Ext & {"ext_id": 1}).cascade(part_integrity="enforce")
    counts = delete_matches_preview(cascade, [Ext, Group, Group.Member])
    assert counts[Group.Member.full_table_name] == 2
    assert Group.to_arrays("group_id").tolist() == [2]


def test_enforce_trace_on_the_right_of_a_difference_is_checked_again(group_schema):
    """An "enforce" trace that held a master with all its parts fails the delete once a part row is added."""
    Ext, Group = group_schema
    keep = (Group.Member & {"group_id": 2, "member_id": 1}).trace(part_integrity="enforce")
    diagram = Ext.cascade() - keep
    Group.Member.insert1({"group_id": 2, "member_id": 2, "ext_id": 1})
    before = _rows([Ext, Group, Group.Member])
    with pytest.raises(DataJointError, match='part_integrity="enforce"'):
        diagram.delete(prompt=False)
    assert _rows([Ext, Group, Group.Member]) == before


# --- schemas with a cycle of groups (#1619) ------------------------------------------


def test_group_cycle_is_refused_and_deletes_keep_working(schema_by_backend):
    """#1619: the part that would close a cycle of groups is refused, so deletes and listing keep working."""
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

    @schema
    class Analysis(dj.Entry):
        definition = """
        -> Session
        analysis_id : int32
        """

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        """

    class Session(dj.Entry):  # noqa: F811 - the same table, now with a part
        definition = """
        session_id : int32
        """

        class Summary(dj.Part):
            definition = """
            -> master
            -> Analysis
            """

    with pytest.raises(DataJointError, match="cycle"):
        schema(Session)
    Subject.insert1({"subject_id": 1})
    Session.insert1({"session_id": 1})
    Analysis.insert1({"session_id": 1, "analysis_id": 1})
    assert Subject.delete(prompt=False)[Subject.full_table_name] == 1
    assert (Session & {"session_id": 1}).delete(prompt=False)[Session.full_table_name] == 1
    assert len(Analysis()) == 0
    assert schema.list_tables()
