"""
Rules checked when a part table is declared.

A part belongs to its master through a chain of required foreign keys; every
foreign key inside a master-part group gives the part the same route to its master
(its anchor and anchor attributes), so it stays inside one entity instance, except
that a part referencing its master directly may also reference, under their own
attribute names, other parts whose route gives a part as the anchor; and the graph of master-part groups stays
acyclic. A declaration that breaks a rule is refused before the part is created.
"""

import time

import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema = dj.Schema(f"djtest_partdecl_{backend}_{test_id}"[:64], connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


@pytest.fixture(scope="function")
def two_schemas(connection_by_backend, db_creds_by_backend):
    """Two fresh schemas on one connection; the second is dropped first."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    upstream = dj.Schema(f"djtest_partdecl_up_{backend}_{test_id}"[:64], connection=connection_by_backend)
    downstream = dj.Schema(f"djtest_partdecl_down_{backend}_{test_id}"[:64], connection=connection_by_backend)
    yield upstream, downstream
    downstream.drop(prompt=False)
    upstream.drop(prompt=False)


def _tables(schema):
    return set(schema.list_tables())


# Rule 1: a chain of required foreign keys to the master


def test_part_without_reference_to_master_is_refused(schema_by_backend):
    schema = schema_by_backend

    @schema
    class Stimulus(dj.Lookup):
        definition = """
        stim_id : int32
        """

    with pytest.raises(DataJointError, match="must reference its master .* no foreign key to the master"):

        @schema
        class Session(dj.Entry):
            definition = """
            session_id : int32
            """

            class Orphan(dj.Part):
                definition = """
                -> Stimulus
                orphan_id : int32
                """

    assert "session__orphan" not in _tables(schema)
    assert "session" in _tables(schema)


def test_part_with_only_nullable_reference_to_master_is_refused(schema_by_backend):
    schema = schema_by_backend
    with pytest.raises(DataJointError, match="are all nullable"):

        @schema
        class Session(dj.Entry):
            definition = """
            session_id : int32
            """

            class Note(dj.Part):
                definition = """
                note_id : int32
                ---
                -> [nullable] master
                """

    assert "session__note" not in _tables(schema)


def test_part_with_secondary_required_reference_to_master_is_accepted(schema_by_backend):
    """The chain may run through secondary attributes; the part then has its own primary key."""
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Segment(dj.Part):
            definition = """
            segment_id : int32
            ---
            -> master
            """

    assert "session__segment" in _tables(schema)


def test_part_reaching_master_through_sibling_is_accepted(schema_by_backend):
    """A chain through another part, renamed or not, reaches the master."""
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Channel(dj.Part):
            definition = """
            -> master
            channel : int32
            """

        class Unit(dj.Part):
            definition = """
            -> Session.Channel
            unit : int32
            """

        class Spike(dj.Part):
            definition = """
            -> Session.Unit.proj(sess="session_id", chan="channel", u="unit")
            spike : int32
            """

    assert {"session__channel", "session__unit", "session__spike"} <= _tables(schema)


# Rule 2: foreign keys inside a group stay inside one entity instance


def test_second_renamed_reference_to_master_is_refused(schema_by_backend):
    schema = schema_by_backend
    with pytest.raises(DataJointError, match="cannot reference its master") as excinfo:

        @schema
        class Session(dj.Entry):
            definition = """
            session_id : int32
            """

            class Link(dj.Part):
                definition = """
                -> master
                ---
                -> Session.proj(other_session="session_id")
                """

    message = str(excinfo.value)
    assert "other_session" in message and "here session_id" in message
    assert "session__link" not in _tables(schema)


def test_two_disagreeing_chains_to_master_are_refused(schema_by_backend):
    schema = schema_by_backend
    with pytest.raises(DataJointError, match="cannot reference its master"):

        @schema
        class Session(dj.Entry):
            definition = """
            session_id : int32
            """

            class Pair(dj.Part):
                definition = """
                -> master
                -> Session.proj(ref_session="session_id")
                """

    assert "session__pair" not in _tables(schema)


def test_renamed_reference_to_sibling_is_refused(schema_by_backend):
    schema = schema_by_backend
    with pytest.raises(DataJointError, match="another part of its master") as excinfo:

        @schema
        class Run(dj.Entry):
            definition = """
            run_id : int32
            """

            class Step(dj.Part):
                definition = """
                -> master
                step_id : int32
                """

            class Transition(dj.Part):
                definition = """
                -> Run.Step
                ---
                -> Run.Step.proj(prev_run="run_id", prev_step="step_id")
                """

    assert "prev_run" in str(excinfo.value)
    assert "run__step" in _tables(schema)
    assert "run__transition" not in _tables(schema)


def test_renamed_reference_to_sibling_beside_master_is_refused(schema_by_backend):
    """A direct reference to the master allows references to other parts under their own names only."""
    schema = schema_by_backend
    with pytest.raises(DataJointError, match="another part of its master") as excinfo:

        @schema
        class Session(dj.Entry):
            definition = """
            session_id : int32
            """

            class Segment(dj.Part):
                definition = """
                segment_id : int32
                ---
                -> master
                """

            class Pair(dj.Part):
                definition = """
                -> master
                -> Session.Segment
                ---
                -> Session.Segment.proj(next_segment="segment_id")
                """

    message = str(excinfo.value)
    assert "next_segment" in message and "here session_id" in message
    assert "references its master directly (-> master)" in message
    assert "session__pair" not in _tables(schema)


def test_sibling_with_master_anchor_beside_master_is_refused(schema_by_backend):
    """
    Beside -> master, a reference to a sibling that maps the master's key onto another attribute is refused.

    Session.Alias carries the session's key as m_id; Bad would reach the
    master through Alias under m_id and directly under session_id: two
    chains that disagree.
    """
    schema = schema_by_backend
    with pytest.raises(DataJointError, match="another part of its master") as excinfo:

        @schema
        class Session(dj.Entry):
            definition = """
            session_id : int32
            """

            class Alias(dj.Part):
                definition = """
                -> master.proj(m_id="session_id")
                alias_id : int32
                """

            class Bad(dj.Part):
                definition = """
                -> master
                -> master.Alias
                """

    assert "m_id" in str(excinfo.value)
    assert "session__alias" in _tables(schema)
    assert "session__bad" not in _tables(schema)


def _both_routes_schema(schema):
    """Session.Score references both Session.Segment and its master directly."""

    @schema
    class Rater(dj.Lookup):
        definition = """
        rater_id : int32
        """
        contents = [(1,), (2,)]

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Segment(dj.Part):
            definition = """
            segment_id : int32
            ---
            -> master
            """

        class Score(dj.Part):
            definition = """
            -> master.Segment
            -> master
            -> Rater
            ---
            score : float64
            """

    Session.insert([(1,), (2,), (3,)])
    Session.Segment.insert([(10, 1), (11, 1), (20, 2), (30, 3)])
    Session.Score.insert(
        [
            dict(segment_id=10, session_id=1, rater_id=1, score=0.5),
            dict(segment_id=11, session_id=1, rater_id=2, score=0.6),
            dict(segment_id=20, session_id=2, rater_id=1, score=0.7),
            dict(segment_id=30, session_id=3, rater_id=1, score=0.8),
        ]
    )
    return Rater, Session


def _counts(diagram, tables):
    counts = diagram.counts()
    return {t.__name__: counts.get(t.full_table_name, 0) for t in tables}


def _deleted(seed, tables, part_integrity="cascade"):
    """Delete ``seed``; check that the preview counts equal the rows removed from every table."""
    expected = _counts(seed.cascade(part_integrity=part_integrity), tables)
    before = {t.__name__: len(t()) for t in tables}
    seed.delete(prompt=False, part_integrity=part_integrity)
    removed = {t.__name__: before[t.__name__] - len(t()) for t in tables}
    assert removed == expected
    return removed


def test_part_referencing_master_and_sibling_is_accepted(schema_by_backend):
    """A part may reference a sibling with its own primary key and its master directly; the master is its anchor."""
    Rater, Session = _both_routes_schema(schema_by_backend)
    tables = [Rater, Session, Session.Segment, Session.Score]
    assert "session__score" in _tables(schema_by_backend)

    # "cascade": a score reached through its rater brings its whole entity instance
    assert _counts((Rater & {"rater_id": 2}).cascade(), tables) == {
        "Rater": 1,
        "Session": 1,
        "Segment": 2,
        "Score": 2,
    }
    # a segment, as a seed, brings its session's instance
    assert _counts((Session.Segment & {"segment_id": 20}).cascade(), tables) == {
        "Rater": 0,
        "Session": 1,
        "Segment": 1,
        "Score": 1,
    }
    # up from a score: the whole instance of its session and the rater
    d = (Session.Score & {"segment_id": 10}).trace()
    assert _rows(d, Session) == [(1,)]
    assert _rows(d, Session.Segment) == [(10,), (11,)]
    assert _rows(d, Rater) == [(1,), (2,)]

    # "enforce" refuses a delete that would keep session 1 without one of its scores
    with pytest.raises(DataJointError, match=r"1 master row\(s\) would be kept"):
        (Rater & {"rater_id": 2}).cascade(part_integrity="enforce")
    assert _counts((Session & {"session_id": 2}).cascade(part_integrity="enforce"), tables) == {
        "Rater": 0,
        "Session": 1,
        "Segment": 1,
        "Score": 1,
    }

    # "ignore" follows foreign keys alone: the score goes, its session and segment stay
    assert _counts((Rater & {"rater_id": 2}).cascade(part_integrity="ignore"), tables) == {
        "Rater": 1,
        "Session": 0,
        "Segment": 0,
        "Score": 1,
    }

    # deletes remove what the previews count
    assert _deleted(Session & {"session_id": 2}, tables, "enforce") == {
        "Rater": 0,
        "Session": 1,
        "Segment": 1,
        "Score": 1,
    }
    assert _deleted(Session.Segment & {"segment_id": 30}, tables) == {
        "Rater": 0,
        "Session": 1,
        "Segment": 1,
        "Score": 1,
    }
    assert _deleted(Rater & {"rater_id": 2}, tables, "ignore") == {"Rater": 1, "Session": 0, "Segment": 0, "Score": 1}
    assert _deleted(Rater & {"rater_id": 1}, tables) == {"Rater": 1, "Session": 1, "Segment": 2, "Score": 1}
    assert len(Session()) == 0 and len(Session.Segment()) == 0 and len(Session.Score()) == 0


def test_part_naming_two_master_rows(schema_by_backend):
    """
    A score whose segment belongs to another session than the one it references directly.

    The database accepts such rows: no check is made at run time. The
    reference to the segment is off the score's route, so "enforce" reaches the
    score through it as a step and refuses to keep the score's own session;
    "ignore" deletes the score alone; "cascade" follows the route only, and the
    database's foreign key then blocks the delete, with a message that names
    the reference off the route.
    """
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Segment(dj.Part):
            definition = """
            segment_id : int32
            ---
            -> master
            """

        class Score(dj.Part):
            definition = """
            -> master.Segment
            -> master
            ---
            score : float64
            """

    Session.insert([(1,), (2,)])
    Session.Segment.insert([(10, 1), (20, 2)])
    Session.Score.insert([dict(segment_id=20, session_id=1, score=1.0), dict(segment_id=10, session_id=1, score=1.0)])
    tables = [Session, Session.Segment, Session.Score]
    seed = Session & {"session_id": 2}

    with pytest.raises(DataJointError, match=r"1 master row\(s\) would be kept"):
        seed.cascade(part_integrity="enforce")
    assert _counts(seed.cascade(part_integrity="cascade"), tables) == {"Session": 1, "Segment": 1, "Score": 0}
    with pytest.raises(DataJointError, match="Delete blocked") as excinfo:
        seed.delete(prompt=False)
    assert "session__score" in str(excinfo.value) and "off its route" in str(excinfo.value)
    assert len(Session()) == 2 and len(Session.Segment()) == 2 and len(Session.Score()) == 2
    assert _deleted(seed, tables, "ignore") == {"Session": 1, "Segment": 1, "Score": 1}
    assert Session.Score.keys() == [{"segment_id": 10, "session_id": 1}]


def test_part_referencing_master_and_sibling_in_either_order_is_accepted(schema_by_backend):
    """The direct reference to the master may come first or second in the definition."""
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Segment(dj.Part):
            definition = """
            segment_id : int32
            ---
            -> master
            """

        class Mark(dj.Part):
            definition = """
            -> master
            -> Session.Segment
            mark : int32
            """

    assert "session__mark" in _tables(schema)


def test_older_part_with_second_renamed_reference_to_master(schema_by_backend, monkeypatch):
    """
    A part declared before DataJoint 2.4 may reference its master a second time under renamed attributes.

    Such a part is refused when declared now, so the test declares it without the part
    checks. "cascade" refuses the group; "enforce" and "ignore" follow foreign keys alone
    and do not refuse it: "enforce" deletes whole entity instances and refuses only a
    delete that would split one.
    """
    schema = schema_by_backend
    monkeypatch.setattr(dj.Part, "_declare_check", lambda self, primary_key, fk_attribute_map, foreign_keys=None: None)

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Link(dj.Part):
            definition = """
            -> master
            link_id : int32
            ---
            -> Session.proj(other_session="session_id")
            """

    monkeypatch.undo()
    Session.insert([(1,), (2,), (3,)])
    Session.Link.insert([(1, 1, 1), (2, 1, 1), (3, 1, 3)])  # session 2 links to session 1
    tables = [Session, Session.Link]

    with pytest.raises(DataJointError, match="cannot keep entity instances whole"):
        (Session & {"session_id": 3}).cascade()
    # "enforce" builds its expansion, and deletes an entity instance that no other links to
    assert _counts((Session & {"session_id": 3}).cascade(part_integrity="enforce"), tables) == {
        "Session": 1,
        "Link": 1,
    }
    assert _deleted(Session & {"session_id": 3}, tables, "enforce") == {"Session": 1, "Link": 1}
    # deleting session 1 would remove the link of session 2 without session 2
    with pytest.raises(DataJointError, match=r"1 master row\(s\) would be kept"):
        (Session & {"session_id": 1}).delete(prompt=False, part_integrity="enforce")
    assert _counts((Session & {"session_id": 1}).cascade(part_integrity="ignore"), tables) == {
        "Session": 1,
        "Link": 2,
    }
    assert len(Session()) == 2 and len(Session.Link()) == 2


def _segment_schema(schema):
    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Segment(dj.Part):
            definition = """
            segment_id : int32
            ---
            -> master
            """

        class Score(dj.Part):
            definition = """
            -> master.Segment
            score_id : int32
            ---
            score : float64
            """

        class Note(dj.Part):
            definition = """
            -> Session.Score
            note_id : int32
            """

    Session.insert([(1,), (2,)])
    Session.Segment.insert([(10, 1), (11, 1), (20, 2)])
    Session.Score.insert([(10, 1, 0.5), (11, 1, 0.6), (20, 1, 0.7)])
    Session.Note.insert([(10, 1, 1), (20, 1, 1)])
    return Session


def _rows(diagram, table):
    return sorted(tuple(row.values()) for row in diagram[table].keys())


def test_reference_to_sibling_with_secondary_master_key_is_accepted(schema_by_backend):
    """A part may reference a sibling that holds the master's key among its secondary attributes."""
    Session = _segment_schema(schema_by_backend)
    assert {"session", "session__segment", "session__score", "session__note"} <= _tables(schema_by_backend)
    # down from a score: lifted to its segment, then to its session, which brings the session's rows
    d = (Session.Score & {"segment_id": 20}).cascade()
    assert _rows(d, Session) == [(2,)]
    assert _rows(d, Session.Segment) == [(20,)]
    assert _rows(d, Session.Score) == [(20, 1)]
    assert _rows(d, Session.Note) == [(20, 1, 1)]
    # down from a session: its segments, their scores, and the notes on those
    d = (Session & {"session_id": 1}).cascade()
    assert _rows(d, Session.Segment) == [(10,), (11,)]
    assert _rows(d, Session.Score) == [(10, 1), (11, 1)]
    assert _rows(d, Session.Note) == [(10, 1, 1)]
    # up from a note: the whole entity instance of its session
    d = (Session.Note & {"segment_id": 10}).trace()
    assert _rows(d, Session) == [(1,)]
    assert _rows(d, Session.Score) == [(10, 1), (11, 1)]
    # "enforce" refuses a delete that would split the instance
    with pytest.raises(DataJointError):
        (Session.Score & {"segment_id": 10}).cascade(part_integrity="enforce")
    assert (Session & {"session_id": 2}).cascade(part_integrity="enforce").counts()[Session.Score.full_table_name] == 1
    # the delete removes whole instances
    deleted = (Session.Note & {"segment_id": 20}).delete(prompt=False)
    assert deleted[Session.full_table_name] == 1 and deleted[Session.Score.full_table_name] == 1
    assert Session.keys() == [{"session_id": 1}]
    assert len(Session.Score()) == 2 and len(Session.Note()) == 1


def test_relation_between_sessions_downstream_of_master_is_accepted(schema_by_backend):
    """Two rows of the master table are related in a table downstream of the master, not in a part."""
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

    @schema
    class Comparison(dj.Entry):
        definition = """
        -> Session
        -> Session.proj(ref_session="session_id")
        """

    assert "comparison" in _tables(schema)


# Rule 3: the graph of master-part groups stays acyclic


def test_part_reference_closing_group_cycle_is_refused(schema_by_backend):
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

    @schema
    class Analysis(dj.Compute):
        definition = """
        -> Session
        """

        def make(self, key):
            self.insert1(key)

    with pytest.raises(DataJointError, match="cannot reference .*analysis.*, which depends on") as excinfo:

        @schema
        class Session(dj.Entry):  # the same master, declared again with a new part
            definition = """
            session_id : int32
            """

            class Summary(dj.Part):
                definition = """
                -> master
                -> Analysis
                """

    message = str(excinfo.value)
    session, analysis = Session.full_table_name, Analysis.full_table_name
    assert f"{session} -> {analysis} -> {Session.full_table_name[:-1]}__summary" in message
    assert "session__summary" not in _tables(schema)
    # The schema still lists, deletes and drops
    Session.insert1({"session_id": 1})
    Analysis.populate()
    (Session & {"session_id": 1}).delete(prompt=False)
    assert len(Analysis()) == 0


def test_two_groups_referencing_each_other_are_refused(schema_by_backend):
    schema = schema_by_backend

    @schema
    class Rig(dj.Lookup):
        definition = """
        rig_id : int32
        """

    @schema
    class Animal(dj.Lookup):
        definition = """
        animal_id : int32
        """

        class Rig(dj.Part):
            definition = """
            -> master
            -> Rig
            """

    with pytest.raises(DataJointError, match="would close the cycle"):

        @schema
        class Rig(dj.Lookup):  # Rig's part references a part of Animal, whose part references Rig
            definition = """
            rig_id : int32
            """

            class Animal(dj.Part):
                definition = """
                -> master
                -> Animal.Rig.proj(rig="rig_id")
                """

    assert "rig__animal" not in _tables(schema)


def test_group_cycle_across_schemas_is_refused(two_schemas):
    upstream, downstream = two_schemas

    @upstream
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

    @downstream
    class Analysis(dj.Compute):
        definition = """
        -> Session
        """

        def make(self, key):
            self.insert1(key)

    with pytest.raises(DataJointError, match="would close the cycle"):

        @upstream
        class Session(dj.Entry):
            definition = """
            session_id : int32
            """

            class Summary(dj.Part):
                definition = """
                -> master
                -> Analysis
                """

    assert "session__summary" not in _tables(upstream)


def test_part_reference_to_unrelated_table_is_accepted(schema_by_backend):
    schema = schema_by_backend

    @schema
    class Stimulus(dj.Lookup):
        definition = """
        stim_id : int32
        """

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Trial(dj.Part):
            definition = """
            -> master
            trial_id : int32
            ---
            -> Stimulus
            """

    @schema
    class Score(dj.Compute):
        definition = """
        -> Session
        """

        def make(self, key):
            self.insert1(key)

    @schema
    class Report(dj.Entry):
        definition = """
        report_id : int32
        """

        class Item(dj.Part):
            definition = """
            -> master
            -> Score
            """

    assert {"session__trial", "report__item"} <= _tables(schema)


# --- the declaration hook --------------------------------------------------------


def test_two_argument_declare_check_override_still_works(schema_by_backend):
    """An override of _declare_check written for DataJoint 2.3, without foreign_keys, is still called."""
    schema = schema_by_backend
    calls = []

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        def _declare_check(self, primary_key, fk_attribute_map):
            calls.append(("Session", list(primary_key)))
            super()._declare_check(primary_key, fk_attribute_map)

    assert calls == [("Session", ["session_id"])]
    assert Session.is_declared


def test_two_argument_override_on_a_part_keeps_the_part_rules(schema_by_backend):
    """A part whose two-argument override calls super() is still checked against the part rules."""
    schema = schema_by_backend
    calls = []

    with pytest.raises(DataJointError, match="cannot reference its master"):

        @schema
        class Session(dj.Entry):
            definition = """
            session_id : int32
            """

            class Link(dj.Part):
                definition = """
                -> master
                link_id : int32
                ---
                -> master.proj(other_session="session_id")
                """

                def _declare_check(self, primary_key, fk_attribute_map):
                    calls.append("Link")
                    super()._declare_check(primary_key, fk_attribute_map)

    assert calls == ["Link"]
