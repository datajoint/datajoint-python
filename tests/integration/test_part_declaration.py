"""
Rules checked when a part table is declared.

A part belongs to its master through a chain of required foreign keys, which may
pass through parts that hold the master's key among their secondary attributes.
Each entry of the master is independent of the others: every foreign key inside
a master-part group gives the part the same route to its master (its anchor and
anchor attributes), so it stays inside one entity instance; and the graph of
master-part groups stays acyclic. A declaration that breaks a rule is refused
before the part is created.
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
    assert "other_session" in message and "reaches it through session_id" in message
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
    """Beside a direct reference to the master, references to a part with the master's key as secondary are refused."""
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
    assert "reaches it through session_id" in message and "independent" in message
    assert "references its master directly" in message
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
    # Both routes end at the master, so the advice on a part holding the master's key does not apply
    assert "references its master directly" not in str(excinfo.value)
    assert "session__alias" in _tables(schema)
    assert "session__bad" not in _tables(schema)


def _both_routes_schema(schema, monkeypatch):
    """
    Session.Score references both Session.Segment and its master directly.

    Such a part is refused when declared now (see
    test_part_referencing_master_and_sibling_is_refused), so it is declared
    without the part checks, as a part declared before DataJoint 2.4.
    """
    monkeypatch.setattr(dj.Part, "_declare_check", lambda self, primary_key, fk_attribute_map, foreign_keys=None: None)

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

    monkeypatch.undo()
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


def test_older_part_referencing_master_and_sibling(schema_by_backend, monkeypatch):
    """
    An older part that references its master directly and a sibling with the master's key as secondary.

    The master is its anchor; the reference to the sibling is off its route,
    a step like a foreign key to a table outside the group.
    """
    Rater, Session = _both_routes_schema(schema_by_backend, monkeypatch)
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


def test_older_part_naming_two_master_rows(schema_by_backend, monkeypatch):
    """
    A score whose segment belongs to another session than the one it references directly.

    Such a part is refused when declared now, since its rows could refer to
    another entry of the master; one declared before DataJoint 2.4 may have
    them, and the database accepts such rows: no check is made at run time. The
    reference to the segment is off the score's route, so "enforce" reaches the
    score through it as a step and refuses to keep the score's own session;
    "ignore" deletes the score alone; "cascade" follows the route only, and the
    database's foreign key then blocks the delete, with a message that names
    the reference off the route.
    """
    schema = schema_by_backend
    monkeypatch.setattr(dj.Part, "_declare_check", lambda self, primary_key, fk_attribute_map, foreign_keys=None: None)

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

    monkeypatch.undo()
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


@pytest.mark.parametrize("first", ["master", "sibling"])
def test_part_referencing_master_and_sibling_is_refused(schema_by_backend, first):
    """
    A part may not reference its master directly and a part that holds the master's key as secondary.

    Nothing would keep the sibling's session the same as the part's own: a
    part row could refer to another entry of the master. The direct reference
    may come first or second in the definition.
    """
    schema = schema_by_backend
    references = ["-> master", "-> Session.Segment"]
    if first == "sibling":
        references.reverse()

    with pytest.raises(DataJointError, match="independent of the others") as excinfo:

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
                definition = f"""
                {references[0]}
                {references[1]}
                mark : int32
                """

    assert "session__segment" in str(excinfo.value)
    assert "session__segment" in _tables(schema)
    assert "session__mark" not in _tables(schema)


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


# --- chains that leave the master's key behind -------------------------------------


def _chain_schema(schema):
    """
    Session; Segment holds the session among its secondary attributes; Mark, Label and Tag hold no session_id.

    Mark references Segment in its primary key, Label among its secondary
    attributes, and Tag references Label: each reaches its session by joining
    along the chain, not by reading session_id from its own rows.
    """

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
            -> Session.Segment
            mark_id : int32
            ---
            mark : float64
            """

        class Label(dj.Part):
            definition = """
            label_id : int32
            ---
            -> Session.Segment
            """

        class Tag(dj.Part):
            definition = """
            -> Session.Label
            tag : varchar(8)
            """

    @schema
    class Summary(dj.Compute):
        definition = """
        -> Session.Mark
        ---
        n_labels : int32
        """

        def make(self, key):
            labels = self.upstream[Session.Label, key]
            self.insert1(dict(key, n_labels=len(labels)))

    Session.insert([(1,), (2,)])
    Session.Segment.insert([(10, 1), (11, 1), (20, 2)])
    Session.Mark.insert([(10, 1, 0.5), (11, 1, 0.6), (20, 1, 0.7)])
    Session.Label.insert([(100, 10), (101, 11), (200, 20)])
    Session.Tag.insert([(100, "a"), (101, "b"), (200, "c")])
    return Session, Summary


def test_chain_without_master_key_is_a_member(schema_by_backend):
    """Parts that hold no attribute of the master's key belong to its group through the chain."""
    from datajoint.expand import TraversalSchema

    Session, _ = _chain_schema(schema_by_backend)
    for part in (Session.Mark, Session.Label, Session.Tag):
        assert "session_id" not in part.heading.names
    graph = Session.connection.dependencies
    graph.load()
    members = TraversalSchema.from_graph(graph)
    assert set(members.members(Session.full_table_name)) == {
        Session.full_table_name,
        Session.Segment.full_table_name,
        Session.Mark.full_table_name,
        Session.Label.full_table_name,
        Session.Tag.full_table_name,
    }
    assert members.anchor[Session.Tag.full_table_name][0] == Session.Label.full_table_name
    assert members.anchor[Session.Label.full_table_name][0] == Session.Segment.full_table_name
    assert members.anchor[Session.Mark.full_table_name][0] == Session.Segment.full_table_name


def test_chain_without_master_key_cascade_and_part_integrity(schema_by_backend):
    """Cascade, the lift to the master, and the three part_integrity modes follow the chain."""
    Session, Summary = _chain_schema(schema_by_backend)
    tables = [Session, Session.Segment, Session.Mark, Session.Label, Session.Tag]
    instance_1 = {"Session": 1, "Segment": 2, "Mark": 2, "Label": 2, "Tag": 2}
    instance_2 = {"Session": 1, "Segment": 1, "Mark": 1, "Label": 1, "Tag": 1}

    # down from the master: the rows of its parts, through the chain
    assert _counts((Session & {"session_id": 1}).cascade(), tables) == instance_1
    assert _counts((Session & {"session_id": 2}).cascade(part_integrity="enforce"), tables) == instance_2
    assert _rows((Session & {"session_id": 1}).cascade(), Session.Tag) == [(100, "a"), (101, "b")]

    # a part row as the seed is lifted along the chain to its master: the whole instance
    assert _counts((Session.Tag & {"tag": "c"}).cascade(), tables) == instance_2
    assert _counts((Session.Mark & {"segment_id": 11}).cascade(), tables) == instance_1
    assert _counts((Session.Label & {"label_id": 200}).cascade(), tables) == instance_2

    # "enforce" refuses a delete that would split an instance; "ignore" follows foreign keys alone
    with pytest.raises(DataJointError, match=r"1 master row\(s\) would be kept"):
        (Session.Tag & {"tag": "a"}).cascade(part_integrity="enforce")
    with pytest.raises(DataJointError, match=r"1 master row\(s\) would be kept"):
        (Session.Tag & {"tag": "a"}).delete(prompt=False, part_integrity="enforce")
    assert _counts((Session.Label & {"label_id": 100}).cascade(part_integrity="ignore"), tables) == {
        "Session": 0,
        "Segment": 0,
        "Mark": 0,
        "Label": 1,
        "Tag": 1,
    }

    # up from a part row: its own instance, reached along the chain
    d = (Session.Tag & {"tag": "c"}).trace()
    assert _rows(d, Session) == [(2,)]
    assert _rows(d, Session.Segment) == [(20,)]
    assert _rows(d, Session.Mark) == [(20, 1)]
    d = (Session.Tag & {"tag": "a"}).trace(part_integrity="ignore")
    assert _rows(d, Session) == [(1,)]
    assert _rows(d, Session.Segment) == [(10,)]
    assert _rows(d, Session.Mark) == []
    with pytest.raises(DataJointError, match="without all of their part rows"):
        (Session.Tag & {"tag": "a"}).trace(part_integrity="enforce")

    # self.upstream reads the referenced instance along the chain
    Summary.populate()
    assert sorted(Summary.to_arrays("n_labels").tolist()) == [1, 2, 2]
    upstream = Summary().upstream
    key = {"segment_id": 20, "mark_id": 1}
    assert sorted(r["session_id"] for r in upstream[Session, key].to_dicts()) == [2]
    assert sorted(r["label_id"] for r in upstream[Session.Label, key].to_dicts()) == [200]
    assert sorted(r["tag"] for r in upstream[Session.Tag, key].to_dicts()) == ["c"]

    # deletes remove what the previews count: from a part, from the master, and with "ignore"
    tables.append(Summary)
    assert _deleted(Session.Label & {"label_id": 101}, tables, "ignore") == {
        "Session": 0,
        "Segment": 0,
        "Mark": 0,
        "Label": 1,
        "Tag": 1,
        "Summary": 0,
    }
    assert _deleted(Session.Tag & {"tag": "c"}, tables) == dict(instance_2, Summary=1)
    assert _deleted(Session & {"session_id": 1}, tables, "enforce") == {
        "Session": 1,
        "Segment": 2,
        "Mark": 2,
        "Label": 1,
        "Tag": 1,
        "Summary": 2,
    }
    assert all(len(t()) == 0 for t in tables)


def test_chain_without_master_key_in_a_computed_group(schema_by_backend):
    """make() fills parts that reach the master along the chain; a delete removes whole instances."""
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

    @schema
    class Sorting(dj.Compute):
        definition = """
        -> Session
        """

        class Unit(dj.Part):
            definition = """
            unit_id : int32
            ---
            -> master
            """

        class Spike(dj.Part):
            definition = """
            -> Sorting.Unit
            spike : int32
            """

        def make(self, key):
            self.insert1(key)
            units = [dict(key, unit_id=10 * key["session_id"] + i) for i in range(2)]
            self.Unit.insert(units)
            self.Spike.insert(dict(unit_id=u["unit_id"], spike=s) for u in units for s in range(3))

    Session.insert([(1,), (2,)])
    Sorting.populate()
    assert len(Sorting()) == 2 and len(Sorting.Unit()) == 4 and len(Sorting.Spike()) == 12
    tables = [Session, Sorting, Sorting.Unit, Sorting.Spike]
    assert _deleted(Sorting.Spike & {"unit_id": 21, "spike": 0}, tables) == {
        "Session": 0,
        "Sorting": 1,
        "Unit": 2,
        "Spike": 6,
    }
    assert Sorting.keys() == [{"session_id": 1}]
    Sorting.populate()
    assert len(Sorting.Spike & (Sorting.Unit & {"session_id": 2})) == 6


# --- independence of entity instances along chains ------------------------------------


def _segment_master(schema):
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
            -> Session.Segment
            mark_id : int32
            """

        class Label(dj.Part):
            definition = """
            label_id : int32
            ---
            -> Session.Segment
            """

    return Session


def test_several_references_agreeing_on_a_part_anchor_are_accepted(schema_by_backend):
    """Two references that both hold the segment's key in segment_id keep the part inside one entity."""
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
            -> Session.Segment
            mark_id : int32
            """

        class Label(dj.Part):
            definition = """
            label_id : int32
            ---
            -> Session.Segment
            """

        class Check(dj.Part):
            definition = """
            -> Session.Mark
            -> Session.Segment
            check_id : int32
            """

        class Note(dj.Part):
            definition = """
            -> Session.Label
            note_id : int32
            """

    assert {"session__check", "session__note"} <= _tables(schema)
    assert "session_id" not in Session.Check.heading.names


def test_references_to_parts_on_different_chains_are_refused(schema_by_backend):
    """
    A part may not reference both a label and a segment: the label's segment may be another one.

    Label holds segment_id among its secondary attributes, so nothing keeps it
    equal to the part's own segment_id.
    """
    schema = schema_by_backend
    _segment_master(schema)

    with pytest.raises(DataJointError, match="independent of the others") as excinfo:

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

            class Label(dj.Part):
                definition = """
                label_id : int32
                ---
                -> Session.Segment
                """

            class Link(dj.Part):
                definition = """
                -> Session.Label
                -> Session.Segment
                """

    assert "session__segment" in str(excinfo.value)
    assert "session__link" not in _tables(schema)


@pytest.mark.parametrize(
    "lines",
    [
        ["-> Session.Label", "session_id : int32"],
        ["-> Session.Label", "---", "-> Day"],
        ["-> Session.Segment", "mark_id : int32", "---", "-> Day"],
        ["-> Session.Label", "---", "session_id : int32"],
        ["-> Session.Segment", "score_id : int32", "---", "session_id : int32"],
    ],
    ids=["own-attribute", "outside-reference", "below-segment", "secondary-attribute", "secondary-below-segment"],
)
def test_attribute_named_like_the_master_key_below_a_secondary_chain_is_accepted(schema_by_backend, lines):
    """
    A part below a secondary chain may hold its own attribute named like an attribute of the master's key.

    The attribute is not a foreign key to the master, so it opens no second
    chain: the part reaches its master only along its chain. The traversal
    follows the chain's attribute pairs, not attribute names, so a part row
    whose own session_id differs from its segment's session belongs to the
    segment's session.
    """
    schema = schema_by_backend
    _segment_master(schema)

    @schema
    class Day(dj.Lookup):
        definition = """
        session_id : int32   # a day number that shares the master's attribute name
        """

    body = "\n".join(lines)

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

        class Label(dj.Part):
            definition = """
            label_id : int32
            ---
            -> Session.Segment
            """

        class Odd(dj.Part):
            definition = body

    assert "session__odd" in _tables(schema)
    Day.insert([(1,), (2,)])
    Session.insert([(1,), (2,)])
    Session.Segment.insert1(dict(segment_id=10, session_id=1))
    Session.Label.insert1(dict(label_id=100, segment_id=10))
    values = dict(label_id=100, segment_id=10, mark_id=1, score_id=1, session_id=2)
    Session.Odd.insert1({k: v for k, v in values.items() if k in Session.Odd.heading.names})
    tables = [Session, Session.Segment, Session.Label, Session.Odd]
    assert _counts((Session & {"session_id": 2}).cascade(), tables)["Odd"] == 0
    assert _counts((Session & {"session_id": 1}).cascade(), tables)["Odd"] == 1
    assert _deleted(Session & {"session_id": 1}, tables)["Odd"] == 1


# --- parts declared before DataJoint 2.4 with two routes to the master -------------------


_OLDER = {
    "sibling": "-> master\n-> Session.Segment",
    "renamed": "-> master\nolder_id : int32\n---\n-> Session.proj(other_session='session_id')",
}


def _older_two_route_schema(schema, monkeypatch, older):
    """
    Declare Session with a part Older that reaches the master by two routes that need not agree.

    Such a part is refused when declared now, so it is declared without the part
    checks, as a part declared before DataJoint 2.4. Below it, Child follows Older
    along its route; Child alone breaks no rule.
    """
    monkeypatch.setattr(dj.Part, "_declare_check", lambda self, primary_key, fk_attribute_map, foreign_keys=None: None)
    body = _OLDER[older]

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

        class Older(dj.Part):
            definition = body

        class Child(dj.Part):
            definition = """
            -> Session.Older
            child_id : int32
            """

    monkeypatch.undo()
    return Session


@pytest.mark.parametrize("older", ["sibling", "renamed"])
@pytest.mark.parametrize(
    "lines",
    [["-> Session.Older"], ["-> master", "-> Session.Older"], ["-> Session.Child"]],
    ids=["through-older", "master-and-older", "below-older"],
)
def test_chain_through_older_part_with_two_routes_is_not_checked(schema_by_backend, monkeypatch, older, lines):
    """
    A chain through a part declared before 2.4 with two routes to the master is not checked.

    The older part's second route (through a segment, or a renamed reference
    to the master) could name another session than its own session_id. Finding
    that would take a walk over the older parts on every declaration, so the
    rule is left to review: the new part is declared.
    """
    schema = schema_by_backend
    _older_two_route_schema(schema, monkeypatch, older)
    body = "\n".join(lines + ["new_id : int32"])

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

        class Older(dj.Part):
            definition = _OLDER[older]

        class Child(dj.Part):
            definition = """
            -> Session.Older
            child_id : int32
            """

        class New(dj.Part):
            definition = body

    assert "session__new" in _tables(schema)


def test_part_beside_older_part_with_two_routes_is_accepted(schema_by_backend, monkeypatch):
    """A new part that reaches its master by another chain than the older part's is accepted."""
    schema = schema_by_backend
    _older_two_route_schema(schema, monkeypatch, "sibling")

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

        class Older(dj.Part):
            definition = _OLDER["sibling"]

        class Child(dj.Part):
            definition = """
            -> Session.Older
            child_id : int32
            """

        class New(dj.Part):
            definition = """
            -> Session.Segment
            new_id : int32
            """

    assert "session__new" in _tables(schema)


def _declare_part_with_renamed_reference_to_sibling(schema):
    @schema
    class M(dj.Entry):
        definition = """
        m_id : int32
        """

        class A2(dj.Part):
            definition = """
            -> master
            a2 : int32
            """

        class A1(dj.Part):
            definition = """
            -> master
            a1 : int32
            """

        class B(dj.Part):
            definition = """
            -> M.A1
            b : int32
            ---
            -> M.A2.proj(m2="m_id", x="a2")
            """

    return M


def test_part_with_renamed_reference_to_sibling_is_refused(schema_by_backend):
    """
    A part whose renamed reference to a sibling names another entry of the master is refused (issue 1820).

    B reaches its master through A1 under m_id and through A2 under m2.
    """
    schema = schema_by_backend
    with pytest.raises(DataJointError, match="another part of its master") as excinfo:
        _declare_part_with_renamed_reference_to_sibling(schema)
    assert "m2 -> m_id" in str(excinfo.value)
    assert {"m", "m__a1", "m__a2"} <= _tables(schema)
    assert "m__b" not in _tables(schema)


@pytest.mark.parametrize("seed", ["master", "part"])
def test_older_part_with_renamed_reference_to_sibling(schema_by_backend, monkeypatch, seed):
    """
    part_integrity="cascade" refuses a group whose older part links two entries of the master (issue 1820).

    Before the refusal, the lift from a part row to its master followed whichever
    route the backend listed first, and on PostgreSQL that deleted entry 2 when
    entry 1 was selected. The preview and the delete now raise and delete nothing;
    "enforce" still follows foreign keys alone.
    """
    schema = schema_by_backend
    monkeypatch.setattr(dj.Part, "_declare_check", lambda self, primary_key, fk_attribute_map, foreign_keys=None: None)
    M = _declare_part_with_renamed_reference_to_sibling(schema)
    monkeypatch.undo()
    M.insert([dict(m_id=1), dict(m_id=2)])
    M.A1.insert([dict(m_id=1, a1=1), dict(m_id=2, a1=1)])
    M.A2.insert([dict(m_id=1, a2=1), dict(m_id=2, a2=1)])
    M.B.insert([dict(m_id=1, a1=1, b=1, m2=2, x=1)])
    tables = [M, M.A1, M.A2, M.B]
    selected = M & {"m_id": 1} if seed == "master" else M.B & {"b": 1}

    before = {t.__name__: len(t()) for t in tables}
    with pytest.raises(DataJointError, match="by another route to the master") as excinfo:
        selected.cascade(part_integrity="cascade")
    assert "m__b" in str(excinfo.value) and "m__a2" in str(excinfo.value)
    with pytest.raises(DataJointError, match="by another route to the master"):
        selected.delete(prompt=False, part_integrity="cascade")
    assert {t.__name__: len(t()) for t in tables} == before

    if seed == "master":
        assert _deleted(selected, tables, "enforce") == {"M": 1, "A1": 1, "A2": 1, "B": 1}
        assert M.keys() == [{"m_id": 2}]
        assert M.A2.keys() == [{"m_id": 2, "a2": 1}]


def test_master_key_carried_by_the_chain_is_accepted(schema_by_backend):
    """
    An attribute of the master's key that the part holds through its chain is accepted.

    Segment holds subject_id in its primary key, and session_id among its
    secondary attributes; Unit holds subject_id as one of the attributes that
    name its segment, so it agrees with the segment's subject.
    """
    schema = schema_by_backend

    @schema
    class Subject(dj.Lookup):
        definition = """
        subject_id : int32
        """

    @schema
    class Session(dj.Entry):
        definition = """
        -> Subject
        session_id : int32
        """

        class Segment(dj.Part):
            definition = """
            -> Subject
            segment_id : int32
            ---
            -> master
            """

        class Unit(dj.Part):
            definition = """
            -> Session.Segment
            unit_id : int32
            """

    assert "session__unit" in _tables(schema)
    assert "subject_id" in Session.Unit.heading.names and "session_id" not in Session.Unit.heading.names
