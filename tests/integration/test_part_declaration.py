"""
Rules checked when a part table is declared.

A part belongs to its master through a chain of required foreign keys; every
foreign key inside a master-part group maps the same attributes onto the master's
key, so it stays inside one entity instance; and the graph of master-part groups
stays acyclic. A declaration that breaks a rule is refused before the part is
created.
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


def test_reference_to_sibling_with_secondary_master_key_is_refused(schema_by_backend):
    schema = schema_by_backend
    with pytest.raises(DataJointError, match="among its secondary attributes"):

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

    assert "session__segment" in _tables(schema)
    assert "session__mark" not in _tables(schema)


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
