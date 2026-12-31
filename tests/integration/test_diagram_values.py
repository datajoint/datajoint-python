"""
Diagrams as values: the constructor, the operators, remove(), prune(), indexing,
counts(), and the calls removed in 2.4.

The schema is the K schema of the traversal shape catalog, with a master-part
group: Subject, Session (a child of Subject), Trial (a child of Session), Flag
(a nullable reference to Subject), and Recording with its part Recording.Channel.
"""

import logging
import time

import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture
def k(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    schema = dj.Schema(f"djtest_values_{backend}_{str(int(time.time() * 1000))[-8:]}", connection=connection_by_backend)

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        ---
        species : varchar(16)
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

    @schema
    class Recording(dj.Entry):
        definition = """
        -> Session
        recording_id : int32
        """

        class Channel(dj.Part):
            definition = """
            -> master
            channel : int32
            """

    @schema
    class Unrelated(dj.Lookup):
        definition = """
        u_id : int32
        """

    Subject.insert([(1, "mouse"), (2, "rat"), (3, "mouse"), (4, "rat")])
    Session.insert([(1, 1, 0), (1, 2, 1), (2, 1, 1), (3, 1, 0)])
    Trial.insert([(1, 1, 1), (1, 2, 1), (2, 1, 1), (3, 1, 1)])
    Flag.insert([(1, 1), (2, 3), (3, None)])
    Recording.insert([(1, 1, 1), (1, 2, 1)])
    Recording.Channel.insert([(1, 1, 1, 1), (1, 1, 1, 2)])
    yield dict(
        schema=schema,
        Subject=Subject,
        Session=Session,
        Trial=Trial,
        Flag=Flag,
        Recording=Recording,
        Unrelated=Unrelated,
    )
    schema.drop(prompt=False)


def names(*tables):
    return {t.full_table_name for t in tables}


def test_constructor_holds_the_rows_of_a_restricted_table(k):
    Session, Recording = k["Session"], k["Recording"]
    d = dj.Diagram(Session & {"subject_id": 1})
    assert set(d.tables) == names(Session)
    assert d.counts() == {Session.full_table_name: 2}
    # a part comes with its master and siblings; only its own node holds rows
    d = dj.Diagram(Recording.Channel & {"channel": 1})
    assert set(d.tables) == names(Recording, Recording.Channel)
    assert d.counts() == {Recording.full_table_name: 0, Recording.Channel.full_table_name: 1}
    assert not d.is_closed("down") and not d.is_closed("up")


def test_tables_is_read_only(k):
    d = dj.Diagram(k["schema"])
    with pytest.raises(AttributeError):
        d.tables = ()


def test_union_and_intersection_combine_rows(k):
    Session = k["Session"]
    d = dj.Diagram(Session & {"subject_id": 1}) + (Session & {"subject_id": 2})
    assert d.counts()[Session.full_table_name] == 3
    d = dj.Diagram(Session & "quality = 1") * (Session & {"subject_id": 1})
    assert d.counts()[Session.full_table_name] == 1
    # + Table holds all rows, whatever the other operand held
    d = dj.Diagram(Session & {"subject_id": 1}) + Session
    assert d._restrictions[Session.full_table_name] is True


def test_difference_keeps_every_node_and_removes_rows_by_membership(k):
    Subject, Session, Flag = k["Subject"], k["Session"], k["Flag"]
    d = dj.Diagram(k["schema"]) - Session
    assert Session.full_table_name in d.tables and d.counts()[Session.full_table_name] == 0
    # a NULL in the tested column neither keeps nor removes a row unexpectedly
    assert len(Flag - "subject_id = 1") == 1
    assert (dj.Diagram(Flag) - (Flag & "subject_id = 1")).counts()[Flag.full_table_name] == 2
    # a cascade minus a trace is closed downward; minus a cascade it is not
    cascade = (Subject & {"subject_id": 1}).cascade()
    trace = (k["Trial"] & {"subject_id": 1, "session_id": 2, "trial_id": 1}).trace()
    assert (cascade - trace).is_closed("down")
    assert not (cascade - (Session & {"session_id": 2}).cascade()).is_closed("down")
    counts = (cascade - trace).counts()
    assert counts[Subject.full_table_name] == 0 and counts[Session.full_table_name] == 1


def test_numbers_are_never_operands(k):
    d = dj.Diagram(k["Session"])
    with pytest.raises(DataJointError, match=r"Diagram \+ 1 is removed in DataJoint 2\.4\. Use dj\.Diagram\.expand\("):
        d + 1
    with pytest.raises(
        DataJointError,
        match=r'Diagram - 2 is removed in DataJoint 2\.4\. Use dj\.Diagram\.expand\(<diagram>, "up", max_steps=2\)\.',
    ):
        d - 2
    for operation in (lambda: d + True, lambda: d * 1, lambda: d - 0.5, lambda: d + -1):
        with pytest.raises(DataJointError, match="is not defined: a number is never an operand"):
            operation()
    with pytest.raises(DataJointError, match=r"dj\.Diagram\(\) takes .* not the number 3"):
        dj.Diagram(3)
    with pytest.raises(DataJointError, match=r"dj\.Diagram\.expand\(\) takes .* not the number 3"):
        dj.Diagram.expand(3, "down")
    with pytest.raises(DataJointError, match=r"Diagram\.remove\(\) takes .* not the number 1"):
        d.remove(1)


def test_queries_are_refused_as_sources_with_the_restriction_to_write(k):
    Session, Subject = k["Session"], k["Subject"]
    join_advice = r"`Session & \(Subject & cond\)` instead of `\(Session \* Subject\) & cond`"
    with pytest.raises(DataJointError, match=r"dj\.Diagram\(\) takes a table.*" + join_advice):
        dj.Diagram(Session * Subject)
    with pytest.raises(DataJointError, match=r"dj\.Diagram\.expand\(\) takes a table.*Session\.proj\(\.\.\.\)"):
        dj.Diagram.expand(Session.proj(), "down")
    with pytest.raises(DataJointError, match=r"dj\.Diagram\(\) takes a table .* not a dj\.U expression"):
        dj.Diagram(dj.U("subject_id"))
    with pytest.raises(DataJointError, match=r"dj\.Diagram\.expand\(\) takes a table .* not a dj\.U expression"):
        dj.Diagram.expand(dj.U("subject_id"), "down")


def test_a_dict_that_names_no_attribute_selects_all_rows_without_warning(k, caplog):
    """A dict that names no attribute of the seed's table restricts nothing, as in any restriction, and is not reported."""
    Session = k["Session"]
    seed = Session & {"no_such_attr": 1}
    assert len(seed) == len(Session())  # all rows, as in any restriction
    for build in (lambda: dj.Diagram(seed), lambda: dj.Diagram.expand(seed, "down"), lambda: seed.cascade()):
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="datajoint"):
            d = build()
        assert d.counts()[Session.full_table_name] == len(Session())
        assert not [r for r in caplog.records if "no_such_attr" in r.getMessage()]


def test_expand_is_called_on_the_class(k):
    d = dj.Diagram(k["Session"])
    with pytest.raises(DataJointError, match=r"dj\.Diagram\.expand\(d, direction\)"):
        d.expand("down")
    with pytest.raises(DataJointError, match=r'dj\.Diagram\.expand\(dj\.Diagram\.expand\(seed, "down"\), "up"\)'):
        dj.Diagram.expand(d, "both")
    with pytest.raises(ValueError):
        dj.Diagram.expand(d, "sideways")
    with pytest.raises(ValueError):
        dj.Diagram.expand(d, "down", part_integrity="casade")
    for bad in (-1, 1.5, True, "2"):
        with pytest.raises(ValueError):
            dj.Diagram.expand(d, "down", max_steps=bad)


def test_removed_calls_name_their_replacements(k):
    Session = k["Session"]
    with pytest.raises(DataJointError, match=r"Diagram\.cascade\(\) is removed in DataJoint 2\.4") as error:
        dj.Diagram.cascade(Session)
    assert 'The default part_integrity is now "cascade" (it was "enforce")' in str(error.value)
    assert 'Pass part_integrity="enforce" to refuse such a cascade' in str(error.value)
    with pytest.raises(DataJointError, match=r"Diagram\.trace\(\) is removed in DataJoint 2\.4.*<table>\.trace"):
        dj.Diagram.trace(Session)
    # restrict() no longer exists: reading it raises AttributeError, which names the replacement
    with pytest.raises(AttributeError, match=r"dj\.Diagram\.expand"):
        dj.Diagram(Session).restrict(Session & {"subject_id": 1})
    assert not hasattr(dj.Diagram(Session), "restrict")
    assert not hasattr(dj.Diagram, "restrict")


def test_cascade_and_trace_are_expand(k):
    Session, Subject = k["Session"], k["Subject"]
    seed = Session & {"subject_id": 1}
    assert seed.cascade().counts() == dj.Diagram.expand(seed, "down").counts()
    assert seed.trace().counts() == dj.Diagram.expand(seed, "up").counts()
    assert seed.cascade().is_closed("down") and not seed.cascade().is_closed("up")
    assert seed.trace().is_closed("up") and not seed.trace().is_closed("down")
    assert not seed.cascade(max_steps=5).is_closed("down")
    # the constructor's diagram as the seed gives the same expansion
    assert dj.Diagram.expand(dj.Diagram(seed), "down").counts() == seed.cascade().counts()
    # nothing is passed upward: an empty seed traces to nothing (K5)
    assert (Session & {"subject_id": 4}).trace().counts()[Subject.full_table_name] == 0
    assert (Session & {"subject_id": 4}).cascade().counts()[Session.full_table_name] == 0


def _built(k):
    """Diagrams by how they are built, with whether each is closed (downward, upward)."""
    Subject, Session, Trial, Unrelated = k["Subject"], k["Session"], k["Trial"], k["Unrelated"]
    down, up = (Session & {"subject_id": 1}).cascade(), (Session & {"subject_id": 1}).trace()
    down2, up2 = (Subject & {"subject_id": 2}).cascade(), (Trial & {"trial_id": 1}).trace()
    table = dj.Diagram(Session)
    return {
        "Diagram(table)": (table, (False, False)),
        "Diagram(restricted table)": (dj.Diagram(Session & {"subject_id": 1}), (False, False)),
        "Diagram(schema)": (dj.Diagram(k["schema"]), (False, False)),
        "Diagram(diagram)": (dj.Diagram(down), (True, False)),
        "from_sequence": (dj.Diagram.from_sequence([Session, Trial]), (False, False)),
        "cascade": (down, (True, False)),
        "trace": (up, (False, True)),
        "cascade, ignore": ((Session & {"subject_id": 1}).cascade(part_integrity="ignore"), (True, False)),
        "cascade, max_steps": (Session.cascade(max_steps=9), (False, False)),
        "trace, max_steps": (Session.trace(max_steps=9), (False, False)),
        "down, then up": (dj.Diagram.expand(down, "up"), (False, True)),
        "up, then down": (dj.Diagram.expand(up, "down"), (True, False)),
        "expand a pruned diagram": (dj.Diagram.expand(down.prune(), "down"), (True, False)),
        "down + down": (down + down2, (True, False)),
        "up + up": (up + up2, (False, True)),
        "down + up": (down + up, (False, False)),
        "down + table": (down + Session, (False, False)),
        "down * down": (down * down2, (True, False)),
        "up * up": (up * up2, (False, True)),
        "down * up": (down * up, (False, False)),
        "down - up": (down - up2, (True, False)),
        "up - down": (up - down2, (False, True)),
        "down - down": (down - down2, (False, False)),
        "up - up": (up - up2, (False, False)),
        "down - table": (down - Session, (False, False)),
        "remove a table": (down.remove(Trial), (False, False)),
        "remove nothing": (down.remove(Unrelated), (True, False)),
        "remove nothing, up": (up.remove(Unrelated), (False, True)),
        "prune": (down.prune(), (False, False)),
        "prune, up": (up.prune(), (False, False)),
        "prune nothing": (Unrelated.cascade().prune(), (False, False)),
        "collapse": (down.collapse(), (True, False)),
        "collapse, up": (up.collapse(), (False, True)),
    }


def test_is_closed(k):
    built = _built(k)
    assert {name: (d.is_closed("down"), d.is_closed("up")) for name, (d, _) in built.items()} == {
        name: closed for name, (_, closed) in built.items()
    }
    for direction in ("both", "Down", "", None, True):
        with pytest.raises(ValueError, match='direction must be "down" or "up"'):
            built["cascade"][0].is_closed(direction)


def test_delete_accepts_the_diagrams_closed_downward(k):
    """delete() refuses a diagram for not being closed exactly when is_closed("down") is False."""

    class Undo(Exception):
        pass

    for name, (d, _) in _built(k).items():
        if d.is_closed("down"):
            with pytest.raises(Undo), d._connection.transaction:
                d.delete(transaction=False, prompt=False)
                raise Undo
        else:
            with pytest.raises(DataJointError, match="cannot be deleted: it is not closed downward"):
                d.delete(prompt=False)


def test_bounded_expansions(k):
    Subject, Session, Trial, Recording = k["Subject"], k["Session"], k["Trial"], k["Recording"]
    d = dj.Diagram.expand(Subject & {"subject_id": 1}, "down", max_steps=1)
    assert names(Subject, Session, k["Flag"]) == set(d.tables)
    assert dj.Diagram.expand(Subject, "down", max_steps=0).tables == (Subject.full_table_name,)
    # foreign keys inside a group cost no step
    d = dj.Diagram.expand(Session & {"subject_id": 1, "session_id": 1}, "down", max_steps=1)
    assert names(Session, Trial, Recording, Recording.Channel) == set(d.tables)
    assert d.counts()[Recording.Channel.full_table_name] == 2


def test_indexing(k):
    Subject, Session = k["Subject"], k["Session"]
    d = (Session & {"subject_id": 1, "session_id": 2}).trace()
    subject = d[Subject]
    assert isinstance(subject, Subject) and subject.fetch1("subject_id") == 1
    assert len(d["Subject"]) == 1
    assert len(d[Subject.full_table_name]) == 1
    with pytest.raises(DataJointError, match="not in the diagram"):
        d[k["Unrelated"]]
    # a node that holds all rows returns the table itself
    assert len(dj.Diagram(k["schema"])[Session]) == 4


def test_counts_every_node(k):
    d = (k["Subject"] & {"subject_id": 2}).cascade()
    counts = d.counts()
    assert set(counts) == set(d.tables)
    assert counts[k["Recording"].Channel.full_table_name] == 0
    assert d._last_counts == counts


def test_remove_takes_out_whole_groups(k):
    Session, Recording, Unrelated = k["Session"], k["Recording"], k["Unrelated"]
    full = dj.Diagram(k["schema"])
    assert not set(full.remove(Recording.Channel).tables) & names(Recording, Recording.Channel)
    assert not set(full.remove(Recording).tables) & names(Recording, Recording.Channel)
    assert full.remove(k["schema"]).tables == ()
    cascade = (Session & {"subject_id": 1}).cascade()
    assert cascade.remove(Unrelated).tables == cascade.tables  # disjoint: nothing removed
    assert cascade.remove(Unrelated).is_closed("down")
    removed = cascade.remove(dj.Diagram(Recording))
    assert not removed.is_closed("down") and Session.full_table_name in removed.tables
    with pytest.raises(DataJointError, match="whole tables"):
        full.remove(Session & {"subject_id": 1})


def test_prune_keeps_a_master_with_rows_in_its_parts(k):
    Recording, Session = k["Recording"], k["Session"]
    d = dj.Diagram(Recording) + (Recording.Channel & {"channel": 1})
    d = d - Recording  # the master holds no rows, its part holds one
    pruned = d.prune()
    assert set(pruned.tables) == names(Recording, Recording.Channel)
    pruned = (Session & {"subject_id": 2}).cascade().prune()
    assert not set(pruned.tables) & names(Recording, Recording.Channel)
    for table in pruned.tables:
        master = dj.dependencies.extract_master(table)
        assert master is None or master in pruned.tables


def test_collapse_changes_only_drawing(k):
    d = (k["Subject"] & {"subject_id": 1}).cascade()
    collapsed = d.collapse()
    assert collapsed.counts() == d.counts()
    assert collapsed.is_closed("down")
    assert collapsed._expanded_nodes == set()


def test_part_integrity_in_each_direction(k, caplog):
    Session, Recording = k["Session"], k["Recording"]
    seed = Recording.Channel & {"channel": 1}
    with pytest.raises(DataJointError, match="before its master"):
        seed.cascade(part_integrity="enforce")
    with caplog.at_level(logging.WARNING, logger="datajoint"):
        d = seed.cascade(part_integrity="ignore")
    assert "without their master rows" in caplog.text
    assert d.counts()[Recording.full_table_name] == 0
    # cascade lifts to the master and takes the whole instance
    assert seed.cascade().counts()[Recording.Channel.full_table_name] == 2
    # up: a master reached without all its part rows
    trace_seed = Recording.Channel & {"channel": 1}
    with pytest.raises(DataJointError, match="without all of their part rows"):
        trace_seed.trace(part_integrity="enforce")
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="datajoint"):
        trace_seed.trace(part_integrity="ignore")
    assert "without all of their part rows" in caplog.text
    # no split, no warning
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="datajoint"):
        (Session & {"subject_id": 1}).cascade(part_integrity="ignore")
    assert "part_integrity" not in caplog.text


def test_all_rows_propagate_down_along_required_foreign_keys(k):
    Subject, Session, Trial, Flag = k["Subject"], k["Session"], k["Trial"], k["Flag"]
    d = dj.Diagram.expand(Subject, "down")
    assert d._restrictions[Subject.full_table_name] is True
    assert d._restrictions[Session.full_table_name] is True
    assert d._restrictions[Trial.full_table_name] is True
    assert d._restrictions[Flag.full_table_name] is not True  # nullable: the flags whose subject is set
    assert d.counts()[Flag.full_table_name] == 2
    up = dj.Diagram.expand(Session, "up")
    assert up.counts()[Subject.full_table_name] == 3  # not subject 4, which has no sessions


@pytest.mark.requires_server(reason="the test opens a second session on the same database")
def test_bounded_expansion_loads_only_the_schemas_its_steps_reach(connection_by_backend, db_creds_by_backend):
    """dj.Diagram.expand(..., max_steps=n) loads the schemas within n foreign keys; without it, all reachable ones."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    names = [f"djtest_dvload{i}_{backend}_{test_id}"[:64] for i in (1, 2, 3)]
    schemas = [dj.Schema(name, connection=connection_by_backend) for name in names]
    other = None
    try:

        @schemas[0]
        class First(dj.Entry):
            definition = """
            first_id : int32
            """

        @schemas[1]
        class Second(dj.Entry):
            definition = """
            -> First
            second_id : int32
            """

        @schemas[2]
        class Third(dj.Entry):
            definition = """
            -> Second
            third_id : int32
            """

        # a new session that has activated none of the schemas
        other = dj.Connection(
            host=db_creds_by_backend["host"], user=db_creds_by_backend["user"], password=db_creds_by_backend["password"]
        )
        first = dj.FreeTable(other, First.full_table_name)
        d = dj.Diagram.expand(first, "down", max_steps=1)
        assert set(d.tables) == {First.full_table_name, Second.full_table_name}
        assert other.dependencies._loaded_schemas == {names[0], names[1]}
        d = dj.Diagram.expand(first, "down")
        assert Third.full_table_name in d.tables
        assert other.dependencies._loaded_schemas >= set(names)
    finally:
        if other is not None:
            other.close()
        for schema in reversed(schemas):
            schema.drop(prompt=False)
