"""
Deleting diagrams whose nodes share one restriction term.

The engine lets several tables hold the same term object: a restriction passed
from a parent to its children unchanged, or kept by a difference for the nodes
the right operand does not reach. A delete that reads one node's keys into a
key list, or replaces the parts of an ``"enforce"`` expansion, changes that node
only, and the tables below it, never another table that happens to hold the
same term. The rows deleted equal the preview.
"""

import logging
import time

import pytest

import datajoint as dj
from datajoint.delete import KeyLists
from datajoint.expand import Keys, compile_term
from datajoint.errors import DataJointError


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, on each backend."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_dterm_{backend}_{test_id}"[:64]
    connection_by_backend.query(connection_by_backend.adapter.drop_schema_sql(schema_name))
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.is_connected:
        connection_by_backend.query(connection_by_backend.adapter.drop_schema_sql(schema_name))


def _keys(table):
    return sorted(tuple(row.values()) for row in table.keys())


def delete_matches_preview(diagram, tables):
    """Delete ``diagram`` and check that the rows removed from each table equal its preview counts."""
    counts = diagram.counts()
    before = {t.full_table_name: len(t()) for t in tables}
    deleted = diagram.delete(prompt=False)
    after = {t.full_table_name: len(t()) for t in tables}
    assert deleted == counts
    for name in before:
        assert counts.get(name, 0) == before[name] - after[name], name
    return counts


def test_cascade_minus_trace_with_a_subquery_seed(schema_by_backend):
    """Siblings that keep the seed's term each select their own rows: the keys of one are not the other's."""
    schema = schema_by_backend

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        ---
        sex : varchar(1)
        """

    @schema
    class Session(dj.Entry):
        definition = """
        -> Subject
        session_id : int32
        """

    @schema
    class Annotation(dj.Entry):
        definition = """
        -> Session
        ---
        note : varchar(16)
        """

    @schema
    class Recording(dj.Entry):
        definition = """
        -> Session
        rec_id : int32
        """

    Subject.insert([{"subject_id": 1, "sex": "F"}, {"subject_id": 2, "sex": "M"}])
    Session.insert([{"subject_id": s, "session_id": k} for s in (1, 2) for k in (0, 1)])
    Annotation.insert1({"subject_id": 1, "session_id": 0, "note": "x"})
    Recording.insert([{"subject_id": s, "session_id": k, "rec_id": 0} for s in (1, 2) for k in (0, 1)])

    seed = Session & (Subject & {"sex": "F"})  # a restriction by a query: compiled with a subquery
    keep = Session & {"subject_id": 1, "session_id": 1}
    d = seed.cascade() - keep.trace()
    counts = delete_matches_preview(d, [Subject, Session, Annotation, Recording])
    assert counts[Recording.full_table_name] == 2
    assert _keys(Recording) == [(2, 0, 0), (2, 1, 0)]
    assert _keys(Session) == [(1, 1), (2, 0), (2, 1)]
    assert len(Annotation()) == 0


def test_cascade_minus_trace_with_differently_named_siblings(schema_by_backend):
    """A sibling whose primary key has other attributes than the one materialized first still deletes its own rows."""
    schema = schema_by_backend

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        ---
        sex : varchar(1)
        """

    @schema
    class Session(dj.Entry):
        definition = """
        -> Subject
        session_id : int32
        """

    @schema
    class Alpha(dj.Entry):
        definition = """
        -> Session
        a_id : int32
        """

    @schema
    class Beta(dj.Entry):
        definition = """
        -> Session
        b_id : int32
        """

    Subject.insert([{"subject_id": 1, "sex": "F"}])
    Session.insert([{"subject_id": 1, "session_id": k} for k in (0, 1)])
    Alpha.insert([{"subject_id": 1, "session_id": k, "a_id": 7} for k in (0, 1)])
    Beta.insert([{"subject_id": 1, "session_id": k, "b_id": 9} for k in (0, 1)])

    d = (Session & (Subject & {"sex": "F"})).cascade() - (Session & {"session_id": 1}).trace()
    delete_matches_preview(d, [Subject, Session, Alpha, Beta])
    assert _keys(Session) == [(1, 1)]
    assert len(Alpha()) == 0 and len(Beta()) == 0  # not in the trace, so d holds them all


@pytest.fixture
def scan_schema(schema_by_backend):
    """Subject, Session, and Scan with a part Unit that also references Session."""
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
        """

    @schema
    class Scan(dj.Entry):
        definition = """
        -> Subject
        """

        class Unit(dj.Part):
            definition = """
            -> master
            -> Session
            """

    Subject.insert([{"subject_id": 1}, {"subject_id": 2}])
    Session.insert([{"subject_id": 1, "session_id": 0}, {"subject_id": 2, "session_id": 0}])
    Scan.insert1({"subject_id": 2})
    Scan.Unit.insert1({"subject_id": 2, "session_id": 0})
    return Subject, Session, Scan


def test_enforce_delete_keeps_the_seed(scan_schema):
    """The parts' replacement in an "enforce" delete changes the parts only, not the seed that shares their term."""
    Subject, Session, Scan = scan_schema
    seed = Subject & {"subject_id": 1}
    counts = seed.cascade(part_integrity="enforce").counts()
    assert counts[Subject.full_table_name] == 1 and counts[Session.full_table_name] == 1
    deleted = seed.delete(prompt=False, part_integrity="enforce")
    assert deleted[Subject.full_table_name] == counts[Subject.full_table_name]
    assert _keys(Subject) == [(2,)]
    assert _keys(Session) == [(2, 0)]
    assert len(Scan.Unit()) == 1


def test_enforce_delete_of_whole_instances(scan_schema):
    """An "enforce" delete that holds whole entity instances deletes them, with the parts' dependents."""
    Subject, Session, Scan = scan_schema
    (Subject & {"subject_id": 2}).delete(prompt=False, part_integrity="enforce")
    assert _keys(Subject) == [(1,)]
    assert _keys(Session) == [(1, 0)]
    assert len(Scan()) == 0 and len(Scan.Unit()) == 0


def test_enforce_delete_through_a_part_chain(schema_by_backend):
    """A part reached through a sibling and a second parent: the replacement does not reach the seed or Session."""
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
        v : int32
        """

    @schema
    class Scan(dj.Entry):
        definition = """
        -> Subject
        scan : varchar(16)
        """

        class Field(dj.Part):
            definition = """
            -> master
            field : int32
            """

        class Unit(dj.Part):
            definition = """
            -> Scan.Field
            -> Session
            """

    Subject.insert1({"subject_id": 0})
    Session.insert1({"subject_id": 0, "session_id": 0, "v": 0})
    Scan.insert1({"subject_id": 0, "scan": "a"})
    Scan.Field.insert1({"subject_id": 0, "scan": "a", "field": 0})
    Scan.Unit.insert1({"subject_id": 0, "scan": "a", "field": 0, "session_id": 0})

    seed = Subject & (Session & {"v": 0})
    counts = seed.cascade(part_integrity="enforce").counts()
    assert all(counts[t.full_table_name] == 1 for t in (Subject, Session, Scan, Scan.Field, Scan.Unit))
    seed.delete(prompt=False, part_integrity="enforce")
    assert all(len(t()) == 0 for t in (Subject, Session, Scan, Scan.Field, Scan.Unit))


def test_enforce_parts_are_deleted_by_their_held_masters(scan_schema):
    """An "enforce" delete deletes the parts of the masters it holds, not a part row whose master it keeps."""
    Subject, Session, Scan = scan_schema
    d = (Subject & {"subject_id": 2}).cascade(part_integrity="enforce")
    conn = Subject.connection
    with conn.transaction:
        steps = dict(d._delete_steps(KeyLists(conn)))

    def where(term):
        return "" if term is None or term is True else compile_term(term, conn.adapter)

    # the parts are deleted as the parts of the masters held, read from a key list
    assert "dj_keys_" in where(steps[Scan.Unit.full_table_name])
    assert "dj_keys_" not in where(steps[Subject.full_table_name])


def test_top_seed_keys_are_read_into_a_key_list(schema_by_backend):
    """A dj.Top seed's keys are read into a key list: each DELETE refers to that list."""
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
        """

    @schema
    class Trial(dj.Entry):
        definition = """
        -> Session
        trial_id : int32
        """

    Subject.insert([{"subject_id": s} for s in range(1, 5)])
    Session.insert([{"subject_id": s, "session_id": 0} for s in range(1, 5)])
    Trial.insert([{"subject_id": s, "session_id": 0, "trial_id": 0} for s in range(1, 5)])
    seed = Subject & dj.Top(limit=2, order_by="subject_id DESC")
    d = seed.cascade()
    conn = Subject.connection
    with conn.transaction:
        steps = d._delete_steps(KeyLists(conn))
    for name, term in steps:
        assert isinstance(term, Keys), (name, term)
    delete_matches_preview(seed.cascade(), [Subject, Session, Trial])
    assert _keys(Subject) == [(1,), (2,)]
    assert _keys(Trial) == [(1, 0, 0), (2, 0, 0)]


def test_split_check_over_an_anti_restriction(schema_by_backend, caplog):
    """The split check counts the masters of part rows selected with "-", whatever index the server picks."""
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        subject_id : int16
        session_id : int16
        """

        class Trial(dj.Part):
            definition = """
            trial_id : int16
            ---
            -> master
            v : int16
            note : varchar(16)
            """

    @schema
    class Review(dj.Entry):
        definition = """
        -> Session.Trial
        k : int16
        """

    Session.insert1({"subject_id": 0, "session_id": 0})
    Session.Trial.insert([{"subject_id": 0, "session_id": 0, "trial_id": t, "v": t % 2, "note": "x"} for t in (1, 2, 3)])
    Review.insert([{"trial_id": 1, "k": 0}, {"trial_id": 3, "k": 0}])
    conn = Session.connection
    if conn.adapter.backend == "mysql":
        conn.query(f"ANALYZE TABLE {Session.Trial.full_table_name}, {Review.full_table_name}").fetchall()
    seed = Session.Trial - Review  # trial 2 only

    with caplog.at_level(logging.WARNING, logger="datajoint"):
        dj.Diagram.expand(seed, "down", part_integrity="ignore")
    assert any("part_integrity" in r.getMessage() for r in caplog.records)
    with pytest.raises(DataJointError, match="before its master"):
        dj.Diagram.expand(seed, "down", part_integrity="enforce")
    with pytest.raises(DataJointError, match="before its master"):
        seed.delete(prompt=False, part_integrity="enforce")
    assert len(Session.Trial()) == 3


@pytest.mark.requires_server(reason="the test adds a foreign key to a declared table")
@pytest.mark.parametrize("column", ["other_session", "zz_session"])
def test_part_declared_before_2_4_with_a_second_reference_to_its_master(schema_by_backend, column):
    """
    A part with a second, renamed foreign key to its master, as DataJoint 2.3 declared it.

    ``"cascade"`` refuses it with an error that names the part; ``"enforce"``
    follows foreign keys alone and refuses to split an entity instance.
    """
    schema = schema_by_backend

    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Link(dj.Part):
            definition = """
            -> master
            link : int32
            """

    conn = Session.connection
    q = conn.adapter.quote_identifier
    link = Session.Link.full_table_name
    # what a declaration of `-> master.proj(other_session="session_id")` among the secondary attributes created
    conn.query(f"ALTER TABLE {link} ADD COLUMN {q(column)} integer NOT NULL")
    conn.query(
        f"ALTER TABLE {link} ADD CONSTRAINT {q('legacy_fk')} FOREIGN KEY ({q(column)}) "
        f"REFERENCES {Session.full_table_name} ({q('session_id')}) ON UPDATE CASCADE ON DELETE RESTRICT"
    )
    conn.dependencies.clear()
    Session.insert([{"session_id": s} for s in (1, 2, 3)])
    conn.query(f"INSERT INTO {link} VALUES (1, 1, 2), (2, 1, 1), (3, 1, 3)")

    seed = Session & {"session_id": 1}
    with pytest.raises(DataJointError, match=r"session__link.*cannot keep entity instances whole"):
        seed.cascade().counts()
    with pytest.raises(DataJointError, match="cannot keep entity instances whole"):
        seed.delete(prompt=False)
    with pytest.raises(DataJointError, match="before its master"):
        seed.delete(prompt=False, part_integrity="enforce")  # the link of session 2 references session 1
    assert len(Session()) == 3 and len(Session.Link()) == 3
