"""
An aggregation keeps attributes of its grouping operand that are not in GROUP BY (#1809).

``A.aggr(B, "attr", ...)`` groups by the primary key of ``A`` and keeps ``A.attr``, which has one
value per group. PostgreSQL infers that only for the columns of a table grouped by its primary
key. When ``A`` is a subquery (an aggregation, a projection that computes attributes, ...), it
raised GroupingError. The SELECT now wraps these attributes in ANY_VALUE(...), on every backend.
"""

import time

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """Create a fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_aggr_kept_{backend}_{test_id}"[:64]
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
        """

    @schema
    class Trial(dj.Entry):
        definition = """
        -> Session
        trial_id : int32
        """

    Subject.insert([dict(subject_id=s, species=sp) for s, sp in [(1, "mouse"), (2, "rat"), (3, "mouse")]])
    Session.insert([dict(subject_id=s, session_id=n) for s, n in [(1, 1), (1, 2), (2, 1)]])
    Trial.insert([dict(subject_id=s, session_id=n, trial_id=t) for s, n, t in [(1, 1, 1), (1, 1, 2), (1, 2, 1), (2, 1, 1)]])
    return Subject, Session, Trial


def rows(expr, *attrs):
    return sorted(tuple(row[a] for a in attrs) for row in expr.to_dicts())


def test_keep_attribute_of_aggregation(tables):
    """The reproduction from #1809."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, "n_sessions", n_trials="count(trial_id)")
    assert rows(q, "subject_id", "n_sessions", "n_trials") == [(1, 2, 3), (2, 1, 1), (3, 0, 0)]
    assert len(q) == 3
    assert q


def test_keep_attribute_of_aggregation_with_ellipsis(tables):
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, ..., n_trials="count(trial_id)", exclude_nonmatching=True)
    assert rows(q, "subject_id", "species", "n_sessions", "n_trials") == [(1, "mouse", 2, 3), (2, "rat", 1, 1)]


def test_keep_renamed_attribute(tables):
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, sessions="n_sessions", n_trials="count(trial_id)")
    assert rows(q, "subject_id", "sessions", "n_trials") == [(1, 2, 3), (2, 1, 1), (3, 0, 0)]


def test_keep_attribute_renamed_in_grouping_operand(tables):
    """The grouping operand renames an attribute of a subquery, an aggregation."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    q = per_subject.proj(kind="species").aggr(Trial, "kind", n="count(trial_id)")
    assert rows(q, "subject_id", "kind", "n") == [(1, "mouse", 3), (2, "rat", 1), (3, "mouse", 0)]


def test_keep_attribute_of_computed_projection(tables):
    """The grouping operand computes an attribute from a kept attribute of an aggregation."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    labeled = per_subject.proj(label="concat(species, '!')")
    q = labeled.aggr(Trial, "label", n="count(trial_id)")
    assert rows(q, "subject_id", "label", "n") == [(1, "mouse!", 3), (2, "rat!", 1), (3, "mouse!", 0)]


def test_computation_on_kept_attribute(tables):
    """A computation names the kept attribute inside ANY_VALUE itself; it is SQL as written."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, product="count(trial_id) * ANY_VALUE(n_sessions)", exclude_nonmatching=True)
    assert rows(q, "subject_id", "product") == [(1, 6), (2, 1)]


def test_ratio_with_kept_attribute(tables):
    """The example in the aggr docstring runs on every backend."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n_sessions="count(session_id)")
    q = per_subject.aggr(
        Trial,
        n_trials_per_session="count(trial_id) * 1.0 / NULLIF(ANY_VALUE(n_sessions), 0)",
    )
    ratios = {k: None if v is None else float(v) for k, v in rows(q, "subject_id", "n_trials_per_session")}
    assert ratios == {1: 1.5, 2: 1.0, 3: None}


def test_top_ordered_by_aggregate_alias(tables):
    """dj.Top on an aggregation orders by the name of the computed attribute."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n="count(session_id)")
    top = per_subject & dj.Top(limit=2, order_by="n DESC, subject_id")
    assert rows(top, "subject_id", "n") == [(1, 2), (2, 1)]


def test_restrict_by_kept_attribute(tables):
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, "n_sessions", n_trials="count(trial_id)")
    assert rows(q & "n_sessions > 1", "subject_id") == [(1,)]
    assert rows(q & {"n_sessions": 1}, "subject_id") == [(2,)]
    assert rows(q & "n_trials > n_sessions", "subject_id") == [(1,)]
    assert len(q & "n_sessions = 0") == 1


def test_top_ordered_by_kept_attribute(tables):
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, "n_sessions", n_trials="count(trial_id)")
    top = q & dj.Top(limit=1, order_by="n_sessions DESC")
    assert rows(top, "subject_id", "n_sessions") == [(1, 2)]


def test_top_ordered_by_expression_on_kept_attribute(tables):
    """The ORDER BY of dj.Top refers to the kept attribute, not to the ungrouped input column."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, ..., n_trials="count(trial_id)")
    top = q & dj.Top(limit=2, order_by="length(species) DESC, subject_id")
    assert rows(top, "subject_id", "species") == [(1, "mouse"), (3, "mouse")]
    top = (q & "n_trials > 0") & dj.Top(limit=1, order_by="length(species), subject_id")
    assert rows(top, "subject_id", "species") == [(2, "rat")]


def test_keep_attribute_renamed_by_projection_of_aggregation(tables):
    """The grouping operand is an aggregation that renames an attribute without a subquery."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n_sessions="count(session_id)")
    q = per_subject.proj(m="n_sessions").aggr(Trial, "m", n="count(trial_id)")
    assert rows(q, "subject_id", "m", "n") == [(1, 2, 3), (2, 1, 1), (3, 0, 0)]


def test_projection_computes_on_kept_attribute(tables):
    """A projection after aggr computes on the one value per group of a kept attribute."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, ..., n_trials="count(trial_id)")
    assert rows(q.proj(z="n_sessions * 2"), "subject_id", "z") == [(1, 4), (2, 2), (3, 0)]
    assert rows(q.proj(z="concat(species, '!')"), "subject_id", "z") == [(1, "mouse!"), (2, "rat!"), (3, "mouse!")]
    assert rows((q & "species = 'mouse'").proj(z="n_sessions + n_trials"), "subject_id", "z") == [(1, 5), (3, 0)]
    assert rows(q.proj(sp="species"), "subject_id", "sp") == [(1, "mouse"), (2, "rat"), (3, "mouse")]


def test_union_with_kept_attribute(tables):
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    q = per_subject.aggr(Trial, "species", n_trials="count(trial_id)")
    labels = Subject.proj(label="concat(species, '!')")
    u = (q.proj("species") & "subject_id < 3") + (labels & "subject_id > 1")
    assert rows(u, "subject_id", "species", "label") == [(1, "mouse", None), (2, "rat", "rat!"), (3, None, "mouse!")]


def test_nested_aggregation_keeps_kept_attribute(tables):
    """Three levels: each keeps the attribute computed at the first."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, n_sessions="count(session_id)")
    middle = per_subject.aggr(Trial, "n_sessions", n_trials="count(trial_id)")
    outer = middle.aggr(Session, "n_sessions", "n_trials", n="count(session_id)")
    assert rows(outer, "subject_id", "n_sessions", "n_trials", "n") == [(1, 2, 3, 2), (2, 1, 1, 1), (3, 0, 0, 0)]


def test_aggregation_of_aggregation_unchanged(tables):
    """Aggregating over an aggregation, rather than grouping by one."""
    Subject, Session, Trial = tables
    q = Subject.aggr(Session.aggr(Trial, n_trials="count(trial_id)"), max_trials="max(n_trials)")
    assert rows(q, "subject_id", "max_trials") == [(1, 2), (2, 1), (3, None)]


def test_universal_set_over_aggregation_on_kept_attribute(tables):
    """dj.U on an attribute kept but not grouped: DISTINCT over the grouped rows."""
    Subject, Session, Trial = tables
    q = dj.U("species") & Subject.aggr(Subject.proj(), ..., n="count(*)")
    assert rows(q, "species") == [("mouse",), ("rat",)]
    assert len(q) == 2


def test_universal_set_over_aggregation_of_aggregation(tables):
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    q = dj.U("species") & per_subject.aggr(Trial, ..., n_trials="count(trial_id)")
    assert rows(q, "species") == [("mouse",), ("rat",)]


def test_universal_set_aggregation_unchanged(tables):
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    q = dj.U("species").aggr(per_subject, total="sum(n_sessions)")
    assert rows(q, "species", "total") == [("mouse", 2), ("rat", 1)]


def test_kept_attribute_in_select_is_any_value(tables):
    Subject, Session, Trial = tables
    q = Subject.aggr(Session, "species", n="count(session_id)")
    sql = q.make_sql()
    quote = q.connection.adapter.quote_identifier
    assert f"ANY_VALUE({quote('species')}) as {quote('species')}" in sql
    assert f"ANY_VALUE({quote('subject_id')})" not in sql


def test_top_ordered_by_aggregate_expression(tables):
    """On PostgreSQL and DuckDB, dj.Top ordered by an aggregate expression stays in the grouped query."""
    Subject, Session, Trial = tables
    if Subject.connection.adapter.backend == "mysql":
        pytest.skip("MySQL takes the quoted function name for a stored function (see the dj.Top docstring)")
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    top = per_subject & dj.Top(limit=1, order_by="count(session_id) DESC")
    assert rows(top, "subject_id", "n_sessions") == [(1, 2)]
    top = per_subject & dj.Top(limit=1, order_by="count(*) DESC")
    assert rows(top, "subject_id", "n_sessions") == [(1, 2)]


# --- A complement on a kept attribute ----------------------------------------------------------


@pytest.fixture
def labs(schema_by_backend):
    """Animals that reference a lab in a secondary attribute, their visits, and recorded weights."""
    schema = schema_by_backend

    @schema
    class Lab(dj.Lookup):
        definition = """
        lab : varchar(16)
        ---
        closed : int32
        """
        contents = [("a", 0), ("b", 1)]

    @schema
    class Animal(dj.Entry):
        definition = """
        animal_id : int32
        ---
        -> Lab
        weight : int32
        """

    @schema
    class Visit(dj.Entry):
        definition = """
        -> Animal
        visit_id : int32
        """

    @schema
    class Weighing(dj.Entry):
        definition = """
        weighing_id : int32
        ---
        weight : int32
        """

    Animal.insert([(1, "a", 20), (2, "b", 25), (3, "b", 30), (4, "a", 25)])
    Visit.insert([(1, 1), (1, 2), (2, 1), (3, 1)])
    Weighing.insert([(1, 25)])
    return Lab, Animal, Visit, Weighing


def test_complement_on_kept_attribute(labs):
    """``per_animal - (Lab & ...)`` correlates on the kept ``lab``; MySQL rejected it in HAVING."""
    Lab, Animal, Visit, Weighing = labs
    per_animal = Animal.aggr(Visit, "lab", n="count(visit_id)")
    assert rows(per_animal - (Lab & "closed = 1"), "animal_id", "lab", "n") == [(1, "a", 2), (4, "a", 0)]
    assert rows(per_animal - (Lab & {"lab": "b"}).proj(), "animal_id") == [(1,), (4,)]
    assert rows(per_animal.restrict(dj.Not(Lab & "closed = 1")), "animal_id") == [(1,), (4,)]
    # The positive restriction is unchanged.
    assert rows(per_animal & (Lab & "closed = 1"), "animal_id") == [(2,), (3,)]
    assert rows(per_animal & (Lab & {"lab": "b"}).proj(), "animal_id") == [(2,), (3,)]


def test_complement_on_kept_attribute_without_lineage(labs):
    """A complement by an unrelated table that shares the name of a kept attribute."""
    Lab, Animal, Visit, Weighing = labs
    per_animal = Animal.aggr(Visit.proj(), "weight", n="count(*)", exclude_nonmatching=True)
    q = per_animal.restrict(dj.Not(Weighing.proj("weight")), semantic_check=False)
    assert rows(q, "animal_id", "weight", "n") == [(1, 20, 2), (3, 30, 1)]
    q = per_animal.restrict(Weighing.proj("weight"), semantic_check=False)
    assert rows(q, "animal_id", "weight", "n") == [(2, 25, 1)]


# --- Only a grouping operand built from keyed tables has one value per group ----------------------


def grouping_error(connection):
    """The error the backend raises for an attribute that is neither grouped nor aggregated."""
    if connection.adapter.backend == "postgresql":
        import psycopg2.errors

        return psycopg2.errors.GroupingError
    if connection.adapter.backend == "duckdb":
        return dj.errors.QuerySyntaxError
    import pymysql.err

    return pymysql.err.OperationalError


@pytest.fixture
def tag(schema_by_backend):
    """A table without a primary key, created by plain SQL: two tags, so each subject repeats."""
    conn = schema_by_backend.connection
    quote = conn.adapter.quote_identifier
    full_table_name = f"{quote(schema_by_backend.database)}.{quote('tag')}"
    conn.query(f"CREATE TABLE {full_table_name} (tag varchar(16) NOT NULL)")
    conn.query(f"INSERT INTO {full_table_name} VALUES ('a'), ('b')")
    return dj.FreeTable(conn, full_table_name)


@pytest.fixture
def settings(schema_by_backend, tables):
    """A singleton table: one row or none."""

    @schema_by_backend
    class Settings(dj.Lookup):
        definition = """
        ---
        level : int32
        """

    return Settings


def test_keyless_grouping_operand_is_refused(tables, tag):
    """``Subject * tag`` has two rows per subject with different tags: no ANY_VALUE picks one."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    error = grouping_error(Subject.connection)
    quote = Subject.connection.adapter.quote_identifier
    for q in (
        (Subject * tag).aggr(Session, "tag", n="count(session_id)"),
        (per_subject * tag).aggr(Trial, "tag", n="count(trial_id)"),
        tag.aggr(Subject, "tag", n="count(*)"),
    ):
        assert f"ANY_VALUE({quote('tag')})" not in q.make_sql()
        with pytest.raises(error):
            q.to_dicts()


def test_aggregation_over_keyless_group_keeps_attribute(tables, tag):
    """``Subject.aggr(Subject.proj() * tag, ...)`` has one row per subject: a later aggr keeps its attributes."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Subject.proj() * tag, n_tags="count(tag)")
    q = per_subject.aggr(Session, "n_tags", n="count(session_id)")
    assert rows(q, "subject_id", "n_tags", "n") == [(1, 2, 2), (2, 2, 1), (3, 2, 0)]


def test_singleton_grouping_operand_keeps_attribute(tables, settings):
    """A singleton table has one row: its attributes have one value per group."""
    Subject, Session, Trial = tables
    per_subject = Subject.aggr(Session, ..., n_sessions="count(session_id)")
    q = settings.aggr(Session, "level", n="count(session_id)")
    assert q.to_dicts() == []  # no settings row: no group
    settings.insert1({"level": 3})
    assert q.to_dicts() == [{"level": 3, "n": 3}]
    q = (Subject * settings).aggr(Session, "level", n="count(session_id)")
    assert rows(q, "subject_id", "level", "n") == [(1, 3, 2), (2, 3, 1), (3, 3, 0)]
    q = (per_subject * settings).aggr(Trial, "level", "n_sessions", n="count(trial_id)")
    assert rows(q, "subject_id", "level", "n_sessions", "n") == [(1, 3, 2, 3), (2, 3, 1, 1), (3, 3, 0, 0)]
