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


@pytest.fixture(scope="function", params=[True, False], ids=["pruned", "unpruned"])
def prune(request):
    with dj.config.override(prune_subqueries=request.param):
        yield request.param


@pytest.fixture(scope="function")
def tables(schema_by_backend, prune):
    schema = schema_by_backend

    @schema
    class Subject(dj.Manual):
        definition = """
        subject_id : int32
        ---
        species : varchar(16)
        """

    @schema
    class Session(dj.Manual):
        definition = """
        -> Subject
        session_id : int32
        """

    @schema
    class Trial(dj.Manual):
        definition = """
        -> Session
        trial_id : int32
        """

    Subject.insert([(1, "mouse"), (2, "rat"), (3, "mouse")])
    Session.insert([(1, 1), (1, 2), (2, 1)])
    Trial.insert([(1, 1, 1), (1, 1, 2), (1, 2, 1), (2, 1, 1)])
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
    Subject, Session, Trial = tables
    q = Subject.proj(kind="species").aggr(Session, "kind", n="count(session_id)")
    assert rows(q, "subject_id", "kind", "n") == [(1, "mouse", 2), (2, "rat", 1), (3, "mouse", 0)]


def test_keep_attribute_of_computed_projection(tables):
    Subject, Session, Trial = tables
    labeled = Subject.proj(label="concat(species, '!')")
    q = labeled.aggr(Session, "label", n="count(session_id)")
    assert rows(q, "subject_id", "label", "n") == [(1, "mouse!", 2), (2, "rat!", 1), (3, "mouse!", 0)]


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
