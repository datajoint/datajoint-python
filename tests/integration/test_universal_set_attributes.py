"""
dj.U(*attrs) & expr requires every attribute in attrs to be in the heading of expr.

An attribute missing from the heading raises a DataJointError that names it, whatever
the form of expr: a table class or instance, a restriction, a projection, a join, an
aggregation, a union, or a dj.Top-limited query. dj.U(...).aggr(group) checks its
attributes against the group the same way.

The reverse, restricting a query by a universal set (expr & dj.U(...), expr - dj.U(...),
or dj.U inside a list, an AndList, or dj.Not), raises a DataJointError.
All tests run on MySQL and PostgreSQL.
"""

import time

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """Create a fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_uattr_{backend}_{test_id}"[:64]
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
        session : int32
        ---
        rig : varchar(8)
        """

    Subject.insert([dict(subject_id=1, species="mouse"), dict(subject_id=2, species="rat")])
    Session.insert(
        [
            dict(subject_id=1, session=1, rig="A"),
            dict(subject_id=1, session=2, rig="B"),
            dict(subject_id=2, session=1, rig="A"),
        ]
    )
    return Subject, Session


FORMS = {
    "class": lambda Subject, Session: Session,
    "instance": lambda Subject, Session: Session(),
    "restriction": lambda Subject, Session: Session & "session = 1",
    "projection": lambda Subject, Session: Session.proj("rig"),
    "join": lambda Subject, Session: Session * Subject,
    "aggregation": lambda Subject, Session: Subject.aggr(Session, n="count(*)"),
    "union": lambda Subject, Session: Session.proj() + Session.proj(),
    "top": lambda Subject, Session: Session & dj.Top(2, order_by="session"),
    "universal": lambda Subject, Session: dj.U("subject_id", "rig") & Session,
}


@pytest.mark.parametrize("form", FORMS)
def test_unknown_attribute_is_refused(tables, form):
    """dj.U(...) & expr names every attribute that is not in the heading of expr."""
    expr = FORMS[form](*tables)
    with pytest.raises(dj.DataJointError, match=r"\['nope'\] are not in its heading"):
        dj.U("nope") & expr
    with pytest.raises(dj.DataJointError, match=r"\['nope', 'other'\] are not in its heading"):
        dj.U("subject_id", "nope", "other") & expr


def test_renamed_attribute(tables):
    """A projection that renames an attribute exposes the new name, not the old one."""
    _, Session = tables
    renamed = Session.proj(station="rig")
    with pytest.raises(dj.DataJointError, match=r"\['rig'\] are not in its heading"):
        dj.U("rig") & renamed
    assert sorted(row["station"] for row in (dj.U("station") & renamed).to_dicts()) == ["A", "B"]


def test_secondary_attribute_not_in_projection(tables):
    """An attribute that a projection leaves out is not in its heading."""
    _, Session = tables
    with pytest.raises(dj.DataJointError, match=r"\['rig'\] are not in its heading"):
        dj.U("rig") & Session.proj()


def test_known_attributes_are_accepted(tables):
    """Attributes in the heading, primary or secondary, still enumerate their values."""
    Subject, Session = tables
    assert len(dj.U("rig") & Session) == 2
    assert len(dj.U("subject_id", "rig") & Session) == 3
    assert len(dj.U("species") & (Session * Subject)) == 2
    assert len(dj.U() & Session) == 1


def test_aggr_unknown_attribute_is_refused(tables):
    """dj.U(...).aggr(group) refuses attributes that are not in the heading of the group."""
    _, Session = tables
    with pytest.raises(dj.DataJointError, match=r"Cannot aggregate dj.U\('nope'\) .*\['nope'\] are not in its heading"):
        dj.U("nope").aggr(Session, n="count(*)")


def _instance(query):
    """restrict() is a method of query instances; a table class is instantiated first."""
    return query() if isinstance(query, type) else query


RESTRICTIONS_BY_U = {
    "and": lambda q: q & dj.U("rig"),
    "sub": lambda q: q - dj.U("rig"),
    "no_attributes": lambda q: q & dj.U(),
    "unknown_attribute": lambda q: q & dj.U("nope"),
    "class": lambda q: q & dj.U,
    "class_sub": lambda q: q - dj.U,
    "restrict": lambda q: _instance(q).restrict(dj.U("rig")),
    "restrict_no_semantic_check": lambda q: _instance(q).restrict(dj.U("rig"), semantic_check=False),
    "list": lambda q: q & [dj.U("rig")],
    "list_with_condition": lambda q: q & ["session = 1", dj.U("rig")],
    "tuple": lambda q: q & (dj.U("rig"),),
    "list_sub": lambda q: q - [dj.U("rig")],
    "and_list": lambda q: q & dj.AndList(["session = 1", dj.U("rig")]),
    "and_list_sub": lambda q: q - dj.AndList([dj.U("rig")]),
    "not": lambda q: q & dj.Not(dj.U("rig")),
    "not_sub": lambda q: q - dj.Not(dj.U("rig")),
    "double_not": lambda q: q & dj.Not(dj.Not(dj.U("rig"))),
    "nested": lambda q: q & dj.AndList([[dj.Not(dj.U("rig"))]]),
}


@pytest.mark.parametrize("form", RESTRICTIONS_BY_U)
def test_restriction_by_universal_set_is_refused(tables, form):
    """Restricting a query by dj.U is refused in every form; the error points to dj.U(...) & query."""
    _, Session = tables
    for query in (Session, Session(), Session & "session = 1", Session.proj("rig")):
        with pytest.raises(dj.DataJointError, match=r"Cannot restrict a query by dj\.U.*& query"):
            RESTRICTIONS_BY_U[form](query)


def test_restriction_by_universal_set_names_attributes(tables):
    _, Session = tables
    with pytest.raises(dj.DataJointError, match=r"dj\.U\('subject_id', 'rig'\)"):
        Session & dj.U("subject_id", "rig")


def test_universal_set_restricted_by_query_still_works(tables):
    """dj.U(...) & query enumerates distinct values, and its result can restrict other queries."""
    Subject, Session = tables
    rigs = dj.U("rig") & Session
    assert sorted(row["rig"] for row in rigs.to_dicts()) == ["A", "B"]
    assert list(rigs.primary_key) == ["rig"]
    assert len(dj.U("subject_id") & (Session & "rig = 'B'")) == 1
    # the result of dj.U(...) & query is an ordinary query expression and may restrict others
    assert len(Subject & (dj.U("subject_id") & (Session & "rig = 'B'"))) == 1
    assert len(Subject - (dj.U("subject_id") & (Session & "rig = 'B'"))) == 1
