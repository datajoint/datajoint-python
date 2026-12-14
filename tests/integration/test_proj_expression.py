"""
A projection is a plain query expression, never a table (#1797).

``proj()`` on a table, or on a restriction of one, returns a ``QueryExpression``
with none of the table's methods. A projection can still stand for its parent in a
foreign key with renamed attributes, on MySQL and on PostgreSQL, including a parent
whose primary key holds an enum. An aggregation stays an aggregation when projected.
"""

import logging
import time

import pytest

import datajoint as dj
from datajoint.declare import declare
from datajoint.errors import DataJointError
from datajoint.expression import Aggregation, QueryExpression

TABLE_METHODS = (
    "insert",
    "insert1",
    "delete",
    "delete_quick",
    "drop",
    "describe",
    "alter",
    "full_table_name",
    "table_name",
    "database",
)


def _drop(connection, backend, name):
    quote = connection.adapter.quote_identifier
    connection.query(
        f"DROP DATABASE IF EXISTS {quote(name)}" if backend == "mysql" else f"DROP SCHEMA IF EXISTS {quote(name)} CASCADE"
    )


@pytest.fixture
def two_schemas(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    stamp = str(int(time.time() * 1000))[-8:]
    names = [f"djtest_proj_{tag}_{backend}_{stamp}"[:64] for tag in ("a", "b")]
    schemas = [dj.Schema(name, connection=connection_by_backend) for name in names]
    yield schemas
    if connection_by_backend.is_connected:
        for name in reversed(names):
            _drop(connection_by_backend, backend, name)


@pytest.fixture
def subject(two_schemas):
    schema, _ = two_schemas

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        ---
        species : varchar(16)
        weight : float64
        """

    Subject.insert([(1, "mouse", 20.0), (2, "mouse", 25.0), (3, "rat", 300.0)])
    return Subject


# ---------------------------------------------------------------------------
# What proj() returns
# ---------------------------------------------------------------------------


def test_projection_is_a_query_expression(subject):
    Subject = subject
    projections = {
        "class": Subject.proj(),
        "instance_renamed": Subject().proj(sid="subject_id"),
        "restricted": (Subject & "subject_id > 1").proj(),
        "anti_restricted": (Subject - {"subject_id": 1}).proj("species"),
        "top": (Subject & dj.Top(1, "subject_id DESC")).proj(),
        "ellipsis": Subject.proj(...),
        "computed": Subject.proj(w2="2 * weight"),
    }
    # every name in the list is a table attribute, so the checks below test something
    assert all(hasattr(Subject(), method) for method in TABLE_METHODS)
    for name, projection in projections.items():
        assert type(projection) is QueryExpression, name
        assert projection.support == [Subject.full_table_name], name
        for method in TABLE_METHODS:
            assert not hasattr(projection, method), (name, method)


def test_projection_rows_unchanged(subject):
    Subject = subject
    assert Subject.proj().to_dicts(order_by="subject_id") == [{"subject_id": k} for k in (1, 2, 3)]
    assert Subject.proj(sid="subject_id").to_dicts(order_by="sid") == [{"sid": k} for k in (1, 2, 3)]
    assert (Subject & "subject_id > 1").proj("species").to_dicts(order_by="subject_id") == [
        {"subject_id": 2, "species": "mouse"},
        {"subject_id": 3, "species": "rat"},
    ]
    # the restriction is applied in the same SELECT, not through a subquery
    restricted = (Subject & "subject_id > 1").proj()
    assert restricted.make_sql().count("SELECT") == 1
    assert len(restricted) == 2
    # projecting again and restricting by a renamed attribute
    assert len(Subject.proj(sid="subject_id").proj() & "sid = 2") == 1
    # a projection used as a restriction
    assert len(Subject & (Subject & "species = 'rat'").proj()) == 1


def test_projection_does_not_share_the_restriction(subject):
    Subject = subject
    restricted = Subject & "subject_id > 1"
    projection = restricted.proj()
    narrower = projection & "subject_id > 2"
    assert len(restricted) == 2
    assert len(projection) == 2
    assert len(narrower) == 1
    assert projection.restriction is not restricted.restriction


def test_restrictions_remain_tables(subject):
    Subject = subject
    for expression in (
        Subject & "subject_id = 1",
        Subject - {"subject_id": 1},
        Subject & dj.Top(1, "subject_id DESC"),
        Subject & "subject_id > 1" & dj.Top(1),
    ):
        assert isinstance(expression, Subject)
        assert hasattr(expression, "delete")


def test_top_kept_through_projection(subject):
    Subject = subject
    top = (Subject & dj.Top(1, "subject_id DESC")).proj()
    assert type(top) is QueryExpression
    assert top.to_dicts() == [{"subject_id": 3}]
    assert len(top) == 1
    assert (Subject.proj(sid="subject_id") & dj.Top(1, "sid DESC")).to_dicts() == [{"sid": 3}]
    assert (Subject & dj.Top(2, "weight")).proj("weight").to_dicts(order_by="weight") == [
        {"subject_id": 1, "weight": 20.0},
        {"subject_id": 2, "weight": 25.0},
    ]


def test_aggregation_unchanged(subject):
    Subject = subject
    aggregation = Subject.aggr(Subject.proj(), n="count(*)")
    assert isinstance(aggregation, Aggregation)
    assert len(aggregation) == 3
    assert isinstance(aggregation.proj(), Aggregation)

    by_species = dj.U("species").aggr(Subject, n="count(*)")
    assert isinstance(by_species, Aggregation)
    assert sorted(by_species.to_arrays("n").tolist()) == [1, 2]

    distinct = dj.U("species") & Subject
    assert type(distinct) is QueryExpression
    assert len(distinct) == 2


def test_restricted_aggregation_unchanged(subject):
    Subject = subject
    restricted = dj.U("species") & Subject.aggr(Subject.proj(), ..., n="count(*)")
    assert isinstance(restricted, Aggregation)
    if Subject.connection.adapter.backend == "postgresql":
        # PostgreSQL rejects the ungrouped "species" of the grouping subquery (#1809).
        # When #1809 is fixed, this raises no error: drop the branch.
        with pytest.raises(Exception, match="GROUP BY"):
            len(restricted)
        return
    assert len(restricted) == 2


def test_projection_has_no_delete(subject):
    Subject = subject
    projection = Subject.proj(sid="subject_id") & dj.Top(1)
    with pytest.raises(AttributeError):
        projection.delete()
    (Subject & dj.Top(1, "subject_id DESC")).delete(prompt=False)
    assert Subject.to_arrays("subject_id").tolist() == [1, 2]


def test_diagram_rejects_a_projection(subject):
    Subject = subject
    for build in (
        lambda: dj.Diagram(Subject.proj()),
        lambda: dj.Diagram(Subject) + Subject.proj(),
        lambda: dj.Diagram(Subject) - Subject.proj(sid="subject_id"),
        lambda: dj.Diagram.cascade(Subject.proj()),
        lambda: dj.Diagram.trace((Subject & "subject_id = 1").proj()),
        lambda: dj.Diagram(Subject).restrict(Subject.proj() & "subject_id = 1"),
        lambda: dj.Diagram.cascade(Subject * Subject.proj(other="subject_id")),
    ):
        with pytest.raises(DataJointError, match="restrict the table"):
            build()
    # a restriction after dj.Top selects from the limited table: a query, not a table
    top_then_restrict = Subject & dj.Top(2, "subject_id DESC") & "subject_id > 1"
    assert not isinstance(top_then_restrict, Subject)
    for build in (
        lambda: dj.Diagram.cascade(top_then_restrict),
        lambda: dj.Diagram.trace(top_then_restrict),
        lambda: dj.Diagram(Subject).restrict(top_then_restrict),
    ):
        with pytest.raises(DataJointError, match="apply dj.Top after the other restrictions"):
            build()
    # the same rows, with dj.Top applied last, are a restriction of the table
    restrict_then_top = Subject & "subject_id > 1" & dj.Top(2, "subject_id DESC")
    assert isinstance(restrict_then_top, Subject)
    assert len(dj.Diagram.cascade(restrict_then_top).counts()) == 1
    # a table and a restriction of one are still accepted
    assert Subject.full_table_name in dj.Diagram(Subject & "subject_id = 1").nodes_to_show
    assert len(dj.Diagram.cascade(Subject & "subject_id = 1").counts()) == 1


# ---------------------------------------------------------------------------
# Foreign keys through projections
# ---------------------------------------------------------------------------


def _parents_through_alias(table):
    """Parent table and attribute map of each foreign key, following alias nodes."""
    deps = table.connection.dependencies
    result = []
    for parent, props in deps.parents(table.full_table_name):
        if parent.isdigit():  # alias node of a renamed foreign key
            parent = next(iter(deps.parents(parent)))[0]
        result.append((parent, tuple(sorted(props["attr_map"].items()))))
    return sorted(result)


def _enum_schema(connection, database, table_name, column):
    """The schema of a PostgreSQL column's enum type."""
    return connection.query(
        "SELECT udt_schema FROM information_schema.columns WHERE table_schema = %s AND table_name = %s AND column_name = %s",
        args=(database, table_name, column),
    ).fetchone()[0]


def _lineage(schema, table, attr):
    return schema.lineage.get(f"{schema.database}.{table.table_name}.{attr}")


def test_renamed_foreign_keys(two_schemas):
    """Same schema, part table, and a second schema, with plain keys."""
    first, second = two_schemas

    @first
    class Session(dj.Entry):
        definition = """
        session_id : int32
        ---
        note = "" : varchar(16)
        """

    @first
    class Pair(dj.Entry):
        definition = """
        -> Session
        -> Session.proj(other_session="session_id")
        """

    @first
    class Group(dj.Entry):
        definition = """
        group_id : int32
        """

        class Member(dj.Part):
            definition = """
            -> master.proj(m_id="group_id")
            -> Session
            """

    @second
    class Remote(dj.Entry):
        definition = """
        -> Session.proj(remote_id="session_id")
        """

    Session.insert([(1, "a"), (2, "b")])
    Pair.insert1((1, 2))
    Group.insert1((7,))
    Group.Member.insert1((7, 1))
    Remote.insert1((2,))
    assert Pair.primary_key == ["session_id", "other_session"]
    assert Group.Member.primary_key == ["m_id", "session_id"]
    assert Remote.primary_key == ["remote_id"]

    sess = Session.full_table_name
    assert _parents_through_alias(Pair) == sorted(
        [(sess, (("other_session", "session_id"),)), (sess, (("session_id", "session_id"),))]
    )
    assert (Group.full_table_name, (("m_id", "group_id"),)) in _parents_through_alias(Group.Member)
    assert _parents_through_alias(Remote) == [(sess, (("remote_id", "session_id"),))]

    origin = f"{first.database}.{Session.table_name}.session_id"
    assert _lineage(first, Pair, "other_session") == origin
    assert _lineage(first, Group.Member, "m_id") == f"{first.database}.{Group.table_name}.group_id"
    assert _lineage(second, Remote, "remote_id") == origin

    with pytest.raises(dj.errors.IntegrityError):
        Pair.insert1((1, 3))
    assert 'proj(other_session="session_id")' in Pair.describe().replace("'", '"')


def test_renamed_foreign_keys_with_enum_parent_key(two_schemas, caplog):
    """An enum in the parent's primary key, behind a projected foreign key (#1797)."""
    first, second = two_schemas
    connection = first.connection
    postgres = connection.adapter.backend == "postgresql"

    @first
    class Kind(dj.Lookup):
        definition = """
        kind : enum('a', 'b')
        idx : int32
        """
        contents = [("a", 1), ("b", 1)]

    @first
    class Same(dj.Entry):
        definition = """
        -> Kind.proj(other_kind="kind")
        """

    @first
    class Plain(dj.Entry):
        definition = """
        -> Kind.proj()
        """

    @first
    class Master(dj.Entry):
        definition = """
        kind : enum('x', 'y')
        """

        class Item(dj.Part):
            definition = """
            -> master.proj(m_kind="kind")
            item : int32
            """

    @second
    class Remote(dj.Entry):
        definition = """
        -> Kind.proj(r_kind="kind")
        """

    Same.insert1(("a", 1))
    Plain.insert1(("b", 1))
    Master.insert1(("x",))
    Master.Item.insert1(("x", 1))
    Remote.insert1(("b", 1))
    assert Same.to_dicts() == [{"other_kind": "a", "idx": 1}]
    assert Master.Item.to_dicts() == [{"m_kind": "x", "item": 1}]
    assert Remote.to_dicts() == [{"r_kind": "b", "idx": 1}]
    with pytest.raises(dj.errors.IntegrityError):
        Remote.insert1(("a", 2))

    if postgres:
        # the enum types live in the parent's schema, also for a child in the second schema
        assert _enum_schema(connection, first.database, Same.table_name, "other_kind") == first.database
        assert _enum_schema(connection, first.database, Plain.table_name, "kind") == first.database
        assert _enum_schema(connection, first.database, Master.Item.table_name, "m_kind") == first.database
        assert _enum_schema(connection, second.database, Remote.table_name, "r_kind") == first.database

    origin = f"{first.database}.{Kind.table_name}.kind"
    assert _lineage(first, Same, "other_kind") == origin
    assert _lineage(first, Plain, "kind") == origin
    assert _lineage(first, Master.Item, "m_kind") == f"{first.database}.{Master.table_name}.kind"
    assert _lineage(second, Remote, "r_kind") == origin

    # refreshing the lineage, as a schema does when it loads, parses the definitions again
    with caplog.at_level(logging.WARNING, logger="datajoint"):
        Same()._refresh_lineage(context={"Kind": Kind})
        Remote()._refresh_lineage(context={"Kind": Kind})
        Master.Item()._refresh_lineage(context={"master": Master})
    assert "Could not refresh lineage" not in caplog.text

    # alter a table whose foreign key goes through a projection
    Same.definition = """
    -> Kind.proj(other_kind="kind")
    ---
    note = null : varchar(8)
    """
    Same.alter(prompt=False, context={"Kind": Kind})
    assert "note" in Same.heading.names
    assert Same.to_dicts() == [{"other_kind": "a", "idx": 1, "note": None}]
    described = Same.describe().replace("'", '"')
    assert 'Kind.proj(other_kind="kind")' in described

    Remote.definition = """
    -> Kind.proj(r_kind="kind")
    ---
    flag = 0 : int32
    """
    Remote.alter(prompt=False, context={"Kind": Kind})
    assert "flag" in Remote.heading.names


def test_projection_then_attribute_is_refused(two_schemas):
    first, _ = two_schemas

    @first
    class Owner(dj.Entry):
        definition = """
        owner_id : int32
        """

        class Part(dj.Part):
            definition = """
            -> master
            part_id : int32
            """

    with pytest.raises(DataJointError, match="no attribute Part"):

        @first
        class Bad(dj.Entry):
            definition = """
            -> Owner.proj(x="owner_id").Part
            """


def test_restricted_reference_is_refused(two_schemas):
    first, _ = two_schemas

    @first
    class Base(dj.Entry):
        definition = """
        base_id : int32
        """

    with pytest.raises(DataJointError):

        @first
        class Bad(dj.Entry):
            definition = """
            -> (Base & "base_id = 1").proj()
            """


@pytest.mark.parametrize(
    "reference",
    [
        lambda Base: Base & dj.Top(1),
        lambda Base: (Base & dj.Top(1)).proj(),
        lambda Base: (Base & dj.Top(1, "base_id DESC")).proj(other_id="base_id"),
    ],
    ids=["top", "top_then_proj", "top_then_rename"],
)
def test_limited_reference_is_refused(two_schemas, reference):
    """A foreign key cannot reference a dj.Top limit: the limit would be dropped."""
    first, _ = two_schemas

    @first
    class Base(dj.Entry):
        definition = """
        base_id : int32
        """

    Limited = reference(Base)  # noqa: F841 - referenced from the definition
    with pytest.raises(DataJointError, match="is not supported"):

        @first
        class Bad(dj.Entry):
            definition = """
            -> Limited
            """


def test_projection_declares_the_same_table(two_schemas):
    """
    A foreign key through a projection declares the same table, foreign key and
    indexes as one to the table itself; a renamed one differs only in the names.
    """
    first, second = two_schemas
    adapter = first.connection.adapter

    @first
    class Kind(dj.Lookup):
        definition = """
        kind : enum('a', 'b')
        idx : int32
        ---
        label = "" : varchar(8)
        """

    context = {"Kind": Kind}
    for schema in (first, second):
        target = adapter.make_full_table_name(schema.database, "child")
        direct = declare(target, "-> Kind", context, adapter)
        assert declare(target, "-> Kind.proj()", context, adapter) == direct

        renamed = declare(target, '-> Kind.proj(k="kind", i="idx")', context, adapter)
        plain = declare(target, "-> Kind", context, adapter)
        assert renamed[2] == ["k", "i"]
        quote = adapter.quote_identifier
        renamed_sql = renamed[0].replace(quote("k"), quote("kind")).replace(quote("i"), quote("idx"))
        assert renamed_sql == plain[0]
        assert Kind.full_table_name in renamed[0]


def test_projection_copies_every_query_field(subject):
    """
    A projection of a table sets every field that QueryExpression declares.

    Table._copy_for_projection copies the fields one by one. A field added to
    QueryExpression later and not copied there would be silently dropped from
    projections; this test fails in that case.
    """
    declared = {
        name
        for name, value in vars(QueryExpression).items()
        if name.startswith("_")
        and not name.startswith("__")
        and name != "_subquery_alias_count"
        and not callable(value)
        and not isinstance(value, (property, classmethod, staticmethod))
    }
    projection = subject()._copy_for_projection()
    assert declared <= set(vars(projection)), declared - set(vars(projection))
