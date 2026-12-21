"""
Two foreign keys of one table that bring the same attribute name share one column
only when the two attributes have the same lineage (#1748).
"""

import time
import types

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema = dj.Schema(f"djtest_namesake_{backend}_{test_id}"[:64], connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


def _parents(schema):
    @schema
    class A(dj.Lookup):
        definition = """
        a : int32
        """

    @schema
    class X(dj.Entry):
        definition = """
        -> A
        ix : int32
        """

    @schema
    class Y(dj.Entry):
        definition = """
        -> A
        ix : int32
        """

    return A, X, Y


def test_namesakes_with_different_lineages_are_refused(schema_by_backend):
    schema = schema_by_backend
    A, X, Y = _parents(schema)

    with pytest.raises(dj.DataJointError, match="different lineage") as excinfo:

        @schema
        class Z(dj.Entry):
            definition = """
            -> X
            -> Y
            """

    message = str(excinfo.value)
    assert "`ix`" in message
    assert "the foreign key to X already brings" in message
    assert '"-> Y.proj(other_ix="ix")"' in message
    assert "z" not in [t.strip('`"') for t in schema.list_tables()]


def test_refusal_of_a_projected_namesake_suggests_the_referenced_name(schema_by_backend):
    """
    For a projected foreign key, the suggested rename maps to the attribute name of
    the referenced table, not to the name the projection gave it.
    """
    schema = schema_by_backend
    A, X, Y = _parents(schema)

    @schema
    class K(dj.Lookup):
        definition = """
        k : int32
        """

    @schema
    class W(dj.Entry):
        definition = """
        -> K
        """

    with pytest.raises(dj.DataJointError, match="different lineage") as excinfo:

        @schema
        class V(dj.Entry):
            definition = """
            -> W
            -> Y.proj(k="ix")
            """

    message = str(excinfo.value)
    assert "`k`" in message
    assert "the foreign key to W already brings" in message
    assert '"-> Y.proj(other_k="ix")"' in message
    assert "v" not in [t.strip('`"') for t in schema.list_tables()]


def test_refusal_names_a_table_the_context_search_misses_as_written(schema_by_backend):
    """
    A table reached through an object that is not a module, such as a namespace, is not
    found by the context search. The suggestion then names it as the reference does.
    """
    schema = schema_by_backend
    A, X, Y = _parents(schema)
    context = dict(A=A, X=X, ns=types.SimpleNamespace(Y=Y))

    class Z(dj.Entry):
        definition = """
        -> X
        -> ns.Y
        """

    with pytest.raises(dj.DataJointError, match="different lineage") as excinfo:
        schema(Z, context=context)

    message = str(excinfo.value)
    assert "the foreign key to X already brings" in message
    assert '"-> ns.Y.proj(other_ix="ix")"' in message
    assert "z" not in [t.strip('`"') for t in schema.list_tables()]


def test_refusal_of_a_projection_keeps_its_other_renames(schema_by_backend):
    """
    For a projection with more than one rename, the suggestion keeps the renames it
    does not change, so it can replace the line as is.
    """
    schema = schema_by_backend
    A, X, Y = _parents(schema)

    @schema
    class J(dj.Entry):
        definition = """
        -> A
        ix : int32
        jx : int32
        """

    @schema
    class K(dj.Lookup):
        definition = """
        k : int32
        """

    @schema
    class W(dj.Entry):
        definition = """
        -> K
        """

    with pytest.raises(dj.DataJointError, match="different lineage") as excinfo:

        @schema
        class V(dj.Entry):
            definition = """
            -> W
            -> J.proj(k="ix", m="jx")
            """

    message = str(excinfo.value)
    assert "the foreign key to W already brings" in message
    assert '"-> J.proj(other_k="ix", m="jx")"' in message
    assert "v" not in [t.strip('`"') for t in schema.list_tables()]


def test_refusal_names_an_earlier_table_the_context_search_misses_as_written(schema_by_backend):
    """
    When the earlier foreign key reaches its table through an object that is not a
    module, such as a namespace, the message names that table as its reference does,
    not by its quoted full table name.
    """
    schema = schema_by_backend
    A, X, Y = _parents(schema)
    context = dict(A=A, Y=Y, ns=types.SimpleNamespace(X=X))

    class Z(dj.Entry):
        definition = """
        -> ns.X
        -> Y
        """

    with pytest.raises(dj.DataJointError, match="different lineage") as excinfo:
        schema(Z, context=context)

    message = str(excinfo.value)
    assert "the foreign key to ns.X already brings" in message
    assert '"-> Y.proj(other_ix="ix")"' in message
    assert "z" not in [t.strip('`"') for t in schema.list_tables()]


def test_namesakes_with_the_same_lineage_share_a_column(schema_by_backend):
    schema = schema_by_backend
    A, X, Y = _parents(schema)

    @schema
    class Z(dj.Entry):
        definition = """
        -> X
        -> Y.proj(iy="ix")
        """

    # `a` reaches Z through both parents and is shared; `ix` and `iy` stay apart
    assert Z.primary_key == ["a", "ix", "iy"]
    A.insert1({"a": 1})
    X.insert1({"a": 1, "ix": 1})
    Y.insert1({"a": 1, "ix": 2})
    Z.insert1({"a": 1, "ix": 1, "iy": 2})
    assert len(Z * X) == 1
