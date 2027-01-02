"""
Integration tests for ``Table.trace()``, ``dj.Diagram.expand(seed, "up")``.

The upward mirror of ``Table.cascade()``: from a restricted seed, the rows the
seed rows depend on, in every ancestor table, combined over all foreign-key
paths.
"""

import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend, request):
    """Create a fresh schema for each trace test."""
    backend = db_creds_by_backend["backend"]
    import time

    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_trace_{backend}_{test_id}"[:64]

    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(
                f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}"
            )
        except Exception:
            pass

    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema

    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(
                f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}"
            )
        except Exception:
            pass


def test_trace_single_hop(schema_by_backend):
    """trace(Child & key)[Parent] returns Parent restricted via the FK."""

    @schema_by_backend
    class Parent(dj.Manual):
        definition = """
        parent_id : int32
        ---
        name : varchar(64)
        """

    @schema_by_backend
    class Child(dj.Manual):
        definition = """
        -> Parent
        child_id : int32
        """

    Parent.insert([(1, "alice"), (2, "bob")])
    Child.insert([(1, 10), (1, 11), (2, 20)])

    trace = (Child & {"parent_id": 1, "child_id": 10}).trace()

    # Seed itself
    assert len(trace[Child]) == 1

    # Ancestor: Parent restricted to the rows that contributed to the seed
    assert len(trace[Parent]) == 1
    assert trace[Parent].fetch1("parent_id") == 1


def test_trace_multi_hop(schema_by_backend):
    """trace walks through intermediate ancestors (Grandparent ← Parent ← Child)."""

    @schema_by_backend
    class Grandparent(dj.Manual):
        definition = """
        gp_id : int32
        """

    @schema_by_backend
    class Parent(dj.Manual):
        definition = """
        -> Grandparent
        parent_id : int32
        """

    @schema_by_backend
    class Child(dj.Manual):
        definition = """
        -> Parent
        child_id : int32
        """

    Grandparent.insert([(1,), (2,)])
    Parent.insert([(1, 10), (1, 11), (2, 20)])
    Child.insert([(1, 10, 100), (1, 11, 110), (2, 20, 200)])

    trace = (Child & {"gp_id": 1, "parent_id": 10, "child_id": 100}).trace()

    # All three ancestors restricted to the one contributing tuple per level
    assert len(trace[Child]) == 1
    assert len(trace[Parent]) == 1
    assert len(trace[Grandparent]) == 1
    assert trace[Grandparent].fetch1("gp_id") == 1


def test_trace_renamed_fk(schema_by_backend):
    """Renamed FK (.proj(...)) — the upward rule reverses the rename."""

    @schema_by_backend
    class Animal(dj.Manual):
        definition = """
        animal_id : int32
        ---
        species : varchar(64)
        """

    @schema_by_backend
    class Observation(dj.Manual):
        definition = """
        obs_id : int32
        ---
        -> Animal.proj(subject_id='animal_id')
        measurement : float64
        """

    Animal.insert([(1, "Mouse"), (2, "Rat")])
    Observation.insert([(10, 1, 1.5), (11, 1, 2.5), (20, 2, 3.0)])

    # Observation columns: obs_id, subject_id (renamed), measurement.
    # No `animal_id` column on Observation — the upward walk must reverse the rename.
    trace = (Observation & {"obs_id": 10}).trace()

    assert len(trace[Animal]) == 1
    assert trace[Animal].fetch1("animal_id") == 1
    assert trace[Animal].fetch1("species") == "Mouse"


def test_trace_or_convergence_two_paths(schema_by_backend):
    """Two FK paths from child to the same ancestor → OR (union) at the ancestor."""

    @schema_by_backend
    class Source(dj.Manual):
        definition = """
        source_id : int32
        """

    @schema_by_backend
    class Downstream(dj.Manual):
        definition = """
        downstream_id : int32
        ---
        -> Source
        -> Source.proj(comparison_src='source_id')
        """

    Source.insert([(1,), (2,), (3,)])
    # Downstream rows reference Source via two columns; OR convergence means the
    # ancestor is restricted to the UNION of contributors across both FK paths.
    Downstream.insert(
        [
            (100, 1, 2),  # primary source=1, comparison_src=2
            (101, 3, 3),  # primary source=3, comparison_src=3
        ]
    )

    trace = (Downstream & {"downstream_id": 100}).trace()

    # Source is restricted via BOTH FK paths from row 100 → {1, 2}
    contributing = set(trace[Source].fetch("source_id"))
    assert contributing == {1, 2}


def test_trace_rejects_non_ancestor(schema_by_backend):
    """Indexing into a table that isn't in the trace's subgraph raises."""

    @schema_by_backend
    class A(dj.Manual):
        definition = """
        a_id : int32
        """

    @schema_by_backend
    class B(dj.Manual):
        definition = """
        b_id : int32
        """

    @schema_by_backend
    class C(dj.Manual):
        definition = """
        -> A
        c_id : int32
        """

    A.insert([(1,)])
    B.insert([(99,)])
    C.insert([(1, 10)])

    trace = (C & {"a_id": 1, "c_id": 10}).trace()

    # A is an ancestor — OK
    assert len(trace[A]) == 1

    # B is unrelated — should raise
    with pytest.raises(DataJointError, match="not in the diagram"):
        trace[B]


def test_trace_string_indexing_returns_freetable(schema_by_backend):
    """trace[str] returns the user's class when the context resolves it, and a FreeTable otherwise."""
    from datajoint.table import FreeTable

    @schema_by_backend
    class Parent(dj.Manual):
        definition = """
        parent_id : int32
        """

    @schema_by_backend
    class Child(dj.Manual):
        definition = """
        -> Parent
        child_id : int32
        """

    Parent.insert([(1,), (2,)])
    Child.insert([(1, 10), (2, 20)])

    trace = (Child & {"parent_id": 1, "child_id": 10}).trace()

    # String accepts the SQL-quoted full name; the caller's context resolves the class
    parent_via_string = trace[Parent.full_table_name]
    assert isinstance(parent_via_string, Parent)
    assert len(parent_via_string) == 1

    # Without the class in the context, a FreeTable
    seed = dj.Diagram(Child & {"parent_id": 1, "child_id": 10}, context={})
    free = dj.Diagram.expand(seed, "up")[Parent.full_table_name]
    assert isinstance(free, FreeTable)
    assert len(free) == 1


def test_trace_counts(schema_by_backend):
    """trace.counts() reports per-ancestor row counts under the seed's restriction."""

    @schema_by_backend
    class Grandparent(dj.Manual):
        definition = """
        gp_id : int32
        """

    @schema_by_backend
    class Parent(dj.Manual):
        definition = """
        -> Grandparent
        parent_id : int32
        """

    @schema_by_backend
    class Child(dj.Manual):
        definition = """
        -> Parent
        child_id : int32
        """

    Grandparent.insert([(1,), (2,)])
    Parent.insert([(1, 10), (1, 11), (2, 20)])
    Child.insert([(1, 10, 100), (1, 11, 110), (2, 20, 200)])

    trace = (Child & {"gp_id": 1}).trace()
    counts = trace.counts()

    assert counts[Grandparent.full_table_name] == 1
    assert counts[Parent.full_table_name] == 2
    assert counts[Child.full_table_name] == 2


def test_trace_multi_hop_diamond_or_convergence(schema_by_backend):
    """Diamond: an ancestor reached via two MULTI-HOP paths → OR-union across
    both arms. Unlike test_trace_or_convergence_two_paths (adjacent two-edge
    case), this forces the reverse-topo walk to accumulate a contributor for the
    same ancestor across separate multi-pass arms. A regression that dropped an
    OR arm would yield a subset here."""

    @schema_by_backend
    class Root(dj.Manual):
        definition = """
        root_id : int32
        """

    @schema_by_backend
    class Left(dj.Manual):
        definition = """
        -> Root
        left_id : int32
        """

    @schema_by_backend
    class Right(dj.Manual):
        # renamed FK avoids the root_id name collision when Leaf reconverges
        definition = """
        -> Root.proj(root_id2='root_id')
        right_id : int32
        """

    @schema_by_backend
    class Leaf(dj.Manual):
        definition = """
        -> Left
        -> Right
        leaf_id : int32
        """

    Root.insert([(1,), (2,), (3,)])
    Left.insert([(1, 10)])  # Left row → Root 1
    Right.insert([(2, 20)])  # Right row (root_id2=2) → Root 2
    # Leaf PK order: root_id, left_id, root_id2, right_id, leaf_id
    Leaf.insert([(1, 10, 2, 20, 100)])

    trace = (Leaf & {"leaf_id": 100}).trace()

    # Root reached via Leaf→Left→Root (root_id=1) OR Leaf→Right→Root
    # (root_id2=2 reversed to root_id=2). Union = {1, 2}; Root 3 excluded.
    contributing = set(trace[Root].fetch("root_id"))
    assert contributing == {1, 2}


def test_trace_cross_schema_ancestor(schema_by_backend, connection_by_backend):
    """Ancestor in a DIFFERENT schema than the seed → load_all_upstream must
    discover the unloaded ancestor schema via reverse FK-schema lookup."""
    import time

    backend = connection_by_backend.adapter
    other_name = f"djtest_trace_other_{str(int(time.time() * 1000))[-8:]}"[:64]
    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(f"DROP DATABASE IF EXISTS {backend.quote_identifier(other_name)}")
        except Exception:
            pass
    other = dj.Schema(other_name, connection=connection_by_backend)

    try:

        @schema_by_backend
        class Upstream(dj.Manual):
            definition = """
            up_id : int32
            ---
            label : varchar(32)
            """

        @other
        class Downstream(dj.Manual):
            # cross-schema FK: Downstream lives in `other`, Upstream in schema_by_backend
            definition = """
            -> Upstream
            down_id : int32
            """

        Upstream.insert([(1, "a"), (2, "b")])
        Downstream.insert([(1, 10), (2, 20)])

        trace = (Downstream & {"up_id": 1, "down_id": 10}).trace()

        assert len(trace[Upstream]) == 1
        assert trace[Upstream].fetch1("up_id") == 1
        assert trace[Upstream].fetch1("label") == "a"
    finally:
        if connection_by_backend.is_connected:
            try:
                connection_by_backend.query(f"DROP DATABASE IF EXISTS {backend.quote_identifier(other_name)}")
            except Exception:
                pass


def test_trace_seed_with_no_ancestors(schema_by_backend):
    """Tracing from a table with no FK parents → trace contains only the seed."""

    @schema_by_backend
    class Standalone(dj.Manual):
        definition = """
        std_id : int32
        """

    Standalone.insert([(1,), (2,)])

    trace = (Standalone & {"std_id": 1}).trace()

    # Only the seed is in the trace
    assert len(trace[Standalone]) == 1
    counts = trace.counts()
    assert counts == {Standalone.full_table_name: 1}


def test_trace_includes_the_parts_of_an_ancestor_master(schema_by_backend):
    """A trace includes the parts of every master it reaches, and their ancestors (#1481).

    In the merge shape Parent -> Master.P -> Master -> Child, trace(Child & key)
    reaches Master, then the master's part rows by re-expansion, and the Parent
    rows those part rows reference. With part_integrity="enforce", the trace
    follows foreign keys only: it holds Master without its part rows and raises."""

    @schema_by_backend
    class Parent(dj.Manual):
        definition = """
        parent_id : int32
        """

    @schema_by_backend
    class Master(dj.Manual):
        definition = """
        master_id : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            -> Parent
            """

    @schema_by_backend
    class Child(dj.Manual):
        definition = """
        -> Master
        child_id : int32
        """

    Parent.insert([(5,)])
    Master.insert([(10,)])
    Master.P.insert([(10, 5)])
    Child.insert([(10, 1000)])

    trace = (Child & {"master_id": 10, "child_id": 1000}).trace()

    # The Master is a true ancestor — reachable and correctly restricted.
    assert len(trace[Master]) == 1
    assert trace[Master].fetch1("master_id") == 10

    # The master's part rows and the rows they reference are in the trace.
    assert trace[Master.P].fetch1("parent_id") == 5
    assert trace[Parent].fetch1("parent_id") == 5
    with pytest.raises(DataJointError, match="without all of their part rows"):
        (Child & {"master_id": 10, "child_id": 1000}).trace(part_integrity="enforce")
