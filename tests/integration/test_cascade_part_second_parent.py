"""
Integration tests for ``part_integrity="cascade"`` when part rows are reached
through more than one parent (#1785, #1767 item 2).

Every master row of every reached part row joins the cascade, with all of its
parts and their descendants and the master's own descendants. A master that
owns no reached part row stays. ``Diagram.cascade(...).counts()`` equals what
``delete()`` removes.
"""

import contextlib
import signal
import time

import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend, request):
    """Create a fresh schema per test (mirrors test_cascade_integrity.py)."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_csecond_{backend}_{test_id}"[:64]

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


@contextlib.contextmanager
def time_limit(seconds):
    """Fail the test instead of hanging when the planner does not terminate."""

    def handler(signum, frame):
        raise TimeoutError(f"did not finish within {seconds} s")

    previous = signal.signal(signal.SIGALRM, handler)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def _rows(tables):
    return {t.full_table_name: len(t()) for t in tables}


def delete_matches_counts(seed, tables):
    """Delete ``seed`` with part_integrity="cascade" and check that the preview
    counts equal the rows removed from every table (T7)."""
    with time_limit(60):
        counts = dj.Diagram.cascade(seed, part_integrity="cascade").counts()
        before = _rows(tables)
        seed.delete(prompt=False, part_integrity="cascade")
    after = _rows(tables)
    removed = {name: before[name] - after[name] for name in before}
    for name, n in removed.items():
        assert counts.get(name, 0) == n, f"{name}: counts() said {counts.get(name, 0)}, delete removed {n}"
    return counts


def test_part_reached_through_two_parent_tables(schema_by_backend):
    """T1: the reproduction in #1785. Part rows reached through Y keep their
    master on origin/master."""
    schema = schema_by_backend

    @schema
    class S(dj.Manual):
        definition = """
        s_id : int32
        """

    @schema
    class X(dj.Manual):
        definition = """
        -> S
        x_id : int32
        """

    @schema
    class Y(dj.Manual):
        definition = """
        y_id : int32
        ---
        -> [nullable] S
        """

    @schema
    class M(dj.Manual):
        definition = """
        m_id : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            p_id : int32
            ---
            -> X
            -> Y
            """

    S.insert([(1,), (2,)])
    X.insert([(1, 1), (2, 1)])
    Y.insert([(10, 1), (20, 2)])
    M.insert([(1,), (2,), (3,)])
    M.P.insert(
        [
            dict(m_id=1, p_id=1, s_id=1, x_id=1, y_id=20),  # reached through X
            dict(m_id=2, p_id=1, s_id=2, x_id=1, y_id=10),  # reached through Y
            dict(m_id=3, p_id=1, s_id=2, x_id=1, y_id=20),  # not reached
        ]
    )

    counts = delete_matches_counts(S & {"s_id": 1}, [S, X, Y, M, M.P])
    assert counts[M.full_table_name] == 2
    assert M.to_arrays("m_id").tolist() == [3]
    assert M.P.to_arrays("m_id").tolist() == [3]


def _declare_renamed_refs(schema, dependents):
    """S, X(-> S), and M with a part P that reaches S directly and through X,
    both by renamed, nullable references. With ``dependents``, also a part
    Q(-> M.P) and C(-> M), D(-> C)."""

    @schema
    class S(dj.Manual):
        definition = """
        s : int32
        """

    @schema
    class X(dj.Manual):
        definition = """
        -> S
        x : int32
        """

    if not dependents:

        @schema
        class M(dj.Manual):
            definition = """
            m : int32
            """

            class P(dj.Part):
                definition = """
                -> master
                pid : int32
                ---
                -> [nullable] S.proj(s1='s')
                -> [nullable] X.proj(s2='s')
                """

        return S, X, M

    @schema
    class M(dj.Manual):
        definition = """
        m : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            pid : int32
            ---
            -> [nullable] S.proj(s1='s')
            -> [nullable] X.proj(s2='s')
            """

        class Q(dj.Part):
            definition = """
            -> M.P
            q : int32
            """

    @schema
    class C(dj.Manual):
        definition = """
        -> M
        c : int32
        """

    @schema
    class D(dj.Manual):
        definition = """
        -> C
        d : int32
        """

    return S, X, M, C, D


def test_part_reached_through_two_renamed_references(schema_by_backend):
    """T2: P(m=1) is reached through S, P(m=2) through X; only master 3 remains."""
    S, X, M = _declare_renamed_refs(schema_by_backend, dependents=False)
    S.insert([(1,), (2,)])
    X.insert([(1, 1)])
    M.insert([(1,), (2,), (3,)])
    M.P.insert(
        [
            dict(m=1, pid=1, s1=1, s2=None, x=None),
            dict(m=2, pid=1, s1=None, s2=1, x=1),
            dict(m=3, pid=1, s1=2, s2=None, x=None),
        ]
    )

    counts = delete_matches_counts(S & {"s": 1}, [S, X, M, M.P])
    assert counts[M.full_table_name] == 2
    assert M.to_arrays("m").tolist() == [3]
    assert M.P.to_arrays("m").tolist() == [3]


def test_part_reached_through_two_references_to_one_table(schema_by_backend):
    """T3: the sketch in #1767 item 2. Both part rows reference Ext 1, one as
    src and one as dst; both masters are deleted."""

    @schema_by_backend
    class Ext(dj.Manual):
        definition = """
        ext_id : int32
        """

    @schema_by_backend
    class Master(dj.Manual):
        definition = """
        master_id : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            -> Ext.proj(src='ext_id')
            -> Ext.proj(dst='ext_id')
            """

    Ext.insert([(1,), (2,)])
    Master.insert([(1,), (2,)])
    Master.P.insert([dict(master_id=1, src=1, dst=2), dict(master_id=2, src=2, dst=1)])

    counts = delete_matches_counts(Ext & {"ext_id": 1}, [Ext, Master, Master.P])
    assert counts[Master.full_table_name] == 2
    assert len(Master()) == 0
    assert len(Master.P()) == 0
    assert Ext.to_arrays("ext_id").tolist() == [2]


def test_part_with_renamed_master_reference(schema_by_backend):
    """T4 (F1): the part references its master as ``master.proj(a2='a')``.
    Part rows lift to master rows through the reference's attribute map, not
    through shared attribute names: master (2, 1) shares b with a deleted
    master but owns no reached part row, so it stays."""
    schema = schema_by_backend

    @schema
    class S(dj.Manual):
        definition = """
        s : int32
        """

    @schema
    class X(dj.Manual):
        definition = """
        -> S
        x : int32
        """

    @schema
    class M(dj.Manual):
        definition = """
        a : int32
        b : int32
        """

        class P(dj.Part):
            definition = """
            -> master.proj(a2='a')
            pid : int32
            ---
            -> [nullable] S.proj(s1='s')
            -> [nullable] X.proj(s2='s')
            """

    S.insert([(1,), (2,)])
    X.insert([(1, 1)])
    M.insert([(1, 1), (2, 1), (3, 2)])
    M.P.insert(
        [
            dict(a2=1, b=1, pid=1, s1=1, s2=None, x=None),  # reached through S
            dict(a2=2, b=1, pid=1, s1=2, s2=None, x=None),  # not reached
            dict(a2=3, b=2, pid=1, s1=None, s2=1, x=1),  # reached through X
        ]
    )

    counts = delete_matches_counts(S & {"s": 1}, [S, X, M, M.P])
    assert counts[M.full_table_name] == 2
    assert [tuple(r) for r in zip(*M.to_arrays("a", "b"))] == [(2, 1)]
    assert M.P.to_arrays("a2").tolist() == [2]


def test_float_master_key_terminates(schema_by_backend):
    """T5 (F2): a float master key. The planner terminates and either deletes
    master 0.1 with its part or raises before deleting anything."""

    @schema_by_backend
    class S(dj.Manual):
        definition = """
        s : int32
        """

    @schema_by_backend
    class M(dj.Manual):
        definition = """
        mf : float32
        """

        class P(dj.Part):
            definition = """
            -> master
            -> S
            """

    S.insert([(1,), (2,)])
    M.insert([(0.1,), (0.2,)])
    M.P.insert([(0.1, 1), (0.2, 2)])

    seed = S & {"s": 1}
    try:
        with time_limit(60):
            counts = dj.Diagram.cascade(seed, part_integrity="cascade").counts()
            seed.delete(prompt=False, part_integrity="cascade")
    except DataJointError as error:
        assert M.full_table_name in str(error)
        assert len(S()) == 2 and len(M()) == 2 and len(M.P()) == 2, "nothing may be deleted"
    else:
        assert counts[M.full_table_name] == 1
        assert S.to_arrays("s").tolist() == [2]
        assert len(M()) == 1 and len(M.P()) == 1
        assert M.P.to_arrays("s").tolist() == [2]


def test_master_grows_after_its_out_edges_propagated(schema_by_backend):
    """T6 (F3): part P(2, 2) is reached by no path but its master is. All of
    master 2's parts, their Q rows, and its C and D rows are deleted."""
    S, X, M, C, D = _declare_renamed_refs(schema_by_backend, dependents=True)
    S.insert([(1,), (2,)])
    X.insert([(1, 1)])
    M.insert([(1,), (2,), (3,)])
    M.P.insert(
        [
            dict(m=1, pid=1, s1=1, s2=None, x=None),  # reached through S
            dict(m=2, pid=1, s1=None, s2=1, x=1),  # reached through X
            dict(m=2, pid=2, s1=2, s2=None, x=None),  # not reached; its master is
            dict(m=3, pid=1, s1=2, s2=None, x=None),  # not reached
        ]
    )
    M.Q.insert([dict(m=m, pid=pid, q=0) for m, pid in zip(*M.P.to_arrays("m", "pid"))])
    C.insert([(m, 0) for m in (1, 2, 3)])
    D.insert([(m, 0, 0) for m in (1, 2, 3)])

    counts = delete_matches_counts(S & {"s": 1}, [S, X, M, M.P, M.Q, C, D])
    assert counts[M.full_table_name] == 2
    assert counts[M.P.full_table_name] == 3
    assert counts[M.Q.full_table_name] == 3
    assert counts[C.full_table_name] == 2
    assert counts[D.full_table_name] == 2
    for table in (M, M.P, M.Q, C, D):
        assert table.to_arrays("m").tolist() == [3], table.full_table_name


def test_master_without_reached_part_stays(schema_by_backend):
    """T8: a master that owns no reached part row is not added (#1591)."""

    @schema_by_backend
    class Ext(dj.Manual):
        definition = """
        ext_id : int32
        """

    @schema_by_backend
    class Master(dj.Manual):
        definition = """
        master_id : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            -> Ext
            """

    Ext.insert([(1,), (2,)])
    Master.insert([(1,), (2,)])
    Master.P.insert([(1, 1), (2, 2)])

    counts = delete_matches_counts(Ext & {"ext_id": 1}, [Ext, Master, Master.P])
    assert counts[Master.full_table_name] == 1
    assert Master.to_arrays("master_id").tolist() == [2]
    assert Master.P.to_arrays("master_id").tolist() == [2]
