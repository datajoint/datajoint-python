"""
Integration tests for ``part_integrity="cascade"`` when part rows are reached
through more than one parent (#1785, #1767 item 2).

Every master row of every reached part row joins the cascade, with all of its
parts and their descendants and the master's own descendants. A master that
owns no reached part row stays. ``Diagram.cascade(...).counts()`` equals what
``delete()`` removes.
"""

import threading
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


def within(seconds, function, *args, **kwargs):
    """Run ``function`` and return its result, failing the test instead of
    hanging when it does not finish within ``seconds`` (for example, a planner
    that does not terminate). A worker thread with a join timeout works on
    every platform, Windows included, where SIGALRM does not exist."""
    outcome = {}

    def run():
        try:
            outcome["result"] = function(*args, **kwargs)
        except BaseException as error:  # re-raised in the test's thread
            outcome["error"] = error

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout=seconds)
    if worker.is_alive():
        pytest.fail(f"did not finish within {seconds} s")
    if "error" in outcome:
        raise outcome["error"]
    return outcome["result"]


def _rows(tables):
    return {t.full_table_name: len(t()) for t in tables}


def delete_matches_counts(seed, tables):
    """Delete ``seed`` with part_integrity="cascade" and check that the preview
    counts equal the rows removed from every table (T7)."""
    counts = within(60, lambda: dj.Diagram.cascade(seed, part_integrity="cascade").counts())
    before = _rows(tables)
    within(60, seed.delete, prompt=False, part_integrity="cascade")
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
    class S(dj.Entry):
        definition = """
        s_id : int32
        """

    @schema
    class X(dj.Entry):
        definition = """
        -> S
        x_id : int32
        """

    @schema
    class Y(dj.Entry):
        definition = """
        y_id : int32
        ---
        -> [nullable] S
        """

    @schema
    class M(dj.Entry):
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
    class S(dj.Entry):
        definition = """
        s : int32
        """

    @schema
    class X(dj.Entry):
        definition = """
        -> S
        x : int32
        """

    if not dependents:

        @schema
        class M(dj.Entry):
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
    class M(dj.Entry):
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
    class C(dj.Entry):
        definition = """
        -> M
        c : int32
        """

    @schema
    class D(dj.Entry):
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
    class Ext(dj.Entry):
        definition = """
        ext_id : int32
        """

    @schema_by_backend
    class Master(dj.Entry):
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
    class S(dj.Entry):
        definition = """
        s : int32
        """

    @schema
    class X(dj.Entry):
        definition = """
        -> S
        x : int32
        """

    @schema
    class M(dj.Entry):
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
    class S(dj.Entry):
        definition = """
        s : int32
        """

    @schema_by_backend
    class M(dj.Entry):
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
        counts = within(60, lambda: dj.Diagram.cascade(seed, part_integrity="cascade").counts())
        within(60, seed.delete, prompt=False, part_integrity="cascade")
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
    class Ext(dj.Entry):
        definition = """
        ext_id : int32
        """

    @schema_by_backend
    class Master(dj.Entry):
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


def _declare_string_master(schema):
    """S, and M with a string primary key and a part P(-> master, -> S)."""

    @schema
    class S(dj.Entry):
        definition = """
        s : int32
        """

    @schema
    class M(dj.Entry):
        definition = """
        name : varchar(16)
        """

        class P(dj.Part):
            definition = """
            -> master
            -> S
            """

    return S, M


def test_master_string_keys_with_sql_special_characters(schema_by_backend):
    """R1: master keys with %, a quote, and an underscore are selected by
    their literal values, each escaped once."""
    S, M = _declare_string_master(schema_by_backend)
    reached = ["a%b", "a%%b", "o'q", "u_v", "100%"]
    kept = ["aXb", "a_b", "a%c", "o''q", "uXv"]
    S.insert([(1,), (2,)])
    M.insert([(name,) for name in reached + kept])
    M.P.insert([(name, 1) for name in reached] + [(name, 2) for name in kept])

    counts = delete_matches_counts(S & {"s": 1}, [S, M, M.P])
    assert counts[M.full_table_name] == len(reached)
    assert sorted(M.to_arrays("name").tolist()) == sorted(kept)
    assert sorted(M.P.to_arrays("name").tolist()) == sorted(kept)


def test_master_key_with_backslash(schema_by_backend):
    """R2: a master key containing a backslash selects its row when sent back."""
    S, M = _declare_string_master(schema_by_backend)
    S.insert([(1,), (2,)])
    M.insert([("a\\b",), ("c",)])
    M.P.insert([("a\\b", 1), ("c", 2)])

    delete_matches_counts(S & {"s": 1}, [S, M, M.P])
    assert M.to_arrays("name").tolist() == ["c"]


def test_master_key_that_does_not_round_trip_is_refused(schema_by_backend):
    """R2: a float32 key such as 0.1 selects no row when sent back. The
    cascade is refused before anything is deleted."""

    @schema_by_backend
    class S(dj.Entry):
        definition = """
        s : int32
        """

    @schema_by_backend
    class M(dj.Entry):
        definition = """
        x : float32
        """

        class P(dj.Part):
            definition = """
            -> master
            -> S
            """

    S.insert1((1,))
    M.insert1((0.1,))
    M.P.insert1((0.1, 1))

    seed = S & {"s": 1}
    tables = [S, M, M.P]
    before = _rows(tables)
    with pytest.raises(DataJointError) as error:
        within(60, lambda: dj.Diagram.cascade(seed, part_integrity="cascade"))
    message = str(error.value)
    assert M.full_table_name in message
    assert "match no row" in message and "Nothing was deleted" in message
    with pytest.raises(DataJointError):
        within(60, seed.delete, prompt=False, part_integrity="cascade")
    assert _rows(tables) == before, "nothing may be deleted"


def test_bulk_planning_sends_each_master_key_at_most_once(schema_by_backend):
    """R3: N masters each own one part row reached from Ext. Planning sends
    each of the N master keys back to the database at most once, to check
    that it selects its row, not inside every part-to-master lift of every
    round or in the final assertion."""
    schema = schema_by_backend
    n = 3000
    base = 7_000_000  # distinctive key values, to find them in the SQL text

    @schema
    class Ext(dj.Entry):
        definition = """
        e : int32
        """

    @schema
    class M(dj.Entry):
        definition = """
        m : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            -> Ext
            """

    @schema
    class C(dj.Entry):
        definition = """
        -> M
        c : int32
        """

    Ext.insert([{"e": 1}, {"e": 2}])
    M.insert([{"m": base + i} for i in range(n + 1)])
    M.P.insert([{"m": base + i, "e": 1} for i in range(n)] + [{"m": base + n, "e": 2}])
    C.insert([{"m": base + i, "c": 0} for i in range(n + 1)])

    connection = schema.connection
    issued = []
    query = connection.query

    def recording_query(sql, *args, **kwargs):
        issued.append(sql)
        return query(sql, *args, **kwargs)

    connection.query = recording_query
    try:
        diagram = within(120, dj.Diagram.cascade, Ext & {"e": 1}, part_integrity="cascade")
    finally:
        del connection.query  # back to the class's method
    probe = str(base + n // 2)
    copies = sum(sql.count(probe) for sql in issued)
    assert copies <= 1, f"planning sent master key {probe} {copies} times in {len(issued)} queries"
    data_queries = [sql for sql in issued if M.full_table_name in sql or M.P.full_table_name in sql]
    assert len(data_queries) <= 8, f"planning issued {len(data_queries)} queries on M and M.P"
    counts = diagram.counts()
    assert counts[M.full_table_name] == n
    assert counts[C.full_table_name] == n


def test_part_without_master_reference(schema_by_backend):
    """R4: a part that does not reference its master is not lifted. Its
    reached rows are deleted and the master is untouched, as before #1785."""

    @schema_by_backend
    class Ext(dj.Entry):
        definition = """
        e : int32
        """

    @schema_by_backend
    class M(dj.Entry):
        definition = """
        m : int32
        """

        class P(dj.Part):
            definition = """
            -> Ext
            pid : int32
            """

    Ext.insert([(1,), (2,)])
    M.insert([(1,), (2,)])
    M.P.insert([(1, 1), (1, 2), (2, 1)])

    counts = delete_matches_counts(Ext & {"e": 1}, [Ext, M, M.P])
    assert M.full_table_name not in counts
    assert sorted(int(m) for m in M.to_arrays("m")) == [1, 2]
    assert M.P.to_arrays("e").tolist() == [2]


def test_enforce_counts_masters_through_renamed_reference(schema_by_backend):
    """R5: the enforce error counts the master rows that own the orphaned
    part rows through the part's renamed reference to its master, not by the
    attribute names the two tables share (here only b)."""
    schema = schema_by_backend

    @schema
    class S(dj.Entry):
        definition = """
        s : int32
        """

    @schema
    class M(dj.Entry):
        definition = """
        a : int32
        b : int32
        """

        class P(dj.Part):
            definition = """
            -> master.proj(a2='a')
            -> S
            """

    S.insert([(1,), (2,)])
    M.insert([(1, 1), (2, 1), (3, 1)])
    M.P.insert([dict(a2=1, b=1, s=1), dict(a2=2, b=1, s=2), dict(a2=3, b=1, s=2)])

    with pytest.raises(DataJointError, match=r"1 master row\(s\) would be kept"):
        (S & {"s": 1}).delete(prompt=False)
    assert len(S()) == 2 and len(M()) == 3 and len(M.P()) == 3


def test_final_assertion_reports_planning_failure(schema_by_backend, monkeypatch):
    """G2: in cascade mode, the final assertion fires only on a planning
    failure, and says so. Simulated by a planner that never lifts."""
    schema = schema_by_backend

    @schema
    class S(dj.Entry):
        definition = """
        s : int32
        """

    @schema
    class M(dj.Entry):
        definition = """
        m : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            -> S
            """

    S.insert([(1,), (2,)])
    M.insert([(1,), (2,)])
    M.P.insert([(1, 1), (2, 2)])
    monkeypatch.setattr(dj.Diagram, "_lift_parts_to_masters", lambda self, master_seeds: False)

    with pytest.raises(DataJointError, match="internal planning failure") as error:
        (S & {"s": 1}).delete(prompt=False, part_integrity="cascade")
    assert "nothing was deleted" in str(error.value) and "report" in str(error.value)
    assert len(S()) == 2 and len(M()) == 2 and len(M.P()) == 2


def _run_master_chain(schema, M, parts, n):
    """Master 1 owns a part row of every part; master i owns part rows that
    reference master i - 1 (i = 2..n); masters n + 1..n + 3 own unlinked part
    rows. Deleting master 1 deletes masters 1..n, one link per round."""

    @schema
    class C(dj.Entry):
        definition = """
        -> M
        c : int32
        """

    total = n + 3
    M.insert({"m": i} for i in range(1, total + 1))
    C.insert({"m": i, "c": 0} for i in range(1, total + 1))
    for P in parts:
        P.insert([{"m": 1, "pid": 0}])
        P.insert({"m": i, "pid": 0, "nxt": i - 1} for i in range(2, n + 1))
        P.insert({"m": i, "pid": 0} for i in range(n + 1, total + 1))
    counts = delete_matches_counts(M & {"m": 1}, [M, C, *parts])
    assert counts[M.full_table_name] == n
    assert counts[C.full_table_name] == n
    for table in (M, C, *parts):
        assert sorted(int(m) for m in table.to_arrays("m")) == list(range(n + 1, total + 1)), table.full_table_name


def test_chain_of_masters_through_one_part(schema_by_backend):
    """G1: a part that references another master row of its own master table
    links eight masters in a chain; all eight are deleted."""
    schema = schema_by_backend

    @schema
    class M(dj.Entry):
        definition = """
        m : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            pid : int32
            ---
            -> [nullable] M.proj(nxt='m')
            """

    _run_master_chain(schema, M, [M.P], 8)


def test_chain_of_masters_through_three_parts(schema_by_backend):
    """G1: three parts P, Q, R each link six masters in the same chain."""
    schema = schema_by_backend

    @schema
    class M(dj.Entry):
        definition = """
        m : int32
        """

        class P(dj.Part):
            definition = """
            -> master
            pid : int32
            ---
            -> [nullable] M.proj(nxt='m')
            """

        class Q(dj.Part):
            definition = """
            -> master
            pid : int32
            ---
            -> [nullable] M.proj(nxt='m')
            """

        class R(dj.Part):
            definition = """
            -> master
            pid : int32
            ---
            -> [nullable] M.proj(nxt='m')
            """

    _run_master_chain(schema, M, [M.P, M.Q, M.R], 6)
