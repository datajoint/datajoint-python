"""
Integration tests for ``part_integrity="cascade"`` when part rows are reached
through more than one parent (#1785, #1767 item 2), and for the size of the
restrictions a cascade builds (#1787).

Every master row of every reached part row joins the cascade, with all of its
parts and their descendants and the master's own descendants. A master that
has no reached part row stays. The preview's ``counts()`` equals what
``delete()`` removes.
"""

import threading
import time

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, on each backend."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_csecond_{backend}_{test_id}"[:64]
    quoted = connection_by_backend.adapter.quote_identifier(schema_name)
    connection_by_backend.query(f"DROP DATABASE IF EXISTS {quoted}")
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.is_connected:
        connection_by_backend.query(f"DROP DATABASE IF EXISTS {quoted}")


def within(seconds, function, *args, **kwargs):
    """Run ``function`` and return its result, failing the test instead of hanging past ``seconds``."""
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
    """Delete ``seed`` and check that the preview counts equal the rows removed from every table."""
    counts = within(60, lambda: seed.cascade().counts())
    before = _rows(tables)
    within(60, seed.delete, prompt=False)
    after = _rows(tables)
    for name in before:
        assert counts.get(name, 0) == before[name] - after[name], f"{name}: counts() and delete() disagree"
    return counts


def test_part_reached_through_two_parent_tables(schema_by_backend):
    """The reproduction in #1785: part rows reached through Y bring their master too."""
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

    S.insert([{"s_id": 1}, {"s_id": 2}])
    X.insert([{"s_id": 1, "x_id": 1}, {"s_id": 2, "x_id": 1}])
    Y.insert([{"y_id": 10, "s_id": 1}, {"y_id": 20, "s_id": 2}])
    M.insert([{"m_id": 1}, {"m_id": 2}, {"m_id": 3}])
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
    """S, X(-> S), and M with a part P that reaches S directly and through X, by renamed nullable references."""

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

    if not dependents:
        return S, X, M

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
    """P(m=1) is reached through S, P(m=2) through X; only master 3 remains."""
    S, X, M = _declare_renamed_refs(schema_by_backend, dependents=False)
    S.insert([{"s": 1}, {"s": 2}])
    X.insert([{"s": 1, "x": 1}])
    M.insert([{"m": 1}, {"m": 2}, {"m": 3}])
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
    """The sketch in #1767 item 2: both part rows reference Ext 1, one as src and one as dst."""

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

    Ext.insert([{"ext_id": 1}, {"ext_id": 2}])
    Master.insert([{"master_id": 1}, {"master_id": 2}])
    Master.P.insert([dict(master_id=1, src=1, dst=2), dict(master_id=2, src=2, dst=1)])

    counts = delete_matches_counts(Ext & {"ext_id": 1}, [Ext, Master, Master.P])
    assert counts[Master.full_table_name] == 2
    assert len(Master()) == 0
    assert len(Master.P()) == 0
    assert Ext.to_arrays("ext_id").tolist() == [2]


def test_part_with_renamed_master_reference(schema_by_backend):
    """
    The part references its master as ``master.proj(a2='a')``.

    Part rows lift to master rows through the reference's attribute map, not
    through shared attribute names: master (2, 1) shares b with a deleted
    master but has no reached part row, so it stays.
    """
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

    S.insert([{"s": 1}, {"s": 2}])
    X.insert([{"s": 1, "x": 1}])
    M.insert([{"a": 1, "b": 1}, {"a": 2, "b": 1}, {"a": 3, "b": 2}])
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


def test_float_master_key(schema_by_backend):
    """A float master key: the master's keys stay on the server, so master 0.1 is deleted with its part."""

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

    S.insert([{"s": 1}, {"s": 2}])
    M.insert([{"mf": 0.1}, {"mf": 0.2}])
    M.P.insert([{"mf": 0.1, "s": 1}, {"mf": 0.2, "s": 2}])

    counts = delete_matches_counts(S & {"s": 1}, [S, M, M.P])
    assert counts[M.full_table_name] == 1
    assert S.to_arrays("s").tolist() == [2]
    assert len(M()) == 1 and M.P.to_arrays("s").tolist() == [2]


def test_master_grows_after_its_children_are_reached(schema_by_backend):
    """Part P(2, 2) is reached by no path but its master is: all of master 2's parts, Q rows, C and D rows go."""
    S, X, M, C, D = _declare_renamed_refs(schema_by_backend, dependents=True)
    S.insert([{"s": 1}, {"s": 2}])
    X.insert([{"s": 1, "x": 1}])
    M.insert([{"m": 1}, {"m": 2}, {"m": 3}])
    M.P.insert(
        [
            dict(m=1, pid=1, s1=1, s2=None, x=None),  # reached through S
            dict(m=2, pid=1, s1=None, s2=1, x=1),  # reached through X
            dict(m=2, pid=2, s1=2, s2=None, x=None),  # not reached; its master is
            dict(m=3, pid=1, s1=2, s2=None, x=None),  # not reached
        ]
    )
    M.Q.insert([dict(m=m, pid=pid, q=0) for m, pid in zip(*M.P.to_arrays("m", "pid"))])
    C.insert([{"m": m, "c": 0} for m in (1, 2, 3)])
    D.insert([{"m": m, "c": 0, "d": 0} for m in (1, 2, 3)])

    counts = delete_matches_counts(S & {"s": 1}, [S, X, M, M.P, M.Q, C, D])
    assert counts[M.full_table_name] == 2
    assert counts[M.P.full_table_name] == 3
    assert counts[M.Q.full_table_name] == 3
    assert counts[C.full_table_name] == 2
    assert counts[D.full_table_name] == 2
    for table in (M, M.P, M.Q, C, D):
        assert table.to_arrays("m").tolist() == [3], table.full_table_name


def test_master_without_reached_part_stays(schema_by_backend):
    """A master that has no reached part row is not added (#1591)."""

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

    Ext.insert([{"ext_id": 1}, {"ext_id": 2}])
    Master.insert([{"master_id": 1}, {"master_id": 2}])
    Master.P.insert([{"master_id": 1, "ext_id": 1}, {"master_id": 2, "ext_id": 2}])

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
    """Master keys with %, a quote, an underscore and a backslash are selected by their values on both backends."""
    S, M = _declare_string_master(schema_by_backend)
    reached = ["a%b", "a%%b", "o'q", "u_v", "100%", "a\\b"]
    kept = ["aXb", "a_b", "a%c", "o''q", "uXv", "c"]
    S.insert([{"s": 1}, {"s": 2}])
    M.insert([{"name": name} for name in reached + kept])
    M.P.insert([{"name": name, "s": 1} for name in reached] + [{"name": name, "s": 2} for name in kept])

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


def test_building_the_cascade_reads_no_master_keys(schema_by_backend):
    """Building a cascade reads no rows of the lifted master: its keys are read only by the delete, on the server."""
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
        cascade = within(120, (Ext & {"e": 1}).cascade)
        counts = cascade.counts()
        deleted = within(120, cascade.delete, prompt=False)
    finally:
        del connection.query  # back to the class's method
    probe = str(base + n // 2)
    assert not any(probe in sql for sql in issued), "a master key was sent to the server"
    assert counts[M.full_table_name] == n and counts[C.full_table_name] == n
    assert deleted == counts
    assert M.to_arrays("m").tolist() == [base + n]


def test_enforce_counts_masters_through_renamed_reference(schema_by_backend):
    """The enforce error counts the masters of the split part rows through the part's renamed reference."""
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

    S.insert([{"s": 1}, {"s": 2}])
    M.insert([{"a": 1, "b": 1}, {"a": 2, "b": 1}, {"a": 3, "b": 1}])
    M.P.insert([dict(a2=1, b=1, s=1), dict(a2=2, b=1, s=2), dict(a2=3, b=1, s=2)])

    with pytest.raises(dj.DataJointError, match=r"1 master row\(s\) would be kept"):
        (S & {"s": 1}).delete(prompt=False, part_integrity="enforce")
    assert len(S()) == 2 and len(M()) == 3 and len(M.P()) == 3


def test_many_lifted_masters_finish(schema_by_backend):
    """
    #1787: a cascade that lifts about 15,000 master rows counts and deletes in time on both backends.

    The lifted masters are a subquery while the cascade is read, and a key list
    sent in batches during the delete.
    """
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
        ---
        k : varchar(16)
        """

        class P(dj.Part):
            definition = """
            -> master
            p : int32
            ---
            -> S
            """

    n = 25_000
    S.insert([{"s": s} for s in range(10)])
    M.insert([{"m": m, "k": "x"} for m in range(n)])
    M.P.insert([{"m": m, "p": p, "s": (m + 3 * p) % 10} for m in range(n) for p in range(2)])

    seed = S & "s < 5"
    counts = within(120, lambda: seed.cascade().counts())
    assert 14_000 < counts[M.full_table_name] < n
    before = _rows([S, M, M.P])
    deleted = within(120, seed.cascade().delete, prompt=False)
    after = _rows([S, M, M.P])
    assert deleted == counts
    for name in before:
        assert counts[name] == before[name] - after[name]
