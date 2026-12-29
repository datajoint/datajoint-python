import datetime
import random
import string

import numpy as np
import pandas
import pytest

import datajoint as dj
from datajoint.errors import DataJointError

from tests.schema import Child, Ephys, Experiment, Parent, SessionA, SessionDateA, SessionStatusA, SubjectA, TTest3, Trial
from tests.schema_simple import (
    F,
    IJ,
    JI,
    L,
    A,
    B,
    D,
    E,
    DataA,
    DataB,
    KeyPK,
    OutfitLaunch,
    ReservedWord,
    SelectPK,
    TTestUpdate,
)


@pytest.fixture
def schema_simp_pop(schema_simp):
    """
    Schema simple with data populated.
    """
    og_a_contents = A.contents.copy()
    og_l_contents = L.contents.copy()
    B.populate()
    D.populate()
    E.populate()
    yield schema_simp
    A.contents = og_a_contents
    L.contents = og_l_contents


@pytest.fixture
def schema_any_pop(schema_any):
    """
    Schema any with data populated.
    """
    Experiment.populate()
    yield schema_any


def test_populate(schema_simp_pop):
    assert not B().progress(display=False)[0], "B incompletely populated"
    assert not D().progress(display=False)[0], "D incompletely populated"
    assert not E().progress(display=False)[0], "E incompletely populated"

    assert len(B()) == 40, "B populated incorrectly"
    assert len(B.C()) > 0, "C populated incorrectly"
    assert len(D()) == 40, "D populated incorrectly"
    assert len(E()) == len(B()) * len(D()) / len(A()), "E populated incorrectly"
    assert len(E.F()) > 0, "F populated incorrectly"


def test_free_relation(schema_simp_pop):
    b = B()
    free = dj.FreeTable(b.connection, b.full_table_name)
    assert repr(free).startswith("FreeTable") and b.full_table_name in repr(free)
    r = "n>5"
    assert (B() & r).make_sql() == (free & r).make_sql()


def test_rename(schema_simp_pop):
    # test renaming
    x = B().proj(i="id_a") & "i in (1,2,3,4)"
    lenx = len(x)
    assert len(x) == len(B() & "id_a in (1,2,3,4)"), "incorrect restriction of renamed attributes"
    assert len(x & "id_b in (1,2)") == len(
        B() & "id_b in (1,2) and id_a in (1,2,3,4)"
    ), "incorrect restriction of renamed restriction"
    assert len(x) == lenx, "restriction modified original"
    y = x.proj(j="i")
    assert len(y) == len(B() & "id_a in (1,2,3,4)"), "incorrect projection of restriction"
    z = y & "j in (3, 4, 5, 6)"
    assert len(z) == len(B() & "id_a in (3,4)"), "incorrect nested subqueries"


def test_rename_order(schema_simp_pop):
    """
    Renaming projection should not change the order of the primary key attributes.
    See issues #483 and #516.
    """
    pk1 = D.primary_key
    pk2 = D.proj(a="id_a").primary_key
    assert ["a" if i == "id_a" else i for i in pk1] == pk2


def test_join(schema_simp_pop):
    # Test cartesian product
    x = A()
    y = L()
    rel = x * y
    assert len(rel) == len(x) * len(y), "incorrect join"
    assert set(x.heading.names).union(y.heading.names) == set(rel.heading.names), "incorrect join heading"
    assert set(x.primary_key).union(y.primary_key) == set(rel.primary_key), "incorrect join primary_key"

    # Test cartesian product of restricted relations
    x = A() & "cond_in_a=1"
    y = L() & "cond_in_l=1"
    rel = x * y
    assert len(rel) == len(x) * len(y), "incorrect join"
    assert set(x.heading.names).union(y.heading.names) == set(rel.heading.names), "incorrect join heading"
    assert set(x.primary_key).union(y.primary_key) == set(rel.primary_key), "incorrect join primary_key"

    # Test join with common attributes
    cond = A() & "cond_in_a=1"
    x = B() & cond
    y = D()
    rel = x * y
    assert len(rel) >= len(x) and len(rel) >= len(y), "incorrect join"
    assert not rel - cond, "incorrect join, restriction, or anti-restriction"
    assert set(x.heading.names).union(y.heading.names) == set(rel.heading.names), "incorrect join heading"
    assert set(x.primary_key).union(y.primary_key) == set(rel.primary_key), "incorrect join primary_key"

    # test renamed join
    x = B().proj(i="id_a")  # rename the common attribute to achieve full cartesian product
    y = D()
    rel = x * y
    assert len(rel) == len(x) * len(y), "incorrect join"
    assert set(x.heading.names).union(y.heading.names) == set(rel.heading.names), "incorrect join heading"
    assert set(x.primary_key).union(y.primary_key) == set(rel.primary_key), "incorrect join primary_key"
    x = B().proj(a="id_a")
    y = D()
    rel = x * y
    assert len(rel) == len(x) * len(y), "incorrect join"
    assert set(x.heading.names).union(y.heading.names) == set(rel.heading.names), "incorrect join heading"
    assert set(x.primary_key).union(y.primary_key) == set(rel.primary_key), "incorrect join primary_key"

    # test pairing
    # Approach 1: join then restrict
    x = A.proj(a1="id_a", c1="cond_in_a")
    y = A.proj(a2="id_a", c2="cond_in_a")
    rel = x * y & "c1=0" & "c2=1"
    lenx = len(x & "c1=0")
    leny = len(y & "c2=1")
    assert lenx + leny == len(A()), "incorrect restriction"
    assert len(rel) == len(x & "c1=0") * len(y & "c2=1"), "incorrect pairing"
    # Approach 2: restrict then join
    x = (A & "cond_in_a=0").proj(a1="id_a")
    y = (A & "cond_in_a=1").proj(a2="id_a")
    assert len(rel) == len(x * y)


def test_issue_376(schema_any_pop):
    tab = TTest3()
    tab.delete_quick()
    tab.insert(((1, "%%%"), (2, "one%"), (3, "one")))
    assert len(tab & 'value="%%%"') == 1
    assert len(tab & {"value": "%%%"}) == 1
    assert len(tab & 'value like "o%"') == 2
    assert len(tab & 'value like "o%%"') == 2


def test_issue_463(schema_simp_pop):
    assert ((A & B) * B).to_arrays().size == len(A * B)


def test_project(schema_simp_pop):
    x = A().proj(a="id_a")  # rename
    assert x.heading.names == ["a"], "renaming does not work"
    x = A().proj(a="(id_a)")  # extend
    assert set(x.heading.names) == set(("id_a", "a")), "extend does not work"

    # projection after restriction
    cond = L() & "cond_in_l"
    assert len(D() & cond) + len(D() - cond) == len(D()), "restriction and its complement do not partition D"
    assert len((D() & cond).proj()) == len((D() & cond)), "projection failed: altered its arguments cardinality"


@pytest.mark.parametrize("value", ["nonexistent", "(nonexistent)"])
def test_project_missing_source_attribute(schema_simp_pop, value):
    with pytest.raises(DataJointError, match="Attribute `nonexistent` not found"):
        A().proj(c=value)


def test_rename_non_dj_attribute(connection_test, schema_simp_pop, schema_any_pop, prefix):
    schema = prefix + "_test1"
    connection_test.query(f"CREATE TABLE {schema}.test_table (oldID int PRIMARY KEY)").fetchall()
    mySchema = dj.VirtualModule(schema, schema, connection=connection_test)
    assert (
        "oldID" not in mySchema.TestTable.proj(new_name="oldID").heading.attributes.keys()
    ), "Failed to rename attribute correctly"
    connection_test.query(f"DROP TABLE {schema}.test_table")


def test_union(schema_simp_pop):
    x = set(zip(*IJ.to_arrays("i", "j")))
    y = set(zip(*JI.to_arrays("i", "j")))
    # IJ and JI have attributes i,j from different origins, so use semantic_check=False
    assert len(x) > 0 and len(y) > 0 and len(IJ().join(JI(), semantic_check=False)) < len(x)
    # for the same reason the union warns, and returns its result
    with pytest.warns(FutureWarning, match="do not share a lineage"):
        union = IJ + JI
    z = set(zip(*union.to_arrays("i", "j")))
    assert x.union(y) == z
    assert len(union) == len(z)


def test_outer_union_fail_1(schema_simp_pop):
    """Union of two tables with different primary keys raises an error."""
    with pytest.raises(dj.DataJointError):
        A() + B()


def test_outer_union_fail_2(schema_any_pop):
    """Union of two tables with different primary keys raises an error."""
    t = Trial + Ephys
    t.to_arrays()
    assert set(t.heading.names) == set(Trial.heading.names) | set(Ephys.heading.names)
    len(t)


def test_preview(schema_simp_pop):
    with dj.config.override(display__limit=7):
        x = A().proj(a="id_a")
        s = x.preview()
        assert len(s.split("\n")) == len(x) + 2


def test_heading_repr(schema_simp_pop):
    x = A * D
    s = repr(x.heading)
    assert len(list(1 for g in s.split("\n") if g.strip() and not g.strip().startswith(("-", "#")))) == len(
        x.heading.attributes
    )


def test_aggregate(schema_simp_pop):
    # With exclude_nonmatching=True, only rows with matches are kept (INNER JOIN)
    x = B().aggregate(B.C(), exclude_nonmatching=True)
    assert len(x) == len(B() & B.C())

    # Default behavior now keeps all rows (LEFT JOIN)
    x = B().aggregate(B.C())
    assert len(x) == len(B())  # test LEFT join

    assert len((x & "id_b=0").to_arrays()) == len(B() & "id_b=0")  # test restricted aggregation

    x = B().aggregate(
        B.C(),
        "n",
        count="count(id_c)",
        mean="avg(value)",
        max="max(value)",
    )
    assert len(x) == len(B())
    y = x & "mean>0"  # restricted aggregation
    assert len(y) > 0
    assert all(y.to_arrays("mean") > 0)
    for n, count, mean, max_, key in zip(*x.to_arrays("n", "count", "mean", "max"), x.keys()):
        assert n == count, "aggregation failed (count)"
        values = (B.C() & key).to_arrays("value")
        assert bool(len(values)) == bool(n), "aggregation failed (restriction)"
        if n:
            assert np.isclose(mean, values.mean(), rtol=1e-4, atol=1e-5), "aggregation failed (mean)"
            assert np.isclose(max_, values.max(), rtol=1e-4, atol=1e-5), "aggregation failed (max)"


def test_aggr(schema_simp_pop):
    # With exclude_nonmatching=True, only rows with matches are kept (INNER JOIN)
    x = B.aggr(B.C, exclude_nonmatching=True)
    l1 = len(x)
    l2 = len(B & B.C)
    assert l1 == l2

    # Default behavior now keeps all rows (LEFT JOIN)
    x = B().aggr(B.C())
    assert len(x) == len(B())  # test LEFT join

    assert len((x & "id_b=0").to_arrays()) == len(B() & "id_b=0")  # test restricted aggregation

    x = B().aggr(
        B.C(),
        "n",
        count="count(id_c)",
        mean="avg(value)",
        max="max(value)",
    )
    assert len(x) == len(B())
    y = x & "mean>0"  # restricted aggregation
    assert len(y) > 0
    assert all(y.to_arrays("mean") > 0)
    for n, count, mean, max_, key in zip(*x.to_arrays("n", "count", "mean", "max"), x.keys()):
        assert n == count, "aggregation failed (count)"
        values = (B.C() & key).to_arrays("value")
        assert bool(len(values)) == bool(n), "aggregation failed (restriction)"
        if n:
            assert np.isclose(mean, values.mean(), rtol=1e-4, atol=1e-5), "aggregation failed (mean)"
            assert np.isclose(max_, values.max(), rtol=1e-4, atol=1e-5), "aggregation failed (max)"


def test_restriction_by_query(schema_simp_pop):
    """
    test that restrictions by a query and their complements are formed correctly
    """
    x = IJ()
    y = JI()
    # IJ and JI have i,j from different origins - use semantic_check=False
    n = len(x & y.to_dicts())
    m = len(x - y.to_dicts())
    assert n > 0 and m > 0
    assert len(x) == m + n
    assert len(x & y.to_arrays()) == n
    assert len(x - y.to_arrays()) == m
    semi = x.restrict(y, semantic_check=False)
    anti = x.restrict(dj.Not(y), semantic_check=False)
    assert len(semi) == n
    assert len(anti) == m


def test_pandas_fetch_and_restriction(schema_simp_pop):
    q = L & "cond_in_l = 0"
    df = q.to_pandas()  # pandas dataframe
    assert isinstance(df, pandas.DataFrame)
    assert len(E & q) == len(E & df)


def test_restriction_by_null(schema_any_pop):
    assert len(Experiment & "username is null") > 0
    assert len(Experiment & "username is not null") > 0


def test_restriction_between(schema_any_pop):  # see issue
    assert len(Experiment & 'username between "S" and "Z"') < len(Experiment())


def test_restrictions_by_lists(schema_simp_pop):
    x = D()
    y = L() & "cond_in_l"

    lenx = len(x)
    assert lenx > 0 and len(y) > 0 and len(x & y) < len(x), "incorrect test setup"

    assert len(D()) == len(D & dj.AndList([]))
    assert len(D & []) == 0
    assert len(D & [[]]) == 0  # an OR-list of OR-list

    lenx = len(x)
    assert lenx > 0 and len(y) > 0 and len(x & y) < len(x), "incorrect test setup"
    assert len(x & y) == len(D * L & "cond_in_l"), "incorrect restriction"
    assert len(x - y) == len(x) - len(x & y), "incorrect complement"
    assert len(y - x) == len(y) - len(y & x), "incorrect complement"
    assert len(x & []) == 0, "incorrect restriction by an empty list"
    assert len(x & ()) == 0, "incorrect restriction by an empty tuple"
    assert len(x & set()) == 0, "incorrect restriction by an empty set"
    assert len(x - []) == lenx, "incorrect restriction by an empty list"
    assert len(x - ()) == lenx, "incorrect restriction by an empty tuple"
    assert len(x - set()) == lenx, "incorrect restriction by an empty set"
    assert len(x & {}) == lenx, "incorrect restriction by a tuple with no attributes"
    assert len(x - {}) == 0, "incorrect restriction by a tuple with no attributes"
    assert len(x & {"foo": 0}) == lenx, "incorrect restriction by a tuple with no matching attributes"
    assert len(x - {"foo": 0}) == 0, "incorrect restriction by a tuple with no matching attributes"
    assert len(x & y) == len(x & y.to_arrays()), "incorrect restriction by a list"
    assert len(x - y) == len(x - y.to_arrays()), "incorrect restriction by a list"
    w = A()
    assert len(w) > 0, "incorrect test setup: w is empty"
    assert (
        bool(set(w.heading.names) & set(y.heading.names)) != "incorrect test setup: w and y should have no common attributes"
    )
    assert len(w) == len(w & y), "incorrect restriction without common attributes"
    assert len(w - y) == 0, "incorrect restriction without common attributes"


def test_datetime(schema_any_pop):
    """Test date retrieval"""
    date = Experiment().to_arrays("experiment_date")[0]
    e1 = Experiment() & dict(experiment_date=str(date))
    e2 = Experiment() & dict(experiment_date=date)
    assert len(e1) == len(e2) > 0, "Two date restriction do not yield the same result"


def test_date(schema_simp_pop):
    """Test date update"""
    # https://github.com/datajoint/datajoint-python/issues/664
    F.insert1((2, "2019-09-25"))

    new_value = None
    F.update1(dict((F & "id=2").fetch1("KEY"), date=new_value))
    assert (F & "id=2").fetch1("date") == new_value

    new_value = datetime.date(2019, 10, 25)
    F.update1(dict((F & "id=2").fetch1("KEY"), date=new_value))
    assert (F & "id=2").fetch1("date") == new_value

    F.update1(dict((F & "id=2").fetch1("KEY"), date=None))
    assert (F & "id=2").fetch1("date") is None


def test_join_project(schema_simp_pop):
    """Test join of projected relations with matching non-primary key"""
    # DataA and DataB have 'idx' from different origins, so use semantic_check=False
    q = DataA.proj().join(DataB.proj(), semantic_check=False)
    assert len(q) == len(DataA()) == len(DataB()), "Join of projected relations does not work"


def test_ellipsis(schema_any_pop):
    # head() now returns list of dicts by default
    r = Experiment.proj(..., "- data_path").head(1)
    assert set(Experiment.heading).difference(r[0]) == {"data_path"}


def test_update_single_key(schema_simp_pop):
    """Test that only one row can be updated"""
    with pytest.raises(dj.DataJointError):
        TTestUpdate.update1(dict(TTestUpdate.fetch1("KEY"), string_attr="my new string"))


def test_update_no_primary(schema_simp_pop):
    """Test that no primary key can be updated"""
    with pytest.raises(dj.DataJointError):
        TTestUpdate.update1(dict(TTestUpdate.fetch1("KEY"), primary_key=2))


def test_update_missing_attribute(schema_simp_pop):
    """Test that attribute is in table"""
    with pytest.raises(dj.DataJointError):
        TTestUpdate.update1(dict(TTestUpdate.fetch1("KEY"), not_existing=2))


def test_update_string_attribute(schema_simp_pop):
    """Test replacing a string value"""
    rel = TTestUpdate() & dict(primary_key=0)
    s = "".join(random.choice(string.ascii_uppercase + string.digits) for _ in range(10))
    TTestUpdate.update1(dict(rel.fetch1("KEY"), string_attr=s))
    assert s == rel.fetch1("string_attr"), "Updated string does not match"


def test_update_numeric_attribute(schema_simp_pop):
    """Test replacing a string value"""
    rel = TTestUpdate() & dict(primary_key=0)
    s = random.randint(0, 10)
    TTestUpdate.update1(dict(rel.fetch1("KEY"), num_attr=s))
    assert s == rel.fetch1("num_attr"), "Updated integer does not match"
    TTestUpdate.update1(dict(rel.fetch1("KEY"), num_attr=None))
    # NULL values are returned as None
    assert rel.fetch1("num_attr") is None, "Numeric value is not None/NULL"


def test_update_blob_attribute(schema_simp_pop):
    """Test replacing a string value"""
    rel = TTestUpdate() & dict(primary_key=0)
    s = rel.fetch1("blob_attr")
    TTestUpdate.update1(dict(rel.fetch1("KEY"), blob_attr=s.T))
    assert s.T.shape == rel.fetch1("blob_attr").shape, "Array dimensions do not match"


def test_reserved_words(schema_simp_pop):
    """Test the user of SQL reserved words as attributes"""
    rel = ReservedWord()
    rel.insert1({"key": 1, "in": "ouch", "from": "bummer", "int": 3, "select": "major pain"})
    assert (rel & {"key": 1, "in": "ouch", "from": "bummer"}).fetch1("int") == 3
    assert (rel.proj("int", double="from") & {"double": "bummer"}).fetch1("int") == 3
    (rel & {"key": 1}).delete()


def test_reserved_words2(schema_simp_pop):
    """Test the user of SQL reserved words as attributes"""
    rel = ReservedWord()
    rel.insert1({"key": 1, "in": "ouch", "from": "bummer", "int": 3, "select": "major pain"})
    with pytest.raises(dj.DataJointError):
        (rel & "key=1").to_arrays("in")  # error because reserved word `key` is not in backquotes. See issue #249


def test_permissive_join_basic(schema_any_pop):
    """Verify join compatibility check can be skipped with semantic_check=False"""
    # The @ operator has been removed in 2.0, use .join(semantic_check=False) instead
    Child().join(Parent(), semantic_check=False)


def test_permissive_restriction_basic(schema_any_pop):
    """Verify restriction compatibility check can be skipped with semantic_check=False"""
    # The ^ operator has been removed in 2.0, use .restrict(semantic_check=False) instead
    Child().restrict(Parent(), semantic_check=False)


def test_complex_date_restriction(schema_simp_pop):
    # https://github.com/datajoint/datajoint-python/issues/892
    """Test a complex date restriction"""
    q = OutfitLaunch & "day between curdate() - interval 30 day and curdate()"
    assert len(q) == 1
    q = OutfitLaunch & "day between curdate() - interval 4 week and curdate()"
    assert len(q) == 1
    q = OutfitLaunch & "day between curdate() - interval 1 month and curdate()"
    assert len(q) == 1
    q = OutfitLaunch & "day between curdate() - interval 1 year and curdate()"
    assert len(q) == 1
    q = OutfitLaunch & "`day` between curdate() - interval 30 day and curdate()"
    assert len(q) == 1
    q.delete()


def test_null_dict_restriction(schema_simp_pop):
    # https://github.com/datajoint/datajoint-python/issues/824
    """Test a restriction for null using dict"""
    F.insert([dict(id=5)])
    q = F & dj.AndList([dict(id=5), "date is NULL"])
    assert len(q) == 1
    q = F & dict(id=5, date=None)
    assert len(q) == 1


def test_joins_with_aggregation(schema_any_pop):
    # https://github.com/datajoint/datajoint-python/issues/898
    # https://github.com/datajoint/datajoint-python/issues/899
    subjects = SubjectA.aggr(
        SessionStatusA & 'status="trained_1a" or status="trained_1b"',
        date_trained="min(date(session_start_time))",
    )
    assert len(SessionDateA * subjects) == 4
    assert len(subjects * SessionDateA) == 4

    subj_query = SubjectA.aggr(
        SessionA * SessionStatusA & 'status="trained_1a" or status="trained_1b"',
        date_trained="min(date(session_start_time))",
    )
    session_dates = (SessionDateA * (subj_query & 'date_trained<"2020-12-21"')) & "session_date<date_trained"
    assert len(session_dates) == 1


def test_union_multiple(schema_simp_pop):
    # https://github.com/datajoint/datajoint-python/issues/926
    q1 = IJ & dict(j=2)
    q2 = (IJ & dict(j=2, i=0)) + (IJ & dict(j=2, i=1)) + (IJ & dict(j=2, i=2))
    x = set(zip(*q1.to_arrays("i", "j")))
    y = set(zip(*q2.to_arrays("i", "j")))
    assert x == y
    assert q1.to_dicts() == q2.to_dicts()


class TestDjTop:
    def test_restrictions_by_top(self, schema_simp_pop):
        a = L() & dj.Top()
        b = L() & dj.Top(order_by=["cond_in_l", "KEY"])
        x = L() & dj.Top(5, "id_l desc", 4) & "cond_in_l=1"
        y = L() & "cond_in_l=1" & dj.Top(5, "id_l desc", 4)
        z = (
            L()
            & dj.Top(None, order_by="id_l desc")
            & "cond_in_l=1"
            & dj.Top(5, "id_l desc")
            & ("id_l=20", "id_l=16", "id_l=17")
            & dj.Top(2, "id_l asc", 1)
        )
        assert len(a) == 1
        assert len(b) == 1
        assert len(x) == 1
        assert len(y) == 5
        assert len(z) == 2
        assert a.to_dicts() == [
            {"id_l": 0, "cond_in_l": 1},
        ]
        assert b.to_dicts() == [
            {"id_l": 3, "cond_in_l": 0},
        ]
        assert x.to_dicts() == [{"id_l": 25, "cond_in_l": 1}]
        assert y.to_dicts() == [
            {"id_l": 16, "cond_in_l": 1},
            {"id_l": 15, "cond_in_l": 1},
            {"id_l": 11, "cond_in_l": 1},
            {"id_l": 10, "cond_in_l": 1},
            {"id_l": 5, "cond_in_l": 1},
        ]
        assert z.to_dicts() == [
            {"id_l": 17, "cond_in_l": 1},
            {"id_l": 20, "cond_in_l": 1},
        ]

    def test_top_restriction_with_keywords(self, schema_simp_pop):
        # dj.Top preserves the ORDER BY clause in results
        # Use secondary sort by 'id' to ensure deterministic ordering when there are ties
        select = SelectPK() & dj.Top(limit=9, order_by=["select desc", "id"])
        key = KeyPK() & dj.Top(limit=9, order_by=["key desc", "id"])
        assert select.to_dicts() == [
            {"id": 2, "select": 8},
            {"id": 2, "select": 6},
            {"id": 1, "select": 4},
            {"id": 2, "select": 4},
            {"id": 1, "select": 3},
            {"id": 1, "select": 2},
            {"id": 2, "select": 2},
            {"id": 1, "select": 1},
            {"id": 0, "select": 0},
        ]
        assert key.to_dicts() == [
            {"id": 2, "key": 6},
            {"id": 1, "key": 5},
            {"id": 2, "key": 5},
            {"id": 0, "key": 4},
            {"id": 1, "key": 4},
            {"id": 2, "key": 4},
            {"id": 0, "key": 3},
            {"id": 1, "key": 3},
            {"id": 2, "key": 3},
        ]

    def test_top_errors(self, schema_simp_pop):
        with pytest.raises(DataJointError) as err1:
            L() & ("cond_in_l=1", dj.Top())
        with pytest.raises(DataJointError) as err2:
            L() & dj.AndList(["cond_in_l=1", dj.Top()])
        with pytest.raises(TypeError) as err3:
            L() & dj.Top(limit="1")
        with pytest.raises(TypeError) as err4:
            L() & dj.Top(order_by=1)
        with pytest.raises(TypeError) as err5:
            L() & dj.Top(offset="1")
        nested_top = (
            "datajoint.errors.DataJointError: dj.Top must be applied on its own, as `expression & dj.Top(...)`. "
            "It cannot be negated (with - or dj.Not) or combined with other restrictions in a list, an AndList, "
            "or the restrictions passed to populate() or progress(). For the rows after the first n, "
            "use dj.Top(None, order_by=..., offset=n)."
        )
        assert nested_top == str(err1.exconly())
        assert nested_top == str(err2.exconly())
        assert "TypeError: Top limit must be an integer" == str(err3.exconly())
        assert "TypeError: Top order_by attributes must all be strings" == str(err4.exconly())
        assert "TypeError: The offset argument must be an integer" == str(err5.exconly())

    def test_top_inherit_order(self, schema_simp_pop):
        """Test that dj.Top(order_by=None) inherits existing ordering."""
        # First Top sets descending order, second Top inherits it
        query = L() & dj.Top(10, "id_l desc") & dj.Top(3, order_by=None)
        result = query.to_dicts()
        assert len(result) == 3
        # Should be top 3 by descending id_l (L has ids 0-29)
        assert result[0]["id_l"] > result[1]["id_l"] > result[2]["id_l"]
        assert [r["id_l"] for r in result] == [29, 28, 27]

    def test_top_merge_identical_order(self, schema_simp_pop):
        """Test that Tops with identical order_by are merged."""
        # Both Tops specify same ordering - should merge
        query = L() & dj.Top(10, "id_l desc") & dj.Top(5, "id_l desc")
        result = query.to_dicts()
        # Merged limit is min(10, 5) = 5
        assert len(result) == 5
        assert [r["id_l"] for r in result] == [29, 28, 27, 26, 25]

    def test_top_merge_offsets_add(self, schema_simp_pop):
        """Test that offsets are added when merging Tops."""
        # First Top: offset 2, second Top: offset 3, inherited order
        query = L() & dj.Top(10, "id_l desc", offset=2) & dj.Top(3, order_by=None, offset=3)
        result = query.to_dicts()
        # Total offset = 2 + 3 = 5, so starts at 6th element (id_l=24)
        assert len(result) == 3
        assert [r["id_l"] for r in result] == [24, 23, 22]

    def test_preview_respects_order(self, schema_simp_pop):
        """Test that preview (to_arrays with limit) respects Top ordering (issue #1242)."""
        # Apply descending order with no limit (None = unlimited)
        query = L() & dj.Top(None, order_by="id_l desc")
        # Preview should respect the ordering (single attr returns array directly)
        id_l = query.to_arrays("id_l", limit=5)
        assert list(id_l) == [29, 28, 27, 26, 25]

    def test_top_different_order_subquery(self, schema_simp_pop):
        """Test that different orderings create subquery."""
        # First Top: descending, second Top: ascending - cannot merge
        query = L() & dj.Top(10, "id_l desc") & dj.Top(3, "id_l asc")
        result = query.to_dicts()
        # Second Top reorders the result of first Top
        # First Top gives ids 29-20, second Top takes lowest 3 of those
        assert len(result) == 3
        assert [r["id_l"] for r in result] == [20, 21, 22]
