"""
Hidden attributes and ``Table.unhide()`` (#1562, #1561).

A hidden attribute (``_job_start_time``, ``_job_duration``, ``_job_version``,
``_prov``, ``_singleton``) is a column of its table that the heading leaves out.
``Table.unhide(*names)`` returns the same table, restricted the same way, with
those attributes visible. Every test runs on MySQL and PostgreSQL, and raw SQL
is the reference where a result could be wrong without raising.
"""

import time
import types

import numpy as np
import pytest

import datajoint as dj
from datajoint.errors import DataJointError

JOB = ("_job_start_time", "_job_duration", "_job_version")


@pytest.fixture(scope="function")
def unhide_schema(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    original_jobs = dj.config.jobs.add_job_metadata
    original_capture = dj.config.provenance.capture
    original_source = dj.config.provenance.source
    dj.config.jobs.add_job_metadata = True
    dj.config.provenance.capture = True
    dj.config.provenance.source = {"system": "PyRat"}
    name = f"djtest_unhide_{backend}_{str(int(time.time() * 1000))[-8:]}"
    schema = dj.Schema(name, connection=connection_by_backend)

    @schema
    class Recording(dj.Lookup):
        definition = """
        rec_id : int32
        ---
        quality : float64
        """
        contents = [{"rec_id": i, "quality": q} for i, q in [(1, 0.5), (2, 0.7), (3, 0.9), (4, 0.2)]]

    @schema
    class Analysis(dj.Compute):
        definition = """
        -> Recording
        ---
        score : float64
        """

        def make(self, key):
            self.insert1({**key, "score": 10.0 * key["rec_id"]})

    @schema
    class Summary(dj.Compute):
        definition = """
        -> Analysis
        ---
        total : float64
        """

        def make(self, key):
            self.insert1({**key, "total": (Analysis & key).fetch1("score") + 1})

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        ---
        species : varchar(32)
        """

    @schema
    class SubjectCopy(dj.Entry):
        definition = """
        subject_id : int32
        ---
        species : varchar(32)
        """

    @schema
    class Settings(dj.Lookup):
        definition = """
        # a table without a declared primary key
        ---
        level : int32
        """

    tables = dict(
        Recording=Recording,
        Analysis=Analysis,
        Summary=Summary,
        Subject=Subject,
        SubjectCopy=SubjectCopy,
        Settings=Settings,
    )
    yield schema, tables
    if connection_by_backend.is_connected:
        schema.drop(prompt=False)
    dj.config.jobs.add_job_metadata = original_jobs
    dj.config.provenance.capture = original_capture
    dj.config.provenance.source = original_source


def _q(table, name):
    return table.connection.adapter.quote_identifier(name)


def _set_versions(table, versions):
    """Write `_job_version` by raw SQL: {rec_id: version}."""
    for rec_id, version in versions.items():
        table.connection.query(
            f"UPDATE {table.full_table_name} SET {_q(table, '_job_version')}=%s WHERE {_q(table, 'rec_id')}=%s",
            args=(version, rec_id),
        )


def _raw_count(table, where):
    return table.connection.query(f"SELECT count(*) FROM {table.full_table_name} WHERE {where}").fetchone()[0]


@pytest.fixture
def populated(unhide_schema):
    _, t = unhide_schema
    t["Analysis"].populate()
    t["Summary"].populate()
    _set_versions(t["Analysis"](), {1: "v1", 2: "v1", 3: "v2", 4: "v2"})
    # Summary's own `_job_version` is set so that a condition on Analysis's copied
    # to Summary would select different rows than the ones that reference it.
    _set_versions(t["Summary"](), {1: "v2", 2: "v2", 3: "v1", 4: "v1"})
    return t


# --- unhide() itself -------------------------------------------------------------


def test_unhide_shows_hidden_attributes(populated):
    Analysis = populated["Analysis"]
    assert not set(JOB) & set(Analysis.heading.names)
    unhidden = Analysis.unhide()
    assert isinstance(unhidden, Analysis)
    assert unhidden.heading.names == ["rec_id", "score", *JOB]
    rows = unhidden.to_dicts(order_by="rec_id")
    assert [r["_job_version"] for r in rows] == ["v1", "v1", "v2", "v2"]
    assert all(r["_job_start_time"] is not None and r["_job_duration"] >= 0 for r in rows)
    # the table itself is unchanged
    assert not set(JOB) & set(Analysis.heading.names)
    assert not set(JOB) & set(Analysis().to_dicts()[0])


def test_unhide_by_name(populated):
    Analysis = populated["Analysis"]
    unhidden = Analysis.unhide("_job_version")
    assert unhidden.heading.names == ["rec_id", "score", "_job_version"]
    assert sorted(unhidden.to_arrays("_job_version")) == ["v1", "v1", "v2", "v2"]
    assert (unhidden & {"rec_id": 3}).fetch1("_job_version") == "v2"
    # chained, and on a restriction of an unhidden table
    both = (unhidden & {"rec_id": 1}).unhide("_job_duration")
    assert isinstance(both, Analysis)
    assert set(both.heading.names) == {"rec_id", "score", "_job_version", "_job_duration"}
    assert len(both) == 1


def test_unhide_keeps_the_restriction(populated):
    Analysis = populated["Analysis"]
    unhidden = (Analysis & "rec_id > 2").unhide()
    assert isinstance(unhidden, Analysis)
    assert sorted(unhidden.to_arrays("rec_id")) == [3, 4]
    # further restriction keeps it a table of the same class
    narrowed = unhidden & {"_job_version": "v2"} & "rec_id < 4"
    assert isinstance(narrowed, Analysis)
    assert narrowed.to_arrays("rec_id").tolist() == [3]


@pytest.mark.parametrize(
    "names, match",
    [
        (("score",), "visible attribute"),
        (("nope",), "no such attribute"),
        (("_nope",), "no such attribute"),
    ],
)
def test_unhide_refuses_names_that_are_not_hidden(populated, names, match):
    with pytest.raises(DataJointError, match=match):
        populated["Analysis"].unhide(*names)


def test_unhide_of_an_unhidden_or_repeated_name_changes_nothing(populated):
    Analysis = populated["Analysis"]
    once = Analysis.unhide("_job_version")
    for again in (
        once.unhide("_job_version"),
        Analysis.unhide("_job_version", "_job_version"),
        once.unhide("_job_version", "_job_version"),
    ):
        assert isinstance(again, Analysis)
        assert again.heading.names == once.heading.names
        assert again.to_dicts(order_by="rec_id") == once.to_dicts(order_by="rec_id")
    # unhiding the rest after one is unhidden shows them all, the first one included
    assert Analysis.unhide("_job_version").unhide().heading.names == Analysis.unhide().heading.names
    assert once.unhide("_job_version", "_job_duration").heading.names == (
        Analysis.unhide("_job_version", "_job_duration").heading.names
    )


def test_unhide_without_hidden_attributes_is_an_equal_copy(populated):
    Recording = populated["Recording"]
    unhidden = Recording.unhide()
    assert isinstance(unhidden, Recording)
    assert unhidden.heading.names == Recording.heading.names
    assert unhidden.to_dicts(order_by="rec_id") == Recording.to_dicts(order_by="rec_id")


def test_unhide_on_a_query_raises(populated):
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    for query in (Analysis.proj(), Analysis * Summary, Analysis.aggr(Summary, n="count(*)")):
        with pytest.raises(DataJointError, match="Unhide the table first"):
            query.unhide()


def test_singleton_is_unhidden_like_any_other(populated):
    Settings = populated["Settings"]
    Settings.insert1({"level": 3})
    assert Settings.primary_key == []
    unhidden = Settings.unhide()
    assert unhidden.primary_key == ["_singleton"]
    row = unhidden.fetch1()
    assert set(row) == {"_singleton", "level"} and row["level"] == 3
    assert unhidden.keys() == [{"_singleton": row["_singleton"]}]


def test_singleton_lineage_survives_a_lineage_rebuild(unhide_schema):
    """Declaration records `_singleton`'s lineage; a rebuild records the same."""
    schema, t = unhide_schema
    if schema.connection.adapter.backend != "mysql":
        pytest.skip("schema.rebuild_lineage() reads foreign keys from MySQL's information_schema")
    Settings = t["Settings"]
    declared = Settings.unhide().heading["_singleton"].lineage
    assert declared is not None and declared.endswith("._singleton")
    schema.rebuild_lineage()
    Settings.heading.__init__(table_info=Settings.heading.table_info)  # reload the heading
    assert Settings.unhide().heading["_singleton"].lineage == declared


def test_describe_returns_the_definition(populated):
    for name in ("Analysis", "Subject", "Settings"):
        table = populated[name]
        assert table.unhide().describe() == table.describe()
        definition = table.unhide().describe()
        assert not any(name in definition for name in (*JOB, "_prov", "_singleton"))


# --- restriction ------------------------------------------------------------------


def test_mapping_on_unhidden_attribute(populated):
    Analysis = populated["Analysis"]
    seed = Analysis.unhide("_job_version") & {"_job_version": "v1"}
    assert sorted(seed.to_arrays("rec_id")) == [1, 2]
    assert len(seed) == _raw_count(Analysis(), f"{_q(Analysis(), '_job_version')}='v1'")
    assert len(Analysis.unhide("_job_version") - {"_job_version": "v1"}) == 2


def test_mapping_on_hidden_attribute_raises(populated):
    Analysis = populated["Analysis"]
    with pytest.raises(DataJointError, match=r'Restrict Analysis.unhide\("_job_version"\) instead'):
        Analysis & {"_job_version": "v1"}
    with pytest.raises(DataJointError, match="hidden attribute `_job_version`"):
        (Analysis & "rec_id > 1") - {"_job_version": "v1"}
    # still hidden on a table that unhides other names
    with pytest.raises(DataJointError, match="hidden attribute `_job_version`"):
        Analysis.unhide("_job_duration") & {"_job_version": "v1"}
    # a numpy record and a DataFrame are refused the same way
    record = np.array([(1, "v1")], dtype=[("rec_id", "<i8"), ("_job_version", "U8")])[0]
    with pytest.raises(DataJointError, match="hidden attribute `_job_version`"):
        Analysis & record
    frame = Analysis.unhide("_job_version").to_pandas()
    with pytest.raises(DataJointError, match="hidden attribute `_job_version`"):
        Analysis & frame
    # a row read from an unhidden table carries hidden names: restrict by its key
    row = (Analysis.unhide() & {"rec_id": 1}).fetch1()
    with pytest.raises(DataJointError, match="hidden attribute"):
        populated["Summary"] & row
    assert len(populated["Summary"] & (Analysis.unhide() & {"rec_id": 1}).fetch1("KEY")) == 1


def test_hint_on_a_free_table_can_be_typed(populated):
    """A FreeTable has no class to name: the hint names the table, and runs as written."""
    Analysis = populated["Analysis"]
    conn = Analysis.connection
    free = dj.FreeTable(conn, Analysis.full_table_name)
    call = f'dj.FreeTable(dj.conn(), {Analysis.full_table_name!r}).unhide("_job_version")'
    with pytest.raises(DataJointError) as restricted:
        free & {"_job_version": "v1"}
    assert f"Restrict {call} instead." in str(restricted.value)
    with pytest.raises(DataJointError) as ordered:
        free.to_dicts(order_by="_job_version")
    assert f"Order {call} instead." in str(ordered.value)
    # in a session, dj.conn() is the default connection; here it stands for the test connection
    session_dj = types.SimpleNamespace(FreeTable=dj.FreeTable, conn=lambda: conn)
    assert len(eval(call, {"dj": session_dj}) & {"_job_version": "v1"}) == 2


def test_mapping_keys_absent_from_the_table_are_ignored(populated):
    Analysis = populated["Analysis"]
    assert len(Analysis & {"nonexistent": 1}) == 4
    assert len(Analysis & {"_nonexistent": 1}) == 4
    # a projection carries no hidden attributes: the key is absent from it
    assert len(Analysis.proj() & {"_job_version": "v1"}) == 4


def test_string_condition_on_unhidden_attribute(populated):
    Analysis = populated["Analysis"]
    assert len(Analysis.unhide() & "_job_duration >= 0") == 4
    assert sorted((Analysis.unhide("_job_version") & "_job_version = 'v2'").to_arrays("rec_id")) == [3, 4]
    # a misspelled name is caught as for any other attribute
    with pytest.raises(DataJointError, match="`_job_duraton` is not found"):
        Analysis.unhide("_job_duration") & "_job_duraton > 1"
    # a hidden column of a table that does not unhide it is passed to the database as written
    assert len(Analysis & "_job_duration >= 0") == 4


def test_empty_frame_with_hidden_column_is_refused(populated):
    """The columns of a DataFrame or structured array are checked even with no rows."""
    Analysis = populated["Analysis"]
    frame = Analysis.unhide("_job_version").to_pandas().iloc[0:0]
    with pytest.raises(DataJointError, match="hidden attribute `_job_version`"):
        Analysis & frame
    records = np.array([], dtype=[("rec_id", "<i8"), ("_job_version", "U8")])
    with pytest.raises(DataJointError, match="hidden attribute `_job_version`"):
        Analysis & records
    assert len(Analysis.unhide("_job_version") & frame) == 0


def test_top_orders_by_unhidden_attribute(populated):
    Analysis = populated["Analysis"]
    top = Analysis.unhide("_job_version") & dj.Top(2, order_by=["_job_version DESC", "rec_id"])
    assert isinstance(top, Analysis)
    assert top.to_arrays("rec_id").tolist() == [3, 4]


@pytest.mark.parametrize(
    "entry",
    [
        "_job_version",
        "_job_version DESC",
        "`_job_version` ASC",
        '"_job_version"',
        "(_job_version)",
        "_job_version=_job_version DESC",
        "analysis._job_version",
    ],
)
def test_order_by_on_a_hidden_attribute_raises(populated, entry):
    Analysis, Recording = populated["Analysis"], populated["Recording"]
    match = r'order_by names hidden attribute `_job_version`\. Order Analysis\.unhide\("_job_version"\)'
    with pytest.raises(DataJointError, match=match):
        Analysis.to_dicts(order_by=entry)
    with pytest.raises(DataJointError, match=match):
        Analysis & dj.Top(2, order_by=["rec_id", entry])
    with pytest.raises(DataJointError, match=match):
        (Analysis & "rec_id > 1").to_arrays("rec_id", order_by=entry)
    with pytest.raises(DataJointError, match=match):
        Analysis.keys(order_by=f"rec_id, {entry}")
    with pytest.raises(DataJointError, match=match), pytest.warns(DeprecationWarning):
        Analysis.fetch("KEY", order_by=entry)
    with pytest.raises(DataJointError, match="order_by names hidden attribute `_job_version`"):
        (Analysis * Recording).to_dicts(order_by=entry)
    # ordering the unhidden table is allowed
    assert Analysis.unhide("_job_version").to_arrays("rec_id", order_by="_job_version DESC, rec_id").tolist() == [3, 4, 1, 2]


def test_order_by_on_a_hidden_attribute_through_a_projection_raises(populated):
    Analysis = populated["Analysis"]
    match = r"order_by names hidden attribute `_job_version`\. Unhide it on its table first"
    with pytest.raises(DataJointError, match=match):
        Analysis.proj("score").to_dicts(order_by="_job_version DESC, rec_id")
    with pytest.raises(DataJointError, match=match):
        (dj.U("rec_id") & Analysis).to_dicts(order_by="_job_version")
    # a projection of the unhidden table may order by it
    unhidden = Analysis.unhide("_job_version").proj("_job_version")
    assert [r["rec_id"] for r in unhidden.to_dicts(order_by="_job_version DESC, rec_id")] == [3, 4, 1, 2]


def test_json_path_on_unhidden_prov(populated):
    Subject = populated["Subject"]
    Subject.insert1({"subject_id": 1, "species": "mouse"})
    prov = Subject.unhide("_prov").fetch1("_prov")
    assert isinstance(prov, dict)
    assert prov["source"]["system"] == "PyRat"
    assert len(Subject.unhide("_prov") & {"_prov.source.system": "PyRat"}) == 1
    assert len(Subject.unhide("_prov") & {"_prov.source.system": "other"}) == 0
    assert len(Subject.unhide("_prov") & "_prov IS NULL") == 0


# --- operators --------------------------------------------------------------------


def test_join_on_shared_unhidden_name_is_refused(populated):
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    with pytest.raises(DataJointError, match="Cannot join on attribute `_job_start_time`"):
        Analysis.unhide("_job_start_time") * Summary.unhide("_job_start_time")
    # visible on one side only is fine; on both sides a restriction is refused too
    assert len(Summary & Analysis.unhide()) == 4
    with pytest.raises(DataJointError, match="Cannot join on attribute"):
        Summary.unhide() & Analysis.unhide()


def test_join_with_unhidden_name_hidden_on_the_other_side(populated):
    """`Summary` also has a `_job_version` column; the result shows Analysis's."""
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    joined = Analysis.unhide("_job_version") * Summary
    rows = joined.to_dicts(order_by="rec_id")
    assert [r["_job_version"] for r in rows] == ["v1", "v1", "v2", "v2"]
    joined = Summary * Analysis.unhide("_job_version")
    assert sorted(joined.to_arrays("_job_version")) == ["v1", "v1", "v2", "v2"]
    restricted = (Analysis.unhide("_job_version") & {"_job_version": "v1"}) * Summary
    assert sorted(restricted.to_arrays("rec_id")) == [1, 2]
    # three operands: the hidden column of an inner join is wrapped too
    three = (Summary * populated["Recording"]) * Analysis.unhide("_job_version")
    assert sorted(three.to_arrays("_job_version")) == ["v1", "v1", "v2", "v2"]
    # aggregation over a group that hides the same name
    agg = Analysis.unhide("_job_version").aggr(Summary, "_job_version", n="count(*)")
    assert sorted(agg.to_arrays("_job_version")) == ["v1", "v1", "v2", "v2"]
    # renaming one side
    renamed = Analysis.unhide().proj(analysis_version="_job_version") * Summary.unhide("_job_version")
    rows = renamed.to_dicts(order_by="rec_id")
    assert [(r["analysis_version"], r["_job_version"]) for r in rows] == [
        ("v1", "v2"),
        ("v1", "v2"),
        ("v2", "v1"),
        ("v2", "v1"),
    ]


def test_restriction_on_a_hidden_column_both_operands_hide(populated):
    """A restriction reading `_job_version` on a table joined with another table that hides it too."""
    Analysis, Summary, Subject = populated["Analysis"], populated["Summary"], populated["Subject"]
    plain = Analysis & "_job_version = 'v1'"  # a string condition is applied as written
    for query in (Summary * plain, plain * Summary, plain.proj() * Summary):
        assert sorted(query.to_arrays("rec_id")) == [1, 2]
    for cond in ({"_job_version": "v1"}, "_job_version = 'v1'"):
        diagram = dj.Diagram.trace(Analysis.unhide("_job_version") & cond)
        for query in (Summary * diagram[Analysis], diagram[Analysis] * Summary, diagram[Analysis].proj() * Summary):
            assert sorted(query.to_arrays("rec_id")) == [1, 2]
    # a JSON path on `_prov`, joined with another Entry table, which hides `_prov` too
    Subject.insert([{"subject_id": 1, "species": "mouse"}, {"subject_id": 2, "species": "rat"}])
    populated["SubjectCopy"].insert1({"subject_id": 1, "species": "mouse"})
    diagram = dj.Diagram.trace(Subject.unhide("_prov") & {"_prov.source.system": "PyRat"})
    assert len(populated["SubjectCopy"].join(diagram[Subject], semantic_check=False)) == 1


def test_universal_set_keeps_hidden_columns(populated):
    """`dj.U(...) & Table` still has the table's hidden columns: a join wraps it."""
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    left = dj.U("rec_id") & Analysis
    assert left._hidden_columns == Analysis()._hidden_columns
    expected = {1: "v2", 2: "v2", 3: "v1", 4: "v1"}  # Summary's own versions
    rows = (left * Summary.unhide("_job_version")).to_dicts()
    assert {r["rec_id"]: r["_job_version"] for r in rows} == expected
    rows = (Summary.unhide("_job_version") * left).to_dicts()
    assert {r["rec_id"]: r["_job_version"] for r in rows} == expected
    # the attributes that stay hidden are kept when others are unhidden
    left = dj.U("rec_id", "_job_version") & Analysis.unhide("_job_version")
    joined = left * Summary.unhide("_job_start_time")
    assert len(joined.to_dicts()) == 4
    assert {r["rec_id"]: r["_job_version"] for r in joined.to_dicts()} == {1: "v1", 2: "v1", 3: "v2", 4: "v2"}


def test_rename_after_join(populated):
    """A rename on a join is quoted for the backend."""
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    rows = (Summary.unhide("_job_version") * Analysis).proj(v="_job_version").to_dicts()
    assert {r["rec_id"]: r["v"] for r in rows} == {1: "v2", 2: "v2", 3: "v1", 4: "v1"}
    rows = (Summary * Analysis).proj(t2="total").to_dicts()
    assert sorted(r["t2"] for r in rows) == [11.0, 21.0, 31.0, 41.0]


def test_union_with_unhidden_attribute(populated):
    """A union treats an unhidden attribute as an ordinary one, on either side."""
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    left = (Analysis.unhide("_job_version") & "rec_id < 3").proj("_job_version")
    right = (Summary & "rec_id > 2").proj("total")
    expected = {1: "v1", 2: "v1", 3: None, 4: None}
    assert {r["rec_id"]: r["_job_version"] for r in (left + right).to_dicts()} == expected
    assert {r["rec_id"]: r["_job_version"] for r in (right + left).to_dicts()} == expected
    # each side shows a different unhidden attribute
    other = (Summary.unhide("_job_duration") & "rec_id > 2").proj("_job_duration")
    rows = (left + other).to_dicts()
    assert {r["rec_id"]: r["_job_version"] for r in rows} == expected
    assert sorted(r["rec_id"] for r in rows if r["_job_duration"] is not None) == [3, 4]


def test_proj_keeps_and_renames_unhidden_attributes(populated):
    Analysis = populated["Analysis"]
    kept = Analysis.unhide().proj("_job_version")
    assert kept.heading.names == ["rec_id", "_job_version"]
    renamed = Analysis.unhide().proj(version="_job_version", dur="_job_duration * 2")
    assert sorted(renamed.to_arrays("version")) == ["v1", "v1", "v2", "v2"]


def test_new_names_cannot_start_with_underscore(populated):
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    with pytest.raises(DataJointError, match="reserved for hidden attributes"):
        Analysis.proj(_pct="score * 100")
    with pytest.raises(DataJointError, match="reserved for hidden attributes"):
        Analysis.unhide().proj(_start="_job_start_time")
    with pytest.raises(DataJointError, match="reserved for hidden attributes"):
        Analysis.aggr(Summary, _n="count(*)")
    with pytest.raises(DataJointError, match="reserved for hidden attributes"):
        dj.U("rec_id").aggr(Analysis, _n="count(*)")


def test_universal_set_on_unhidden_attribute(populated):
    Analysis = populated["Analysis"]
    counts = dj.U("_job_version").aggr(Analysis.unhide("_job_version"), n="count(*)")
    assert {r["_job_version"]: r["n"] for r in counts.to_dicts()} == {"v1": 2, "v2": 2}
    assert sorted((dj.U("_job_version") & Analysis.unhide()).to_arrays("_job_version")) == ["v1", "v2"]


def test_pruned_subquery_keeps_unhidden_attributes(populated):
    """A subquery selects only what its enclosing query names (#1671); the results are the same with pruning off."""
    Analysis = populated["Analysis"]
    limited = Analysis.unhide("_job_duration", "_job_version") & dj.Top(3, order_by="rec_id")
    query = (limited & "_job_version = 'v1'").proj()
    assert "_job_version" in query.make_sql()
    assert sorted(query.to_arrays("rec_id")) == [1, 2]
    query = (limited & {"_job_version": "v2"}).proj(version="_job_version")
    assert query.to_dicts() == [{"rec_id": 3, "version": "v2"}]


# --- diagram seeds, delete, populate ---------------------------------------------


def test_unhidden_restriction_is_a_cascade_seed(populated):
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    seed = Analysis.unhide("_job_version") & {"_job_version": "v1"}
    counts = dj.Diagram.cascade(seed).counts()
    # raw-SQL reference: Analysis rows with v1 and the Summary rows that reference them
    a, s = Analysis(), Summary()
    expected_analysis = _raw_count(a, f"{_q(a, '_job_version')}='v1'")
    expected_summary = _raw_count(
        s,
        f"{_q(s, 'rec_id')} IN (SELECT {_q(a, 'rec_id')} FROM {a.full_table_name} WHERE {_q(a, '_job_version')}='v1')",
    )
    assert counts == {a.full_table_name: expected_analysis, s.full_table_name: expected_summary}
    assert expected_analysis == 2 and expected_summary == 2
    assert dj.Diagram.trace(seed).counts()[a.full_table_name] == 2
    assert dj.Diagram(Analysis).restrict(seed).counts() == {a.full_table_name: 2}
    traced = dj.Diagram.trace(Summary.unhide("_job_version") & {"_job_version": "v1"})
    assert traced.counts()[a.full_table_name] == 2


def test_unhidden_restriction_deletes_the_selected_rows(populated):
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    deleted = (Analysis.unhide("_job_version") & {"_job_version": "v1"}).delete(prompt=False)
    assert deleted == 2
    assert sorted(Analysis.to_arrays("rec_id")) == [3, 4]
    assert sorted(Summary.to_arrays("rec_id")) == [3, 4]


def test_unhidden_top_seed(populated):
    Analysis, Summary = populated["Analysis"], populated["Summary"]
    seed = Analysis.unhide("_job_version") & dj.Top(1, order_by=["_job_version DESC", "rec_id DESC"])
    counts = dj.Diagram.cascade(seed).counts()
    assert counts == {Analysis.full_table_name: 1, Summary.full_table_name: 1}
    seed.delete(prompt=False)
    assert sorted(Analysis.to_arrays("rec_id")) == [1, 2, 3]


def test_unhidden_singleton_seed(populated):
    Settings = populated["Settings"]
    Settings.insert1({"level": 1})
    seed = Settings.unhide() & dj.Top(1)
    assert dj.Diagram.cascade(seed).counts() == {Settings.full_table_name: 1}
    seed.delete(prompt=False)
    assert len(Settings()) == 0


def test_unhidden_restriction_restricts_populate(unhide_schema):
    _, t = unhide_schema
    Analysis, Summary = t["Analysis"], t["Summary"]
    Analysis.populate()
    _set_versions(Analysis(), {1: "v1", 2: "v2", 3: "v1", 4: "v2"})
    Summary.populate(Analysis.unhide("_job_version") & {"_job_version": "v1"})
    assert sorted(Summary.to_arrays("rec_id")) == [1, 3]
    assert len(Summary.key_source & (Analysis.unhide("_job_version") & {"_job_version": "v2"})) == 2


def test_upstream_hidden_names_in_populate_and_projection_are_ignored(unhide_schema):
    # key_source and projections carry no hidden attribute of an upstream table:
    # a mapping that names one is ignored, like any key they do not have
    _, t = unhide_schema
    Analysis, Summary = t["Analysis"], t["Summary"]
    Analysis.populate()
    _set_versions(Analysis(), {1: "v1", 2: "v2", 3: "v1", 4: "v2"})
    assert len(Analysis.proj() & {"_job_version": "v1"}) == 4
    assert len(Analysis.proj("score") & {"_job_version": "v1"}) == 4
    assert len(Summary.key_source & {"_job_version": "v1"}) == 4
    Summary.populate({"_job_version": "v1"})
    assert sorted(Summary.to_arrays("rec_id")) == [1, 2, 3, 4]


# --- insert and update ------------------------------------------------------------


def test_insert_refuses_hidden_attributes(populated):
    Subject = populated["Subject"]
    with pytest.raises(DataJointError, match="`_prov` is a hidden attribute of Subject"):
        Subject.insert1({"subject_id": 1, "species": "mouse", "_prov": {"forged": True}})
    with pytest.raises(DataJointError, match="hidden attribute"):
        Subject.insert([{"subject_id": 1, "species": "mouse"}, {"subject_id": 2, "species": "rat", "_prov": {}}])
    assert len(Subject()) == 0
    # skipped with ignore_extra_fields, and DataJoint records its own _prov
    Subject.insert1({"subject_id": 1, "species": "mouse", "_prov": {"forged": True}}, ignore_extra_fields=True)
    assert "forged" not in Subject.unhide("_prov").fetch1("_prov")
    # insert called on an unhidden table follows the table's rules
    with pytest.raises(DataJointError, match="hidden attribute"):
        Subject.unhide().insert1({"subject_id": 2, "species": "rat", "_prov": {"forged": True}})
    Subject.unhide().insert1({"subject_id": 2, "species": "rat"})
    assert len(Subject()) == 2
    result = Subject.validate([{"subject_id": 3, "species": "rat", "_prov": {}}])
    assert not result.is_valid and "hidden attribute" in result.errors[0][2]


def test_insert_into_an_unhidden_table_skips_hidden_attributes(populated):
    """An unhidden table shows `_prov`, yet inserts as the table: the row's `_prov` is skipped, DataJoint records its own."""
    Subject = populated["Subject"]
    forged = {"forged": True}
    Subject.unhide().insert1({"subject_id": 1, "species": "mouse", "_prov": forged}, ignore_extra_fields=True)
    Subject.unhide("_prov").insert([{"subject_id": 2, "species": "rat", "_prov": forged}], ignore_extra_fields=True)
    provs = Subject.unhide("_prov").to_arrays("_prov")
    assert len(provs) == 2
    assert all(prov is not None and "forged" not in prov for prov in provs)


def test_insert_refuses_unknown_attributes(populated):
    Subject = populated["Subject"]
    with pytest.raises(DataJointError, match="`age` is not an attribute of Subject"):
        Subject.insert1({"subject_id": 1, "species": "mouse", "age": 3})
    # every row is checked, not only the first
    rows = [{"subject_id": 1, "species": "mouse"}, {"subject_id": 2, "species": "rat", "age": 3}]
    with pytest.raises(DataJointError, match="`age` is not an attribute of Subject"):
        Subject.insert(rows)
    # an underscore name the table does not have is unknown too
    with pytest.raises(DataJointError, match="`_nope` is not an attribute of Subject"):
        Subject.insert1({"subject_id": 1, "species": "mouse", "_nope": 3})
    assert len(Subject()) == 0
    Subject.insert(rows, ignore_extra_fields=True)
    assert len(Subject()) == 2


def test_insert_reads_the_heading_names_once(populated, monkeypatch):
    Subject = populated["Subject"]
    heading_class = type(Subject.heading)
    calls = []
    original = heading_class.names

    def counting_names(self):
        calls.append(1)
        return original.fget(self)

    monkeypatch.setattr(heading_class, "names", property(counting_names))
    Subject.insert({"subject_id": i, "species": "mouse"} for i in range(1, 51))
    assert len(Subject()) == 50
    # the field checks share one name set instead of rebuilding it for every row
    assert len(calls) < 5


def test_job_metadata_cannot_be_inserted(populated):
    Analysis = populated["Analysis"]
    with pytest.raises(DataJointError, match="`_job_version` is a hidden attribute of Analysis"):
        Analysis.insert1({"rec_id": 1, "score": 1.0, "_job_version": "x"}, allow_direct_insert=True)


def test_insert_from_query(populated):
    Subject, SubjectCopy = populated["Subject"], populated["SubjectCopy"]
    Subject.insert([{"subject_id": 1, "species": "mouse"}, {"subject_id": 2, "species": "rat"}])
    source_prov = {r["subject_id"]: r["_prov"] for r in Subject.unhide("_prov").to_dicts()}

    # an unhidden source shows _prov, a hidden attribute of the target
    with pytest.raises(DataJointError, match="`_prov` is a hidden attribute of SubjectCopy"):
        SubjectCopy.insert(Subject.unhide())
    # skipped as a column, carried as the source's record
    SubjectCopy.insert(Subject.unhide() & {"subject_id": 1}, ignore_extra_fields=True)
    # a table source carries it too
    SubjectCopy.insert(Subject & {"subject_id": 2})
    copied = {r["subject_id"]: r["_prov"] for r in SubjectCopy.unhide("_prov").to_dicts()}
    assert copied == source_prov

    # a projected source does not carry it
    SubjectCopy.delete_quick()
    SubjectCopy.insert(Subject.proj(...))
    assert all(r["_prov"] is None for r in SubjectCopy.unhide("_prov").to_dicts())
    SubjectCopy.delete_quick()
    SubjectCopy.insert(Subject.unhide().proj("species"))
    assert all(r["_prov"] is None for r in SubjectCopy.unhide("_prov").to_dicts())
    # nor does a query that shows `_prov`, built from an unhidden table: a projection
    # that keeps it, or a union; with ignore_extra_fields the column is skipped
    for source in (
        Subject.unhide().proj(...),
        Subject.unhide() + (Subject & {"subject_id": 2}).proj(),
    ):
        assert "_prov" in source.heading.names
        SubjectCopy.delete_quick()
        SubjectCopy.insert(source, ignore_extra_fields=True)
        assert len(SubjectCopy()) == 2
        assert all(r["_prov"] is None for r in SubjectCopy.unhide("_prov").to_dicts())


def test_update1_refuses_hidden_attributes(populated):
    Subject = populated["Subject"]
    Subject.insert1({"subject_id": 1, "species": "mouse"})
    for table in (Subject, Subject.unhide()):
        with pytest.raises(DataJointError, match="update1 never writes them"):
            table.update1({"subject_id": 1, "_prov": None})
    Subject.unhide().update1({"subject_id": 1, "species": "rat"})
    assert Subject.fetch1("species") == "rat"
    assert Subject.unhide("_prov").fetch1("_prov") is not None


# --- tables declared before 2.3.4 -------------------------------------------------


def test_nullable_job_version_on_an_older_table(populated):
    """Tables declared before 2.3.4 have `_job_version` nullable, and rows may hold NULL."""
    Analysis = populated["Analysis"]
    a = Analysis()
    column = _q(a, "_job_version")
    if a.connection.adapter.backend == "mysql":
        a.connection.query(f"ALTER TABLE {a.full_table_name} MODIFY {column} varchar(64) NULL")
    else:
        a.connection.query(f"ALTER TABLE {a.full_table_name} ALTER COLUMN {column} DROP NOT NULL")
        a.connection.query(f"ALTER TABLE {a.full_table_name} ALTER COLUMN {column} DROP DEFAULT")
    a.connection.query(f"UPDATE {a.full_table_name} SET {column}=NULL WHERE {_q(a, 'rec_id')}=4")
    Analysis.heading.__init__(table_info=Analysis.heading.table_info)  # reload the heading
    unhidden = Analysis.unhide("_job_version")
    assert unhidden.heading["_job_version"].nullable
    assert (unhidden & {"rec_id": 4}).fetch1("_job_version") is None
    assert (unhidden & {"_job_version": None}).to_arrays("rec_id").tolist() == [4]
    assert sorted((unhidden & "_job_version IS NOT NULL").to_arrays("rec_id")) == [1, 2, 3]
    # still a seed
    assert dj.Diagram.cascade(unhidden & {"_job_version": None}).counts()[a.full_table_name] == 1
