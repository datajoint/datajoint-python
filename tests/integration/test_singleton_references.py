"""
References to singleton tables.

A singleton table declares no primary key of its own, so it holds at most one
row, keyed by the hidden ``_singleton`` attribute. A reference to it inherits
that hidden attribute: the child depends on the one row without naming it.
"""

import pytest

import datajoint as dj


@pytest.fixture
def schema_singleton_refs(connection_by_backend, db_creds_by_backend):
    schema = dj.Schema(
        f"djtest_singleton_refs_{db_creds_by_backend['backend']}",
        connection=connection_by_backend,
        create_schema=True,
    )
    yield schema
    schema.drop(prompt=False)


def declare_tables(schema):
    """Declare the tables used by the tests and return them by name."""

    @schema
    class Settings(dj.Lookup):
        definition = """
        # the one row of analysis settings
        ---
        level : int32
        """

    @schema
    class Mode(dj.Lookup):
        definition = """
        ---
        mode : varchar(16)
        """

    @schema
    class Subject(dj.Entry):
        definition = """
        subject : int32
        """

    @schema
    class Run(dj.Entry):
        definition = """
        -> Settings
        run : int32
        ---
        note = "" : varchar(32)
        """

    @schema
    class Tagged(dj.Entry):
        definition = """
        tag : varchar(16)
        ---
        -> Settings
        """

    @schema
    class Pinned(dj.Entry):
        definition = """
        -> Settings
        ---
        value : int32
        """

    @schema
    class Both(dj.Entry):
        definition = """
        -> Settings
        -> Mode
        item : int32
        """

    @schema
    class Result(dj.Computed):
        definition = """
        -> Subject
        -> Settings
        ---
        score : float64
        """

        def make(self, key):
            level = Settings.fetch1("level")
            self.insert1({**key, "score": key["subject"] * level})

    @schema
    class Summary(dj.Computed):
        definition = """
        -> Settings
        ---
        total : int32
        """

        def make(self, key):
            self.insert1({**key, "total": 2 * Settings.fetch1("level")})

    @schema
    class Single(dj.Lookup):
        definition = """
        ---
        value : int32
        """

        class Item(dj.Part):
            definition = """
            -> master
            item : int32
            """

    # Tables below a reference to a singleton table inherit its hidden key too.
    @schema
    class Trial(dj.Entry):
        definition = """
        -> Run
        trial : int32
        """

    @schema
    class RunNote(dj.Entry):
        definition = """
        note_id : int32
        ---
        -> Run
        """

    @schema
    class RunCopy(dj.Entry):
        definition = """
        -> Run.proj(source_run="run")
        copy : int32
        """

    @schema
    class ItemNote(dj.Entry):
        definition = """
        -> Single.Item
        ---
        text : varchar(32)
        """

    @schema
    class Score(dj.Computed):
        definition = """
        -> Result
        ---
        doubled : float64
        """

        def make(self, key):
            self.insert1({**key, "doubled": 2 * (Result & key).fetch1("score")})

    return dict(
        Settings=Settings(),
        Mode=Mode(),
        Subject=Subject(),
        Run=Run(),
        Tagged=Tagged(),
        Pinned=Pinned(),
        Both=Both(),
        Result=Result(),
        Summary=Summary(),
        Single=Single(),
        Trial=Trial(),
        RunNote=RunNote(),
        RunCopy=RunCopy(),
        ItemNote=ItemNote(),
        Score=Score(),
    )


def all_attributes(table):
    """The table's attributes, hidden ones included."""
    table.heading.attributes  # load the heading  # noqa: B018
    return table.heading._attributes


@pytest.fixture
def tables(schema_singleton_refs):
    return declare_tables(schema_singleton_refs)


def test_reference_inherits_the_hidden_key(tables):
    Run, Tagged, Pinned, Both = (tables[n] for n in ("Run", "Tagged", "Pinned", "Both"))
    for table in (Run, Tagged, Pinned, Both):
        assert "_singleton" in all_attributes(table)
        assert "_singleton" not in table.heading.names
    assert Run.heading.primary_key == ["run"]
    assert all_attributes(Run)["_singleton"].in_key
    assert not all_attributes(Tagged)["_singleton"].in_key
    assert Pinned.heading.primary_key == []
    assert all_attributes(Pinned)["_singleton"].in_key
    assert Both.heading.primary_key == ["item"]
    assert [n for n, a in all_attributes(Both).items() if a.in_key] == ["_singleton", "item"]


def test_insert_and_fetch(tables):
    Settings, Run, Tagged, Pinned, Both, Mode = (tables[n] for n in ("Settings", "Run", "Tagged", "Pinned", "Both", "Mode"))
    Settings.insert1({"level": 3})
    Mode.insert1({"mode": "fast"})
    Run.insert([{"run": 1, "note": ""}, {"run": 2, "note": "b"}])
    Run.insert1({"run": 3})
    Tagged.insert1({"tag": "a"})
    Pinned.insert1({"value": 7})
    Both.insert1({"item": 1})
    assert sorted(Run.fetch("run")) == [1, 2, 3]
    assert all("_singleton" not in row for row in Run.to_dicts())
    assert Tagged.to_dicts() == [{"tag": "a"}]
    assert Pinned.fetch1() == {"value": 7}
    assert Both.to_dicts() == [{"item": 1}]

    # A child of a singleton table is itself a singleton when that is its whole key.
    with pytest.raises(dj.errors.DuplicateError):
        Pinned.insert1({"value": 8})
    Pinned.insert1({"value": 8}, skip_duplicates=True)
    Settings.insert1({"level": 4}, skip_duplicates=True)
    assert Pinned.fetch1("value") == 7
    assert Settings.fetch1("level") == 3
    Pinned.update1({"value": 9})
    Run.update1({"run": 3, "note": "c"})
    assert Pinned.fetch1("value") == 9
    assert (Run & "run = 3").fetch1("note") == "c"

    # Insert from the child's own rows and from a query expression.
    Run.delete_quick()
    Run.insert([{"run": 1}, {"run": 2}])
    rows = (Run & "run = 1").to_dicts()
    Run.delete_quick()
    Run.insert(rows)
    Run.insert((Both & "item = 1").proj(run="item", note="'from query'"), skip_duplicates=True)
    Both.insert1({"item": 5})
    Run.insert((Both & "item = 5").proj(run="item", note="'from query'"))
    assert Run.to_dicts(order_by="run") == [{"run": 1, "note": ""}, {"run": 5, "note": "from query"}]


def test_insert_requires_the_parent_row(tables):
    Run, Pinned = tables["Run"], tables["Pinned"]
    with pytest.raises(dj.errors.IntegrityError):
        Run.insert1({"run": 1})
    with pytest.raises(dj.errors.IntegrityError):
        Pinned.insert1({"value": 1})


def test_describe_writes_the_reference(tables):
    Settings, Run, Tagged, Pinned, Both, Mode = (tables[n] for n in ("Settings", "Run", "Tagged", "Pinned", "Both", "Mode"))
    context = dict(Settings=type(Settings), Mode=type(Mode))
    assert Run.describe(context=context).split("\n")[:3] == [
        "-> Settings",
        "run                  : int32                        ",
        "---",
    ]
    assert Tagged.describe(context=context).split("\n")[2] == "-> Settings"
    assert Pinned.describe(context=context).split("\n")[:2] == ["-> Settings", "---"]
    both = Both.describe(context=context)
    assert both.startswith("-> Settings\n-> Mode\n")
    assert "_singleton" not in both


def test_dependencies_and_diagram(tables, schema_singleton_refs):
    Settings, Run, Tagged, Single = (tables[n] for n in ("Settings", "Run", "Tagged", "Single"))
    children = Settings.children(primary=None)
    assert Run.full_table_name in children
    assert Tagged.full_table_name in children
    assert Run.full_table_name in Settings.children(primary=True)
    assert Tagged.full_table_name in Settings.children(primary=False)
    assert Single.full_table_name in Single.Item.parents()
    assert set(tables["Both"].parents()) == {Settings.full_table_name, tables["Mode"].full_table_name}
    diagram = dj.Diagram(schema_singleton_refs)
    assert diagram.has_edge(Settings.full_table_name, Run.full_table_name)
    assert diagram.has_edge(Settings.full_table_name, Tagged.full_table_name)


def test_joins_and_restrictions(tables):
    Settings, Run = tables["Settings"], tables["Run"]
    Settings.insert1({"level": 3})
    Run.insert([{"run": 1}, {"run": 2}])
    joined = (Run * Settings).to_dicts(order_by="run")
    assert joined == [{"run": 1, "note": "", "level": 3}, {"run": 2, "note": "", "level": 3}]
    assert len(Run & Settings.proj()) == 2
    assert len(Run - Settings) == 0
    assert len(Run & (Settings & "level = 4")) == 0
    assert len(Run - (Settings & "level = 4")) == 2


def test_cascade_delete_and_drop(tables, schema_singleton_refs):
    Settings, Mode, Run, Tagged, Pinned, Both = (tables[n] for n in ("Settings", "Mode", "Run", "Tagged", "Pinned", "Both"))
    Settings.insert1({"level": 3})
    Mode.insert1({"mode": "fast"})
    Run.insert([{"run": 1}, {"run": 2}])
    Tagged.insert([{"tag": "a"}])
    Pinned.insert1({"value": 7})
    Both.insert1({"item": 1})

    # A restriction that selects nothing deletes nothing downstream.
    (Settings & "level = 4").delete(prompt=False)
    assert len(Run) == 2
    counts = dj.Diagram.cascade(Settings & "level = 4").counts()
    assert counts[Settings.full_table_name] == 0
    assert counts[Run.full_table_name] == 0

    counts = dj.Diagram.cascade(Settings).counts()
    assert counts[Settings.full_table_name] == 1
    assert counts[Run.full_table_name] == 2
    assert counts[Tagged.full_table_name] == 1
    assert counts[Pinned.full_table_name] == 1
    assert counts[Both.full_table_name] == 1

    Mode.delete(prompt=False)
    assert len(Both) == 0 and len(Run) == 2
    (Settings & "level = 3").delete(prompt=False)
    for table in (Settings, Run, Tagged, Pinned):
        assert len(table) == 0

    Settings.drop(prompt=False)
    assert not Run.is_declared
    assert not Tagged.is_declared
    assert Mode.is_declared


def test_part_of_a_singleton_master(tables):
    Single = tables["Single"]
    Single.insert1({"value": 1})
    Single.Item.insert([{"item": 1}, {"item": 2}])
    assert Single.Item.to_dicts(order_by="item") == [{"item": 1}, {"item": 2}]
    with pytest.raises(dj.DataJointError):
        Single.Item.delete(prompt=False)
    Single.Item.delete(prompt=False, part_integrity="cascade")
    assert len(Single) == 0 and len(Single.Item()) == 0
    Single.insert1({"value": 1})
    Single.Item.insert1({"item": 1})
    Single.delete(prompt=False)
    assert len(Single.Item()) == 0


def test_populate(tables):
    Settings, Subject, Result, Summary = (tables[n] for n in ("Settings", "Subject", "Result", "Summary"))
    Subject.insert([{"subject": 1}, {"subject": 2}])
    Result.populate()
    assert len(Result) == 0  # no settings yet
    Settings.insert1({"level": 3})
    assert len(Result.key_source) == 2
    Result.populate()
    assert Result.to_dicts(order_by="subject") == [{"subject": 1, "score": 3.0}, {"subject": 2, "score": 6.0}]
    assert Summary.progress() == (1, 1)
    Summary.populate(reserve_jobs=True)
    assert Summary.fetch1() == {"total": 6}
    assert Summary.progress() == (0, 1)
    assert len(Summary.key_source - Summary) == 0
    assert Result.progress() == (0, 2)


def test_query_without_attributes(tables):
    """A singleton table projected onto its hidden key has no attributes but still has its row."""
    Settings = tables["Settings"]
    assert Settings.proj().to_dicts() == []
    Settings.insert1({"level": 3})
    assert Settings.proj().to_dicts() == [{}]
    assert Settings.proj().keys() == [{}]
    assert len(Settings.proj().to_arrays()) == 1
    assert len(Settings.proj()) == 1


def test_alter_a_child(tables):
    Settings, Run = tables["Settings"], tables["Run"]
    Settings.insert1({"level": 3})
    Run.insert1({"run": 1})
    Run.definition = """
    -> Settings
    run : int32
    ---
    note = "" : varchar(32)
    flag = 0 : int32
    """
    Run.alter(prompt=False, context=dict(Settings=type(Settings)))
    assert Run.to_dicts() == [{"run": 1, "note": "", "flag": 0}]
    assert "_singleton" in all_attributes(Run)


def test_nullable_reference_is_refused(schema_singleton_refs, tables):
    Settings = tables["Settings"]
    run = type("Loose", (dj.Entry,), {"definition": "run : int32\n---\n-> [nullable] Settings"})
    with pytest.raises(dj.DataJointError, match="cannot be nullable") as error:
        schema_singleton_refs(run, context={"Settings": type(Settings)})
    assert "#settings" in str(error.value)
    assert "loose" not in schema_singleton_refs.list_tables()


def test_projected_reference(schema_singleton_refs, tables):
    Settings = tables["Settings"]
    projected = type("Projected", (dj.Entry,), {"definition": "-> Settings.proj()\nrun : int32"})
    schema_singleton_refs(projected, context={"Settings": type(Settings)})
    assert projected.heading.primary_key == ["run"]
    assert all_attributes(projected)["_singleton"].in_key


def test_unique_reference(schema_singleton_refs, tables):
    Settings = tables["Settings"]
    unique = type("Chosen", (dj.Entry,), {"definition": "run : int32\n---\n-> [unique] Settings"})
    schema_singleton_refs(unique, context={"Settings": type(Settings)})
    assert unique().describe(context={"Settings": type(Settings)}).split("\n")[2] == "-> [unique] Settings"
    Settings.insert1({"level": 3})
    unique.insert1({"run": 1})
    with pytest.raises(dj.errors.DuplicateError):
        unique.insert1({"run": 2})


def test_renaming_the_hidden_key_is_refused(schema_singleton_refs, tables):
    Settings = tables["Settings"]
    renamed = type("Renamed", (dj.Entry,), {"definition": "-> Settings.proj(cfg='_singleton')\nrun : int32"})
    with pytest.raises(dj.DataJointError, match="_singleton"):
        schema_singleton_refs(renamed, context={"Settings": type(Settings)})


def declared_key(table):
    """The primary key as declared, hidden attributes included."""
    return [name for name, attr in all_attributes(table).items() if attr.in_key]


def test_grandchildren_inherit_the_hidden_key(tables):
    Trial, RunNote, RunCopy, ItemNote = (tables[n] for n in ("Trial", "RunNote", "RunCopy", "ItemNote"))
    assert declared_key(Trial) == ["_singleton", "run", "trial"]
    assert Trial.heading.primary_key == ["run", "trial"]
    assert declared_key(RunNote) == ["note_id"]
    assert not all_attributes(RunNote)["_singleton"].in_key
    assert declared_key(RunCopy) == ["_singleton", "source_run", "copy"]
    assert declared_key(ItemNote) == ["_singleton", "item"]
    assert tables["Run"].full_table_name in Trial.parents()
    assert tables["Run"].full_table_name in RunCopy.parents()


def test_grandchildren_insert_fetch_and_join(tables):
    Settings, Run, Trial, RunNote, RunCopy = (tables[n] for n in ("Settings", "Run", "Trial", "RunNote", "RunCopy"))
    Single, ItemNote = tables["Single"], tables["ItemNote"]
    Settings.insert1({"level": 3})
    Run.insert([{"run": 1}, {"run": 2}])
    Trial.insert([{"run": 1, "trial": 1}, {"run": 1, "trial": 2}, {"run": 2, "trial": 1}])
    RunNote.insert1({"note_id": 1, "run": 2})
    RunCopy.insert1({"source_run": 1, "copy": 1})
    Single.insert1({"value": 1})
    Single.Item.insert1({"item": 4})
    ItemNote.insert1({"item": 4, "text": "x"})
    with pytest.raises(dj.errors.IntegrityError):
        Trial.insert1({"run": 3, "trial": 1})
    with pytest.raises(dj.errors.IntegrityError):
        ItemNote.insert1({"item": 5, "text": "y"})
    assert Trial.to_dicts(order_by=("run", "trial"))[0] == {"run": 1, "trial": 1}
    assert RunNote.fetch1() == {"note_id": 1, "run": 2}
    assert ItemNote.fetch1() == {"item": 4, "text": "x"}
    assert len(Trial * Run) == 3
    assert len(Run & Trial) == 2 and len(Run - RunNote) == 1
    assert len(Trial & (Run & "run = 2")) == 1
    assert (RunCopy * Run.proj(source_run="run")).fetch1("copy") == 1
    Trial.insert1({"run": 2, "trial": 1}, skip_duplicates=True)
    assert len(Trial) == 3


def test_grandchildren_describe_and_alter(tables):
    Settings, Run, Trial, RunNote, RunCopy = (tables[n] for n in ("Settings", "Run", "Trial", "RunNote", "RunCopy"))
    context = dict(Run=type(Run), Settings=type(Settings))
    assert Trial.describe(context=context).split("\n")[:2] == [
        "-> Run",
        "trial                : int32                        ",
    ]
    assert RunNote.describe(context=context).split("\n")[2] == "-> Run"
    assert RunCopy.describe(context=context).split("\n")[0] == '-> Run.proj(source_run="run")'
    Settings.insert1({"level": 3})
    Run.insert1({"run": 1})
    Trial.insert1({"run": 1, "trial": 1})
    Trial.definition = """
    -> Run
    trial : int32
    ---
    quality = 0 : int32
    """
    Trial.alter(prompt=False, context=context)
    assert Trial.to_dicts() == [{"run": 1, "trial": 1, "quality": 0}]
    assert declared_key(Trial) == ["_singleton", "run", "trial"]


def test_nullable_reference_to_a_grandparent_is_refused(schema_singleton_refs, tables):
    Run = tables["Run"]
    loose = type("LooseRun", (dj.Entry,), {"definition": "id : int32\n---\n-> [nullable] Run"})
    with pytest.raises(dj.DataJointError, match="cannot be nullable") as error:
        schema_singleton_refs(loose, context={"Run": type(Run)})
    assert Run.full_table_name in str(error.value)
    assert "loose_run" not in schema_singleton_refs.list_tables()


def test_grandchildren_cascade_and_populate(tables):
    Settings, Subject, Run, Trial, RunNote = (tables[n] for n in ("Settings", "Subject", "Run", "Trial", "RunNote"))
    Result, Score = tables["Result"], tables["Score"]
    Settings.insert1({"level": 3})
    Subject.insert([{"subject": 1}, {"subject": 2}])
    Run.insert([{"run": 1}, {"run": 2}])
    Trial.insert([{"run": 1, "trial": 1}, {"run": 2, "trial": 1}])
    RunNote.insert1({"note_id": 1, "run": 2})
    Result.populate()
    assert Score.progress() == (2, 2)
    Score.populate(reserve_jobs=True)
    assert Score.to_dicts(order_by="subject") == [{"subject": 1, "doubled": 6.0}, {"subject": 2, "doubled": 12.0}]
    assert Score.progress() == (0, 2)

    counts = dj.Diagram.cascade(Run & "run = 2").counts()
    assert counts[Trial.full_table_name] == 1
    assert counts[RunNote.full_table_name] == 1
    (Run & "run = 2").delete(prompt=False)
    assert Trial.to_dicts() == [{"run": 1, "trial": 1}] and len(RunNote) == 0

    counts = dj.Diagram.cascade(Settings).counts()
    assert counts[Trial.full_table_name] == 1
    assert counts[Score.full_table_name] == 2
    Settings.delete(prompt=False)
    for table in (Run, Trial, Result, Score):
        assert len(table) == 0


def test_aggregation_by_a_singleton_table(tables):
    Settings, Run, Pinned = tables["Settings"], tables["Run"], tables["Pinned"]
    # No settings row: grouping by the empty singleton table gives no rows.
    assert Settings.aggr(Run, n="count(run)").to_dicts() == []
    assert len(Settings.aggr(Run, n="count(run)")) == 0
    Settings.insert1({"level": 3})
    assert Settings.aggr(Run, n="count(run)").to_dicts() == [{"n": 0}]
    assert (Settings & "level = 4").aggr(Run, n="count(run)").to_dicts() == []
    Run.insert([{"run": 1}, {"run": 2}])
    assert Settings.aggr(Run, n="count(run)").to_dicts() == [{"n": 2}]
    assert Settings.aggr(Run, n="count(run)", exclude_nonmatching=True).to_dicts() == [{"n": 2}]
    assert (Settings.aggr(Run, n="count(run)") & "n > 1").to_dicts() == [{"n": 2}]
    assert (Settings.aggr(Run, n="count(run)") & "n > 2").to_dicts() == []
    assert Pinned.aggr(Run, n="count(run)", exclude_nonmatching=True).to_dicts() == []
    Pinned.insert1({"value": 7})
    assert Pinned.aggr(Run, n="count(run)").to_dicts() == [{"n": 2}]
    # dj.U() still treats the whole input as one group, even an empty one.
    assert dj.U().aggr(Run & "run > 5", n="count(*)").to_dicts() == [{"n": 0}]
