"""
References to singleton tables.

A singleton table's primary key is empty, so it holds one row or none; its
empty key is stored in the hidden attribute ``_singleton``. A reference to it,
``-> Settings``, is declared among the secondary attributes, where every row of
the child references the one row. It is stored in a hidden attribute named
after the referenced table (``_settings``) and never becomes part of a key.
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
        run : int32
        ---
        -> Settings
        note = "" : varchar(32)
        """

    @schema
    class Trial(dj.Entry):
        definition = """
        -> Run
        trial : int32
        """

    @schema
    class Both(dj.Entry):
        definition = """
        item : int32
        ---
        -> Settings
        -> Mode
        """

    @schema
    class Pinned(dj.Entry):
        definition = """
        # one row, which depends on the settings
        ---
        -> Settings
        value : int32
        """

    @schema
    class PinnedNote(dj.Entry):
        definition = """
        note_id : int32
        ---
        -> Pinned
        """

    @schema
    class Result(dj.Compute):
        definition = """
        -> Subject
        ---
        -> Settings
        score : float64
        """

        def make(self, key):
            self.insert1({**key, "score": 2.0 * key["subject"]})

    @schema
    class Single(dj.Lookup):
        definition = """
        ---
        value : int32
        """

        class Item(dj.Part):
            definition = """
            item : int32
            ---
            -> master
            """

    return dict(
        Settings=Settings(),
        Mode=Mode(),
        Subject=Subject(),
        Run=Run(),
        Trial=Trial(),
        Both=Both(),
        Pinned=Pinned(),
        PinnedNote=PinnedNote(),
        Result=Result(),
        Single=Single(),
    )


def all_attributes(table):
    """The table's attributes, hidden ones included."""
    table.heading.attributes  # load the heading  # noqa: B018
    return table.heading._attributes


def declared_key(table):
    """The table's primary key as declared, hidden attributes included."""
    return [name for name, attr in all_attributes(table).items() if attr.in_key]


@pytest.fixture
def tables(schema_singleton_refs):
    return declare_tables(schema_singleton_refs)


def context_of(tables):
    return {name: type(table) for name, table in tables.items()}


def declare(schema, tables, name, definition, tier=dj.Entry):
    table = type(name, (tier,), {"definition": definition})
    schema(table, context=context_of(tables))
    return table


def test_reference_is_stored_in_a_hidden_secondary_attribute(tables):
    Run, Both, Pinned, PinnedNote, Result = (tables[n] for n in ("Run", "Both", "Pinned", "PinnedNote", "Result"))
    assert Run.primary_key == ["run"]
    assert declared_key(Run) == ["run"]
    settings = all_attributes(Run)["_settings"]
    assert not settings.in_key and not settings.nullable and settings.is_hidden
    assert "_settings" not in Run.heading.names
    assert "_singleton" not in all_attributes(Run)

    # Each singleton table referenced has its own attribute and foreign key.
    assert {"_settings", "_mode"} <= set(all_attributes(Both))
    assert declared_key(Both) == ["item"]
    assert len(Both.parents()) == 2

    # A table with an empty primary key that references a singleton table is a singleton too.
    assert Pinned.primary_key == []
    assert declared_key(Pinned) == ["_singleton"]
    assert not all_attributes(Pinned)["_settings"].in_key
    assert "_pinned" in all_attributes(PinnedNote) and declared_key(PinnedNote) == ["note_id"]

    assert declared_key(Result) == ["subject"]
    assert not all_attributes(Result)["_settings"].in_key


def test_grandchildren_have_nothing_from_the_singleton(tables):
    Trial, Run, Settings = tables["Trial"], tables["Run"], tables["Settings"]
    assert declared_key(Trial) == ["run", "trial"]
    assert not any(name.startswith("_settings") for name in all_attributes(Trial))
    assert Trial.parents() == [Run.full_table_name]
    assert Settings.full_table_name not in Trial.parents()


@pytest.mark.parametrize(
    "definition, message",
    [
        ("-> Settings\nrun : int32", "below the"),
        ("---\n-> Settings\nrun : int32\n-> Settings", "referenced twice"),
        ("run : int32\n---\n-> [nullable] Settings", "cannot be nullable"),
        ("run : int32\n---\n-> [unique] Settings", "empty primary key"),
        ("run : int32\n---\n-> Settings.proj()", "nothing to rename"),
        ("run : int32\n---\n-> Settings.proj(lvl='level')", "nothing to rename"),
        ("run : int32\n---\n-> Settings.proj('level')", "nothing to rename"),
        ("-> [nullable] Settings\nrun : int32", "cannot be nullable"),
    ],
)
def test_refused_references(schema_singleton_refs, tables, definition, message):
    with pytest.raises(dj.DataJointError, match=message) as error:
        declare(schema_singleton_refs, tables, "Refused", definition)
    assert "Settings is a singleton table" in str(error.value)
    assert "refused" not in schema_singleton_refs.list_tables()


@pytest.mark.parametrize("parent", ["Singleton", "JobStartTime", "JobDuration", "JobVersion", "Prov"])
@pytest.mark.parametrize("tier", [dj.Entry, dj.Compute])
def test_reserved_attribute_names_are_refused(schema_singleton_refs, parent, tier):
    # A reference to a singleton table named Singleton would be stored in `_singleton`,
    # the hidden key of a table with an empty primary key; JobStartTime in the job
    # metadata column `_job_start_time`; and so on.
    singleton = type(parent, (dj.Lookup,), {"definition": "---\nvalue : int32"})
    schema_singleton_refs(singleton, context={})
    definition = "---\n-> Parent\nv : int32" if tier is dj.Entry else "-> Parent\n---\nv : int32"
    context = {"Parent": singleton}
    if tier is dj.Compute:
        source = type("Source", (dj.Lookup,), {"definition": "s : int32"})
        schema_singleton_refs(source, context={})
        context["Source"] = source
        definition = "-> Source\n---\n-> Parent\nv : int32"
    child = type("Child", (tier,), {"definition": definition})
    with pytest.raises(dj.DataJointError, match="reserves for its own use"):
        schema_singleton_refs(child, context=context)
    assert "child" not in schema_singleton_refs.list_tables()
    assert "__child" not in schema_singleton_refs.list_tables()


def test_singleton_child_with_only_a_reference(schema_singleton_refs, tables):
    # A table whose only attribute is the reference gets its row from defaults alone.
    Settings = tables["Settings"]
    Flag = declare(schema_singleton_refs, tables, "Flag", "---\n-> Settings")
    Settings.insert1({"level": 1})
    Flag.insert1({})
    Flag.insert1({}, skip_duplicates=True)
    assert len(Flag()) == 1
    with pytest.raises(dj.errors.DuplicateError):
        Flag.insert1({})
    (Settings & "level = 1").delete(prompt=False)
    assert len(Flag()) == 0


def test_two_singleton_tables_with_one_name_are_refused(schema_singleton_refs, tables):
    # An Entry table named Settings is `settings`; the Lookup is `#settings`. Both
    # references would be stored in `_settings`.
    other = type("Settings", (dj.Entry,), {"definition": "---\nflag : int32"})
    schema_singleton_refs(other, context={})
    context = dict(Lookup=type(tables["Settings"]), Other=other)
    clash = type("Clash", (dj.Entry,), {"definition": "run : int32\n---\n-> Lookup\n-> Other"})
    with pytest.raises(dj.DataJointError, match="_settings"):
        schema_singleton_refs(clash, context=context)


def test_part_of_a_singleton_master(schema_singleton_refs, tables):
    Single = tables["Single"]
    # A part reaches its master through a chain of required foreign keys, in its
    # primary key or among its secondary attributes, so a part of a singleton
    # master is an ordinary part: a required `-> master` below `---` and a primary
    # key of its own. `-> master` above `---` is refused like any primary
    # reference to a singleton table.
    with pytest.raises(dj.DataJointError, match="below the"):

        @schema_singleton_refs
        class Other(dj.Lookup):
            definition = """
            ---
            value : int32
            """

            class Item(dj.Part):
                definition = """
                -> master
                item : int32
                """

    assert declared_key(Single.Item) == ["item"]
    assert "_single" in all_attributes(Single.Item)
    with pytest.raises(dj.errors.IntegrityError, match="singleton table"):
        Single.Item.insert1({"item": 1})
    Single.insert1({"value": 1})
    Single.Item.insert([{"item": 1}, {"item": 2}])
    assert Single.Item.to_dicts(order_by="item") == [{"item": 1}, {"item": 2}]
    assert Single.Item.describe(context=context_of(tables)).split("\n")[:3] == [
        "item                 : int32                        ",
        "---",
        "-> Single",
    ]

    # Parts are deleted with their master, and not alone unless asked.
    with pytest.raises(dj.DataJointError, match="before its master"):
        (Single.Item & "item = 1").delete(prompt=False, part_integrity="enforce")
    assert Single.cascade().counts()[Single.Item.full_table_name] == 2
    # A part row lifts to the master's one row, which brings its other part rows.
    lifted = (Single.Item & "item = 1").cascade().counts()
    assert lifted[Single.full_table_name] == 1 and lifted[Single.Item.full_table_name] == 2
    alone = (Single.Item & "item = 1").cascade(part_integrity="ignore").counts()
    assert alone.get(Single.full_table_name, 0) == 0 and alone[Single.Item.full_table_name] == 1
    traced = (Single.Item & "item = 1").trace().counts()
    assert traced[Single.full_table_name] == 1 and traced[Single.Item.full_table_name] == 2
    (Single.Item & "item = 1").delete(prompt=False)
    assert len(Single) == 0 and len(Single.Item()) == 0
    Single.insert1({"value": 1})
    Single.Item.insert1({"item": 1})
    Single.delete(prompt=False)
    assert len(Single.Item()) == 0


def test_part_of_a_singleton_master_through_another_part(schema_singleton_refs):
    """A part may reach a singleton master through another part's required reference."""

    @schema_singleton_refs
    class Rig(dj.Lookup):
        definition = """
        ---
        name : varchar(16)
        """

        class Channel(dj.Part):
            definition = """
            channel : int32
            ---
            -> master
            """

        class Gain(dj.Part):
            definition = """
            -> Rig.Channel
            setting : int32
            ---
            gain : float64
            """

    assert declared_key(Rig.Gain) == ["channel", "setting"]
    Rig.insert1({"name": "a"})
    Rig.Channel.insert([{"channel": 1}, {"channel": 2}])
    Rig.Gain.insert([{"channel": 1, "setting": 0, "gain": 1.0}, {"channel": 2, "setting": 0, "gain": 2.0}])
    with pytest.raises(dj.DataJointError, match="before its master"):
        (Rig.Gain & "channel = 1").delete(prompt=False, part_integrity="enforce")
    lifted = (Rig.Gain & "channel = 1").cascade().counts()
    assert lifted[Rig.full_table_name] == 1
    assert lifted[Rig.Channel.full_table_name] == 2 and lifted[Rig.Gain.full_table_name] == 2
    (Rig.Gain & "channel = 1").delete(prompt=False)
    assert len(Rig()) == 0 and len(Rig.Channel()) == 0 and len(Rig.Gain()) == 0


def test_parts_of_a_singleton_master_reach_its_one_row_by_every_chain(schema_singleton_refs):
    """
    A singleton master has one entry, which every chain of a part reaches, so a part
    may reference the master and its other parts in any combination.
    """

    @schema_singleton_refs
    class Rig(dj.Lookup):
        definition = """
        ---
        name : varchar(16)
        """

        class Segment(dj.Part):
            definition = """
            segment : int32
            ---
            -> master
            """

        class Label(dj.Part):
            definition = """
            label : int32
            ---
            -> master
            """

        class Mark(dj.Part):
            definition = """
            x : int32
            ---
            -> master
            -> Rig.Segment
            """

        class Pair(dj.Part):
            definition = """
            -> Rig.Label
            -> Rig.Segment
            """

        class Note(dj.Part):
            definition = """
            -> Rig.Label
            ---
            -> master
            """

    Rig.insert1({"name": "a"})
    Rig.Segment.insert1({"segment": 1})
    Rig.Label.insert1({"label": 1})
    Rig.Mark.insert1({"x": 1, "segment": 1})
    Rig.Pair.insert1({"label": 1, "segment": 1})
    Rig.Note.insert1({"label": 1})
    counts = (Rig.Pair & "label = 1").cascade().counts()
    assert counts[Rig.full_table_name] == 1
    for part in (Rig.Segment, Rig.Label, Rig.Mark, Rig.Pair, Rig.Note):
        assert counts[part.full_table_name] == 1, part.full_table_name
    (Rig.Pair & "label = 1").delete(prompt=False)
    for table in (Rig, Rig.Segment, Rig.Label, Rig.Mark, Rig.Pair, Rig.Note):
        assert len(table()) == 0


def test_bounded_expansion_over_a_singleton_master_group(schema_singleton_refs):
    """
    max_steps counts the foreign keys from the seed to a row; the foreign keys
    between a master and its parts cost no step, here for a singleton master.
    """

    @schema_singleton_refs
    class Operator(dj.Lookup):
        definition = """
        operator : int32
        """

    @schema_singleton_refs
    class Rig(dj.Lookup):
        definition = """
        ---
        name : varchar(16)
        """

        class Segment(dj.Part):
            definition = """
            segment : int32
            ---
            -> master
            -> Operator
            """

        class Mark(dj.Part):
            definition = """
            x : int32
            ---
            -> master
            -> Rig.Segment
            """

    @schema_singleton_refs
    class Use(dj.Entry):
        definition = """
        -> Rig.Mark
        use : int32
        """

    @schema_singleton_refs
    class Review(dj.Entry):
        definition = """
        -> Use
        """

    Operator.insert1({"operator": 1})
    Rig.insert1({"name": "a"})
    Rig.Segment.insert1({"segment": 1, "operator": 1})
    Rig.Mark.insert1({"x": 1, "segment": 1})
    Use.insert1({"x": 1, "use": 1})
    Review.insert1({"x": 1, "use": 1})
    group = [Rig, Rig.Segment, Rig.Mark]

    def reached(seed, direction, steps):
        counts = dj.Diagram.expand(seed, direction, max_steps=steps).counts()
        return {name for name, n in counts.items() if n}

    def names(*tables):
        return {table.full_table_name for table in tables}

    # Down from the operator: one step reaches the segment, which brings the whole group.
    assert reached(Operator(), "down", 0) == names(Operator)
    assert reached(Operator(), "down", 1) == names(Operator, *group)
    assert reached(Operator(), "down", 2) == names(Operator, *group, Use)
    assert reached(Operator(), "down", 3) == names(Operator, *group, Use, Review)
    # A part as the seed brings its group at no cost.
    assert reached(Rig.Mark(), "down", 0) == names(*group)
    assert reached(Rig.Mark(), "down", 1) == names(*group, Use)
    # Up from the review: the second step reaches the mark and its group, the third the operator.
    assert reached(Review(), "up", 1) == names(Review, Use)
    assert reached(Review(), "up", 2) == names(Review, Use, *group)
    assert reached(Review(), "up", 3) == names(Review, Use, *group, Operator)


def test_enforce_cascade_through_a_singleton_master_and_its_part(schema_singleton_refs):
    """
    part_integrity="enforce" checks a singleton master and its part reached by one cascade.

    The master's key is its hidden ``_singleton``, which the part holds under the
    name of its reference (``_single2``).
    """

    @schema_singleton_refs
    class Single(dj.Lookup):
        definition = """
        ---
        value : int32
        """

    @schema_singleton_refs
    class Other(dj.Lookup):
        definition = """
        other : int32
        ---
        -> Single
        """

    @schema_singleton_refs
    class Single2(dj.Lookup):
        definition = """
        ---
        v : int32
        -> Other
        """

        class Item(dj.Part):
            definition = """
            item : int32
            ---
            -> master
            -> Other
            """

    Single.insert1({"value": 1})
    Other.insert1({"other": 1})
    Single2.insert1({"v": 1, "other": 1})
    Single2.Item.insert1({"item": 1, "other": 1})
    counts = Single().cascade(part_integrity="enforce").counts()
    for table in (Single, Other, Single2, Single2.Item):
        assert counts[table.full_table_name] == 1, table.full_table_name
    Single.delete(prompt=False, part_integrity="enforce")
    for table in (Single, Other, Single2, Single2.Item):
        assert len(table()) == 0


def test_singleton_lookup_with_contents(schema_singleton_refs, tables):
    """A singleton Lookup is filled from its contents, which inserts with skip_duplicates."""
    defaults = type("Defaults", (dj.Lookup,), {"definition": "---\nlevel : int32", "contents": [{"level": 1}]})
    schema_singleton_refs(defaults, context={})
    assert defaults.fetch1() == {"level": 1}
    schema_singleton_refs(defaults, context={})  # declaring again inserts the contents again
    assert defaults.fetch1() == {"level": 1}
    uses = declare(schema_singleton_refs, {**tables, "Defaults": defaults()}, "Uses", "run : int32\n---\n-> Defaults")
    uses.insert1({"run": 1})
    assert uses.to_dicts() == [{"run": 1}]


def test_insert_and_fetch(tables):
    Settings, Mode, Run, Both, Pinned, PinnedNote = (
        tables[n] for n in ("Settings", "Mode", "Run", "Both", "Pinned", "PinnedNote")
    )
    Settings.insert1({"level": 3})
    Settings.insert1({"level": 4}, skip_duplicates=True)
    assert Settings.fetch1("level") == 3
    Mode.insert1({"mode": "fast"})
    Run.insert([{"run": 1, "note": ""}, {"run": 2, "note": "b"}])
    Run.insert1({"run": 3})
    Run.insert1({"run": 3}, skip_duplicates=True)
    Both.insert1({"item": 1})
    Pinned.insert1({"value": 7})
    PinnedNote.insert1({"note_id": 1})
    assert sorted(Run.fetch("run")) == [1, 2, 3]
    assert Run.to_dicts(order_by="run")[1] == {"run": 2, "note": "b"}
    assert Run.keys(order_by="run") == [{"run": 1}, {"run": 2}, {"run": 3}]
    assert (Run & "run = 2").fetch1() == {"run": 2, "note": "b"}
    assert Both.to_dicts() == [{"item": 1}]
    assert Pinned.fetch1() == {"value": 7}
    assert PinnedNote.to_dicts() == [{"note_id": 1}]
    with pytest.raises(dj.errors.DuplicateError):
        Pinned.insert1({"value": 8})
    Pinned.update1({"value": 9})
    assert Pinned.fetch1("value") == 9

    # Insert from a query expression: the hidden attribute is filled by its default.
    Both.insert1({"item": 5})
    Run.insert((Both & "item = 5").proj(run="item"))
    assert (Run & "run = 5").fetch1() == {"run": 5, "note": ""}


def test_insert_needs_the_singleton_row(tables):
    Settings, Run, Pinned, Both, Mode = (tables[n] for n in ("Settings", "Run", "Pinned", "Both", "Mode"))
    for table in (Run, Pinned):
        with pytest.raises(dj.errors.IntegrityError, match="references the singleton table") as error:
            table.insert1({"run": 1} if table is Run else {"value": 1})
        assert "#settings" in str(error.value)
    Settings.insert1({"level": 3})
    with pytest.raises(dj.errors.IntegrityError, match="singleton table") as error:
        Both.insert1({"item": 1})
    assert "#mode" in str(error.value)
    assert "#settings" not in str(error.value).split("references the singleton table")[-1]
    Mode.insert1({"mode": "fast"})
    Both.insert1({"item": 1})


def test_insert_from_a_query_needs_the_singleton_row(tables):
    Subject, Run = tables["Subject"], tables["Run"]
    Subject.insert1({"subject": 1})
    with pytest.raises(dj.errors.IntegrityError, match="references the singleton table"):
        Run.insert(Subject.proj(run="subject"))


def test_restriction_and_join(tables):
    Settings, Run = tables["Settings"], tables["Run"]
    Settings.insert1({"level": 3})
    Run.insert([{"run": 1}, {"run": 2}])
    assert (Run * Settings).to_dicts(order_by="run") == [
        {"run": 1, "note": "", "level": 3},
        {"run": 2, "note": "", "level": 3},
    ]
    assert len(Run & Settings) == 2
    assert len(Run - Settings) == 0
    assert len(Run & (Settings & "level = 4")) == 0
    assert len(Run - (Settings & "level = 4")) == 2
    assert (Run * Settings).primary_key == ["run"]


def test_describe_round_trip(schema_singleton_refs, tables):
    context = context_of(tables)
    expected = {
        "Run": "run                  : int32                        \n---\n-> Settings\n",
        "Both": "item                 : int32                        \n---\n-> Settings\n-> Mode\n",
        "Pinned": "# one row, which depends on the settings\n---\n-> Settings\n",
        "PinnedNote": "note_id              : int32                        \n---\n-> Pinned\n",
        "Trial": "-> Run\ntrial                : int32                        \n",
    }
    for name, start in expected.items():
        definition = tables[name].describe(context=context)
        assert definition.startswith(start), definition
        assert "_settings" not in definition and "_singleton" not in definition
        copy = declare(schema_singleton_refs, tables, f"{name}Copy", definition)
        assert copy().describe(context=context) == definition
        assert set(all_attributes(copy())) == set(all_attributes(tables[name]))


@pytest.mark.requires_server(reason="alter() is refused on the in-memory backend")
def test_alter(tables):
    Settings, Run = tables["Settings"], tables["Run"]
    Settings.insert1({"level": 3})
    Run.insert1({"run": 1})
    Run.definition = """
    run : int32
    ---
    -> Settings
    note = "" : varchar(32)
    flag = 0 : int32
    """
    Run.alter(prompt=False, context=context_of(tables))
    assert Run.to_dicts() == [{"run": 1, "note": "", "flag": 0}]
    assert "_settings" in all_attributes(Run)
    assert Run.describe(context=context_of(tables)).split("\n")[:3] == [
        "run                  : int32                        ",
        "---",
        "-> Settings",
    ]


def test_dependencies_and_diagram(tables, schema_singleton_refs):
    Settings, Run, Pinned, PinnedNote = (tables[n] for n in ("Settings", "Run", "Pinned", "PinnedNote"))
    assert Run.full_table_name in Settings.children(primary=False)
    assert Settings.children(primary=True) == []
    assert PinnedNote.full_table_name in Pinned.children(primary=False)
    edges = Settings.connection.dependencies.get_edge_data(Settings.full_table_name, Run.full_table_name)
    (props,) = edges.values()
    assert props["attr_map"] == {"_settings": "_singleton"}
    assert not props["primary"] and not props["aliased"]

    diagram = dj.Diagram(schema_singleton_refs)
    assert Run.full_table_name in Settings.children()
    assert all(isinstance(table, str) for table in diagram.tables)  # no alias nodes
    edge = diagram.make_dot().get_edge(*(f'"{diagram._node_name(t.full_table_name)}"' for t in (Settings, Run)))
    assert edge and edge[0].get("style") == "dashed"


def test_cascade_delete_and_preview(tables):
    Settings, Mode, Run, Trial, Both, Pinned, PinnedNote = (
        tables[n] for n in ("Settings", "Mode", "Run", "Trial", "Both", "Pinned", "PinnedNote")
    )
    Settings.insert1({"level": 3})
    Mode.insert1({"mode": "fast"})
    Run.insert([{"run": 1}, {"run": 2}])
    Trial.insert([{"run": 1, "trial": 1}, {"run": 1, "trial": 2}, {"run": 2, "trial": 1}])
    Both.insert([{"item": 1}, {"item": 2}])
    Pinned.insert1({"value": 7})
    PinnedNote.insert([{"note_id": 1}, {"note_id": 2}])

    # A restriction that selects no row deletes nothing downstream.
    counts = (Settings & "level = 4").cascade().counts()
    assert counts[Settings.full_table_name] == 0
    assert counts[Run.full_table_name] == 0
    (Settings & "level = 4").delete(prompt=False)
    assert len(Run) == 2

    counts = Settings.cascade().counts()
    assert counts[Settings.full_table_name] == 1
    assert counts[Run.full_table_name] == 2
    assert counts[Trial.full_table_name] == 3
    assert counts[Both.full_table_name] == 2
    assert counts[Pinned.full_table_name] == 1
    assert counts[PinnedNote.full_table_name] == 2

    # Deleting one singleton's row deletes the rows that reference it, through that reference only.
    Mode.delete(prompt=False)
    assert len(Both) == 0 and len(Run) == 2
    Both.delete_quick()
    Mode.insert1({"mode": "slow"})
    Both.insert1({"item": 3})
    Settings.delete(prompt=False)
    for table in (Settings, Run, Trial, Both, Pinned, PinnedNote):
        assert len(table) == 0
    assert len(Mode) == 1


def test_drop(tables):
    Settings, Mode, Run, Trial, Both, Pinned, PinnedNote, Result = (
        tables[n] for n in ("Settings", "Mode", "Run", "Trial", "Both", "Pinned", "PinnedNote", "Result")
    )
    Settings.drop(prompt=False)
    for table in (Settings, Run, Trial, Both, Pinned, PinnedNote, Result):
        assert not table.is_declared
    assert Mode.is_declared


def test_populate(tables):
    Settings, Subject, Result = (tables[n] for n in ("Settings", "Subject", "Result"))
    Subject.insert([{"subject": 1}, {"subject": 2}])
    # The reference is not in the key, so the key source does not wait for the settings row.
    assert len(Result.key_source) == 2
    with pytest.raises(dj.errors.IntegrityError, match="references the singleton table") as error:
        Result.populate()
    assert "#settings" in str(error.value)
    assert len(Result) == 0
    errors = Result.populate(suppress_errors=True)
    assert len(Result) == 0 and errors
    Settings.insert1({"level": 3})
    Result.populate()
    assert Result.to_dicts(order_by="subject") == [{"subject": 1, "score": 2.0}, {"subject": 2, "score": 4.0}]
    assert Result.progress() == (0, 2)


def test_populate_with_reserved_jobs(tables):
    Settings, Subject, Result = (tables[n] for n in ("Settings", "Subject", "Result"))
    Settings.insert1({"level": 3})
    Subject.insert([{"subject": 1}, {"subject": 2}])
    Result.populate(reserve_jobs=True)
    assert len(Result) == 2


def test_aggregation_by_a_singleton_table(tables):
    Settings, Run, Pinned = tables["Settings"], tables["Run"], tables["Pinned"]
    # No settings row: grouping by the empty singleton table gives no row.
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


def test_query_without_attributes(tables):
    """A singleton table projected onto its empty key has no attributes but still has its row."""
    Settings = tables["Settings"]
    assert Settings.proj().to_dicts() == []
    Settings.insert1({"level": 3})
    assert Settings.proj().to_dicts() == [{}]
    assert len(Settings.proj()) == 1
