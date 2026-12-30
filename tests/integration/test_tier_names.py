"""Tier names end to end, on both backends (#1546, #1773).

Tables declared with the original names (`dj.Manual`, `dj.Imported`,
`dj.Computed`) and with the tier names (`dj.Entry`, `dj.Ingest`, `dj.Compute`)
are the same tables: same SQL names, same behavior. Classes the library creates
for an existing schema subclass the tier names, and every table reports its
tier, a part its master's.
"""

import time

import pytest

import datajoint as dj
from datajoint.settings import Role, prefix_to_role


@pytest.fixture(scope="function")
def tier_schema(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_tiers_{backend}_{test_id}"[:64]
    quoted = connection_by_backend.adapter.quote_identifier(schema_name)
    connection_by_backend.query(f"DROP DATABASE IF EXISTS {quoted}")
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(f"DROP DATABASE IF EXISTS {quoted}")
        except Exception:
            pass


def _declare_with_old_names(schema):
    @schema
    class Param(dj.Lookup):
        definition = """
        param_id : int32
        ---
        factor : int32
        """
        contents = [(1, 2), (2, 3)]

    @schema
    class Subject(dj.Manual):
        definition = """
        subject_id : int32
        """

        class Visit(dj.Part):
            definition = """
            -> master
            visit : int32
            """

    @schema
    class Recording(dj.Imported):
        definition = """
        -> Subject
        ---
        value : int32
        """

        def make(self, key):
            self.insert1(dict(key, value=10 * key["subject_id"]))

    @schema
    class Analysis(dj.Computed):
        definition = """
        -> Recording
        -> Param
        ---
        result : int32
        """

        class Unit(dj.Part):
            definition = """
            -> master
            unit : int32
            """

        def make(self, key):
            value = (Recording & key).fetch1("value")
            factor = (Param & key).fetch1("factor")
            self.insert1(dict(key, result=value * factor))
            self.Unit.insert1(dict(key, unit=0))

    return Param, Subject, Recording, Analysis


def test_old_names_declare_populate_describe(tier_schema):
    """A pipeline written on the original names works end to end."""
    Param, Subject, Recording, Analysis = _declare_with_old_names(tier_schema)

    Subject.insert([dict(subject_id=1), dict(subject_id=2)])
    Subject.Visit.insert1(dict(subject_id=1, visit=1))
    Recording.populate()
    Analysis.populate()

    assert len(Recording()) == 2
    assert len(Analysis()) == 4
    assert len(Analysis.Unit()) == 4
    assert (Analysis & dict(subject_id=2, param_id=2)).fetch1("result") == 60

    # SQL names keep the tier prefixes, so stored tables are unaffected
    assert Param.table_name == "#param"
    assert Subject.table_name == "subject"
    assert Recording.table_name == "_recording"
    assert Analysis.table_name == "__analysis"
    assert Analysis.Unit.table_name == "__analysis__unit"
    assert prefix_to_role["__"] is Role.compute

    # describe() reproduces the declaration
    assert "-> Recording" in Analysis.describe()
    assert "-> Analysis" in Analysis.Unit.describe()

    # every table reports its tier under the new name; a part its master's
    assert Param.tier == "Lookup"
    assert Subject.tier == "Entry"
    assert Subject.Visit.tier == "Entry"
    assert Recording.tier == "Ingest"
    assert Analysis.tier == "Compute"
    assert Analysis.Unit.tier == "Compute"
    assert Analysis().tier == "Compute"


def test_new_names_declare_the_same_tables(tier_schema):
    """The tier names produce the same SQL names as the aliases."""

    @tier_schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        """

    @tier_schema
    class Recording(dj.Ingest):
        definition = """
        -> Subject
        ---
        value : int32
        """

        def make(self, key):
            self.insert1(dict(key, value=1))

    @tier_schema
    class Analysis(dj.Compute):
        definition = """
        -> Recording
        ---
        result : int32
        """

        def make(self, key):
            self.insert1(dict(key, result=2))

    Subject.insert1(dict(subject_id=1))
    Analysis.populate()  # nothing yet: Recording is empty
    Recording.populate()
    Analysis.populate()
    assert len(Analysis()) == 1
    assert [Subject.table_name, Recording.table_name, Analysis.table_name] == ["subject", "_recording", "__analysis"]
    assert [Subject.tier, Recording.tier, Analysis.tier] == ["Entry", "Ingest", "Compute"]


def test_spawned_classes_use_the_tier_names(tier_schema, connection_by_backend):
    """Classes created for an existing schema subclass Entry, Ingest and Compute."""
    _declare_with_old_names(tier_schema)

    module = dj.VirtualModule("tiers", tier_schema.database, connection=connection_by_backend)
    assert module.Subject.__bases__ == (dj.Entry,)
    assert module.Param.__bases__ == (dj.Lookup,)
    assert module.Recording.__bases__ == (dj.Ingest,)
    assert module.Analysis.__bases__ == (dj.Compute,)
    assert module.Analysis.__bases__[0].__name__ == "Compute"
    assert module.Analysis.Unit.tier == "Compute"
    assert module.Subject.Visit.tier == "Entry"

    ns = {}
    tier_schema.make_classes(into=ns)
    assert {name: cls.__bases__[0].__name__ for name, cls in ns.items()} == {
        "Param": "Lookup",
        "Subject": "Entry",
        "Recording": "Ingest",
        "Analysis": "Compute",
    }


def test_free_table_reports_tier(tier_schema, connection_by_backend):
    """A table reached without its class reports its tier from its name."""
    _, Subject, _, Analysis = _declare_with_old_names(tier_schema)
    assert dj.FreeTable(connection_by_backend, Analysis.full_table_name).tier == "Compute"
    assert dj.FreeTable(connection_by_backend, Analysis.Unit.full_table_name).tier == "Compute"
    assert dj.FreeTable(connection_by_backend, Subject.full_table_name).tier == "Entry"


def test_user_table_named_ingest(tier_schema):
    """A user table may share a tier's name; once declared it works like any other."""

    @tier_schema
    class Source(dj.Entry):
        definition = """
        source_id : int32
        """

    @tier_schema
    class Ingest(dj.Ingest):
        definition = """
        -> Source
        ---
        value : int32
        """

        def make(self, key):
            self.insert1(dict(key, value=5))

    Source.insert1(dict(source_id=1))
    Ingest.populate()
    assert Ingest.heading is not None
    assert len(Ingest()) == 1
    assert Ingest.tier == "Ingest"
    assert Ingest.table_name == "_ingest"
