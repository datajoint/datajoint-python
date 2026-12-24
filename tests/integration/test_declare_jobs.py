"""
Jobs tables are declared together with their tables, never when populate() runs,
and schema.declare_jobs() declares the missing ones (#1796). drop() takes no
part_integrity: it drops the tables that reference a table and a master's parts,
and a part can be dropped like any other table.
"""

import logging
import time
from unittest import mock

import pytest

import datajoint as dj
from datajoint.errors import DataJointError
from datajoint.jobs import Job


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema = dj.Schema(f"djtest_declarejobs_{backend}_{test_id}"[:64], connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


def _all_tables(schema):
    """Every table in the schema, hidden ones included."""
    sql = schema.connection.adapter.list_tables_sql(schema.database)
    return {row[0] for row in schema.connection.query(sql).fetchall()}


def _pipeline(schema):
    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        """

    @schema
    class Method(dj.Lookup):
        definition = """
        method : varchar(16)
        """
        contents = [("a",)]

    @schema
    class Recording(dj.Ingest):
        definition = """
        -> Subject
        """

        def make(self, key):
            self.insert1(key)

    @schema
    class Analysis(dj.Compute):
        definition = """
        -> Recording
        -> Method
        """

        class Unit(dj.Part):
            definition = """
            -> master
            unit : int32
            """

        class Spike(dj.Part):
            definition = """
            -> Analysis.Unit
            spike : int32
            """

        class Note(dj.Part):
            definition = """
            -> master
            note : int32
            """

        def make(self, key):
            self.insert1(key)

    return Subject, Method, Recording, Analysis


def test_declaring_auto_populated_tables_declares_their_jobs_tables(schema_by_backend):
    _pipeline(schema_by_backend)
    jobs_tables = {name for name in _all_tables(schema_by_backend) if name.startswith("~~")}
    assert jobs_tables == {"~~recording", "~~analysis"}
    assert sorted(jobs.table_name for jobs in schema_by_backend.jobs) == ["~~analysis", "~~recording"]


def test_populate_declares_no_table(schema_by_backend):
    Subject, _, Recording, Analysis = _pipeline(schema_by_backend)
    Subject.insert([{"subject_id": 1}, {"subject_id": 2}])
    tables = _all_tables(schema_by_backend)
    with mock.patch.object(Job, "declare", side_effect=AssertionError("populate() declared a table")):
        Recording.populate(reserve_jobs=True)
        Analysis.populate(reserve_jobs=True)
    assert len(Analysis()) == 2
    assert _all_tables(schema_by_backend) == tables


def test_missing_jobs_table_raises_and_declare_jobs_adds_it(schema_by_backend):
    Subject, _, Recording, Analysis = _pipeline(schema_by_backend)
    Subject.insert1({"subject_id": 1})
    # A table declared without its jobs table, as before 2.4
    dj.FreeTable(schema_by_backend.connection, Job(Analysis()).full_table_name).drop_quick()
    assert "~~analysis" not in _all_tables(schema_by_backend)

    with mock.patch.object(Job, "declare", side_effect=AssertionError("jobs declared a table")):
        with pytest.raises(DataJointError, match=r"not declared.*schema\.declare_jobs\(\)"):
            Analysis().jobs
        with pytest.raises(DataJointError, match=r"schema\.declare_jobs\(\)"):
            Analysis.populate(reserve_jobs=True)
    assert "~~analysis" not in _all_tables(schema_by_backend)

    # populate() without reserving jobs does not use the jobs table
    Recording.populate()
    Analysis.populate()
    assert len(Analysis()) == 1

    declared = schema_by_backend.declare_jobs()
    assert [jobs.table_name for jobs in declared] == ["~~analysis"]
    assert schema_by_backend.declare_jobs() == []
    assert Analysis().jobs.progress()["total"] == 0


def test_declare_jobs_warns_and_skips_a_jobs_table_it_cannot_declare(schema_by_backend, caplog):
    """A jobs table that cannot be declared is reported with a warning and skipped; the others are still declared."""
    _, _, Recording, Analysis = _pipeline(schema_by_backend)
    for table in (Recording, Analysis):
        dj.FreeTable(schema_by_backend.connection, Job(table()).full_table_name).drop_quick()
    assert not {"~~recording", "~~analysis"} & _all_tables(schema_by_backend)

    declare = Job.declare

    def fail_for_recording(self, *args, **kwargs):
        # Recording comes first in the schema's order, so the skip must not stop the loop
        if self.table_name == "~~recording":
            raise DataJointError("cannot create table")
        return declare(self, *args, **kwargs)

    with mock.patch.object(Job, "declare", fail_for_recording), caplog.at_level(logging.WARNING, logger="datajoint"):
        declared = schema_by_backend.declare_jobs()
    assert [jobs.table_name for jobs in declared] == ["~~analysis"]
    assert f"The jobs table of {Recording.full_table_name} could not be declared: cannot create table" in caplog.text
    tables = _all_tables(schema_by_backend)
    assert "~~analysis" in tables and "~~recording" not in tables

    # Once the cause is gone, a second run declares the skipped one
    assert [jobs.table_name for jobs in schema_by_backend.declare_jobs()] == ["~~recording"]


def test_drop_master_drops_its_parts_and_jobs_table(schema_by_backend):
    Subject, _, Recording, Analysis = _pipeline(schema_by_backend)
    Analysis.drop(prompt=False)
    tables = _all_tables(schema_by_backend)
    assert not {"__analysis", "__analysis__unit", "__analysis__spike", "__analysis__note", "~~analysis"} & tables
    assert {"_recording", "~~recording", "subject"} <= tables


def test_drop_part_of_auto_populated_master(schema_by_backend):
    """Dropping a part drops the parts that reference it; the master and its other parts stay."""
    Subject, _, Recording, Analysis = _pipeline(schema_by_backend)
    Subject.insert1({"subject_id": 1})
    Recording.populate()
    Analysis.populate()
    Analysis.Unit.drop(prompt=False)
    tables = _all_tables(schema_by_backend)
    assert not {"__analysis__unit", "__analysis__spike"} & tables
    assert {"__analysis", "__analysis__note", "~~analysis"} <= tables
    assert len(Analysis()) == 1


def test_drop_takes_no_part_integrity(schema_by_backend):
    _, _, _, Analysis = _pipeline(schema_by_backend)
    for mode in ("ignore", "enforce", "cascade"):
        with pytest.raises(DataJointError, match="no longer checks part integrity"):
            Analysis.Note.drop(part_integrity=mode)
    with pytest.raises(DataJointError, match="no longer checks part integrity"):
        Analysis.drop(prompt=False, part_integrity="enforce")
    assert {"__analysis", "__analysis__note"} <= _all_tables(schema_by_backend)


@pytest.mark.parametrize("allow_native", [False, True])
def test_auto_populated_table_without_foreign_key_in_primary_key_is_refused(schema_by_backend, allow_native):
    """An Ingest or Compute table must reference a table in its primary key, with or without the bypass."""
    schema = schema_by_backend

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    with dj.config.override(jobs__allow_new_pk_fields_in_computed_tables=allow_native):
        for tier in (dj.Compute, dj.Ingest):
            with pytest.raises(DataJointError, match="no foreign key in its primary key"):

                @schema
                class Lonely(tier):
                    definition = """
                    lonely_id : int32
                    ---
                    -> Source
                    """

                    def make(self, key):
                        pass

    assert not {name for name in _all_tables(schema) if "lonely" in name}


def test_auto_populated_table_with_own_primary_key_attributes_is_refused(schema_by_backend):
    """A new Ingest or Compute table takes its whole primary key from its foreign keys."""
    schema = schema_by_backend

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    for tier in (dj.Compute, dj.Ingest):
        with pytest.raises(DataJointError, match="do not come from a foreign key: trial, epoch\\.") as excinfo:

            @schema
            class Split(tier):
                definition = """
                -> Source
                trial : int32
                epoch : int32
                ---
                value : int32
                """

                def make(self, key):
                    pass

        assert "part table" in str(excinfo.value)

    assert not {name for name in _all_tables(schema) if "split" in name}


def test_existing_auto_populated_table_with_own_primary_key_attributes_still_works(schema_by_backend):
    """A table declared earlier with its own primary-key attributes loads and populates as before."""
    schema = schema_by_backend

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,), (2,)]

    definition = """
    -> Source
    trial : int32
    ---
    value : int32
    """

    def make(self, key):
        self.insert(dict(key, trial=t, value=t) for t in range(3))

    with dj.config.override(jobs__allow_new_pk_fields_in_computed_tables=True):
        schema(type("Split", (dj.Compute,), {"definition": definition, "make": make}))
    assert "__split" in _all_tables(schema)

    # the table exists, so declaring its class again only activates it
    Split = schema(type("Split", (dj.Compute,), {"definition": definition, "make": make}))
    Split.populate()
    assert len(Split()) == 6


def test_table_whose_jobs_table_fails_is_not_declared(schema_by_backend):
    """A table is declared together with its jobs table: if the jobs table fails, so does the table."""
    schema = schema_by_backend

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    with mock.patch.object(Job, "declare", side_effect=DataJointError("no jobs table here")):
        with pytest.raises(DataJointError, match="jobs table cannot be declared.*no jobs table here"):

            @schema
            class Derived(dj.Compute):
                definition = """
                -> Source
                """

                def make(self, key):
                    self.insert1(key)

    assert not {name for name in _all_tables(schema) if "derived" in name}

    @schema
    class Derived(dj.Compute):
        definition = """
        -> Source
        """

        def make(self, key):
            self.insert1(key)

    Derived.populate(reserve_jobs=True)
    assert len(Derived()) == 1
