"""
schema.rebuild_lineage() on MySQL, PostgreSQL and DuckDB (#1641).

The rebuild reads primary and foreign keys through the backend adapter, derives every
lineage entry before it writes, and replaces the old entries in one transaction.
"""

import pytest

import datajoint as dj
from datajoint import lineage as lineage_module
from datajoint.errors import DataJointError


def _lineage_table(connection, database):
    adapter = connection.adapter
    return f"{adapter.quote_identifier(database)}.{adapter.quote_identifier('~lineage')}"


def _drop_schemas(connection, *names):
    """Drop schemas left by a test, downstream first."""
    for name in names:
        try:
            schema = dj.Schema(name, connection=connection, create_schema=False)
        except DataJointError:
            continue  # not there
        schema.drop(prompt=False)


def _declare_pipeline(subject_schema, session_schema):
    """A small pipeline across two schemas: subject upstream, session downstream."""

    @subject_schema
    class Species(dj.Lookup):
        definition = """
        species : varchar(32)
        """
        contents = [{"species": "mouse"}, {"species": "rat"}]

    @subject_schema
    class Subject(dj.Manual):
        definition = """
        subject_id : int32
        ---
        -> Species
        """

    @subject_schema
    class Settings(dj.Lookup):
        definition = """
        ---
        threshold : float64
        """
        contents = [{"threshold": 0.5}]

    @session_schema
    class Session(dj.Manual):
        definition = """
        -> Subject
        session_id : int32
        ---
        -> Settings
        -> [nullable] Subject.proj(trainer_id='subject_id')
        """

        class Trial(dj.Part):
            definition = """
            -> master
            trial_id : int32
            """

    @session_schema
    class TrialCount(dj.Computed):
        definition = """
        -> Session
        ---
        n_trials : int32
        """

        def make(self, key):
            self.insert1(dict(key, n_trials=len(Session.Trial & key)))

    return Species, Subject, Settings, Session, TrialCount


@pytest.fixture
def two_schemas(connection_by_backend, prefix):
    up_name, down_name = f"{prefix}_rebuild_subject", f"{prefix}_rebuild_session"
    _drop_schemas(connection_by_backend, down_name, up_name)
    up = dj.Schema(up_name, connection=connection_by_backend)
    down = dj.Schema(down_name, connection=connection_by_backend)
    tables = _declare_pipeline(up, down)
    yield up, down, tables
    down.drop(prompt=False)
    up.drop(prompt=False)


def test_rebuild_matches_declaration(connection_by_backend, two_schemas):
    """A rebuild after ~lineage is emptied writes back what declaration wrote, upstream first."""
    up, down, _ = two_schemas
    declared = {schema.database: schema.lineage for schema in (up, down)}
    assert declared[down.database][f"{down.database}.session.trainer_id"] == f"{up.database}.subject.subject_id"
    for schema in (up, down):
        connection_by_backend.query(f"DELETE FROM {_lineage_table(connection_by_backend, schema.database)}")
        assert schema.lineage == {}
    up.rebuild_lineage()
    down.rebuild_lineage()
    assert {schema.database: schema.lineage for schema in (up, down)} == declared


def test_rebuild_after_lineage_table_dropped(connection_by_backend, two_schemas):
    """A rebuild creates the ~lineage table when it is missing."""
    up, down, _ = two_schemas
    declared = up.lineage
    connection_by_backend.query(f"DROP TABLE {_lineage_table(connection_by_backend, up.database)}")
    assert not up.lineage_table_exists
    up.rebuild_lineage()
    assert up.lineage == declared


def test_downstream_before_upstream_keeps_entries(connection_by_backend, two_schemas):
    """Rebuilding downstream while upstream has no lineage fails and leaves the entries."""
    up, down, _ = two_schemas
    before = down.lineage
    connection_by_backend.query(f"DELETE FROM {_lineage_table(connection_by_backend, up.database)}")
    with pytest.raises(DataJointError, match="Rebuild lineage for schema .* first"):
        down.rebuild_lineage()
    assert down.lineage == before


def test_failed_write_rolls_back(connection_by_backend, two_schemas, monkeypatch):
    """A failure after the old entries are deleted rolls the deletion back."""
    up, _, _ = two_schemas
    before = up.lineage

    def fail(*args, **kwargs):
        raise RuntimeError("write failed")

    monkeypatch.setattr(lineage_module, "_write_lineages", fail)
    with pytest.raises(RuntimeError, match="write failed"):
        up.rebuild_lineage()
    assert not connection_by_backend.in_transaction
    assert up.lineage == before


def test_migrate_rebuild_lineage(connection_by_backend, two_schemas):
    """dj.migrate.rebuild_lineage previews, then writes, on every backend."""
    up, down, _ = two_schemas
    declared = down.lineage
    connection_by_backend.query(f"DELETE FROM {_lineage_table(connection_by_backend, down.database)}")
    preview = dj.migrate.rebuild_lineage(down, dry_run=True)
    assert preview["status"] == "dry_run"
    assert preview["lineage_entries"] == len(declared)
    assert preview["tables_analyzed"] == 3
    assert down.lineage == {}
    result = dj.migrate.rebuild_lineage(down, dry_run=False)
    assert result["status"] == "rebuilt"
    assert result["lineage_entries"] == len(declared)
    assert down.lineage == declared


def _rename_schema(connection, old, new):
    """
    Rename a schema with its tables and foreign keys.

    MySQL has no schema rename: the tables are moved with RENAME TABLE, which keeps the
    foreign keys that point to them. PostgreSQL renames the schema in place.
    """
    adapter = connection.adapter
    if connection.adapter.backend == "mysql":
        connection.query(f"CREATE DATABASE {adapter.quote_identifier(new)}")
        tables = [
            row[0]
            for row in connection.query(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s",
                args=(old,),
            )
        ]
        moves = ", ".join(f"{adapter.make_full_table_name(old, t)} TO {adapter.make_full_table_name(new, t)}" for t in tables)
        connection.query(f"RENAME TABLE {moves}")
        connection.query(f"DROP DATABASE {adapter.quote_identifier(old)}")
    else:
        connection.query(f"ALTER SCHEMA {adapter.quote_identifier(old)} RENAME TO {adapter.quote_identifier(new)}")


@pytest.mark.requires_server(reason="DuckDB cannot rename a schema, and an in-memory database has no prefixed schemas")
def test_migration_from_prefixed_schema_names(db_creds_by_backend, connection_by_backend, prefix):
    """
    Moving schemas to plain names: the lineage strings still name the old schemas until
    each schema is rebuilt, upstream first. Joins, populate and a cascade preview then work.
    """
    old_up, old_down = f"{prefix}_pfx_subject", f"{prefix}_pfx_session"
    new_up, new_down = f"{prefix}_subject", f"{prefix}_session"
    conn = connection_by_backend
    _drop_schemas(conn, old_down, old_up, new_down, new_up)

    # The pipeline under its prefixed names
    _, Subject, _, Session, _ = _declare_pipeline(dj.Schema(old_up, connection=conn), dj.Schema(old_down, connection=conn))
    Subject.insert1(dict(subject_id=1, species="mouse"))
    Session.insert1(dict(subject_id=1, session_id=1, trainer_id=1))
    Session.Trial.insert([dict(subject_id=1, session_id=1, trial_id=t) for t in (1, 2)])

    conn2 = conn3 = None
    try:
        # Move the schemas, then reconnect: a new session sees only the plain names
        _rename_schema(conn, old_up, new_up)
        _rename_schema(conn, old_down, new_down)
        conn2 = dj.Connection(
            host=db_creds_by_backend["host"],
            user=db_creds_by_backend["user"],
            password=db_creds_by_backend["password"],
        )
        up, down = dj.Schema(new_up, connection=conn2), dj.Schema(new_down, connection=conn2)
        _, Subject, _, Session, TrialCount = _declare_pipeline(up, down)

        # The moved lineage still names the old schemas
        assert down.lineage[f"{new_down}.session.subject_id"] == f"{old_up}.subject.subject_id"

        # Upstream first: in between, the two schemas disagree and the join is refused
        up.rebuild_lineage()
        assert up.lineage[f"{new_up}.subject.subject_id"] == f"{new_up}.subject.subject_id"
        subject, session = (dj.FreeTable(conn2, t.full_table_name) for t in (Subject, Session))
        with pytest.raises(DataJointError, match="lineage"):
            subject * session

        down.rebuild_lineage()
        lineages = {**up.lineage, **down.lineage}
        assert not any(old_up in v or old_down in v for v in lineages.values())
        assert lineages[f"{new_down}.session.subject_id"] == f"{new_up}.subject.subject_id"
        assert lineages[f"{new_down}.session.trainer_id"] == f"{new_up}.subject.subject_id"
        assert lineages[f"{new_down}.session__trial.trial_id"] == f"{new_down}.session__trial.trial_id"

        # After a restart (here: a fresh connection), queries, populate and a cascade preview work
        conn3 = dj.Connection(
            host=db_creds_by_backend["host"],
            user=db_creds_by_backend["user"],
            password=db_creds_by_backend["password"],
        )
        up, down = dj.Schema(new_up, connection=conn3), dj.Schema(new_down, connection=conn3)
        _, Subject, _, Session, TrialCount = _declare_pipeline(up, down)
        assert len(Subject * Session) == 1
        assert len(Session & (Subject & "species = 'mouse'")) == 1
        TrialCount.populate()
        assert TrialCount.fetch1("n_trials") == 2
        counts = (Subject & "subject_id = 1").cascade(part_integrity="enforce").counts()
        assert counts[Session.full_table_name] == 1
        assert counts[Session.Trial.full_table_name] == 2
        assert counts[TrialCount.full_table_name] == 1
    finally:
        for extra in (conn2, conn3):
            if extra is not None:
                extra.close()
        _drop_schemas(conn, old_down, old_up, new_down, new_up)


def test_rebuild_restores_jobs_table_lineage(connection_by_backend, two_schemas):
    """
    Declaring a Compute table declares its jobs table, which writes lineage entries for the jobs
    table's key. A rebuild, and dj.migrate.rebuild_lineage, write the same entries back.
    """
    _, down, tables = two_schemas
    TrialCount = tables[-1]
    jobs = TrialCount.jobs
    assert jobs.is_declared
    jobs_entries = {
        f"{down.database}.{jobs.table_name}.{attr}": f"{down.database}.{jobs.table_name}.{attr}"
        for attr in ("subject_id", "session_id")
    }
    declared = down.lineage
    assert {k: v for k, v in declared.items() if f".{jobs.table_name}." in k} == jobs_entries

    connection_by_backend.query(f"DELETE FROM {_lineage_table(connection_by_backend, down.database)}")
    down.rebuild_lineage()
    assert down.lineage == declared

    connection_by_backend.query(f"DELETE FROM {_lineage_table(connection_by_backend, down.database)}")
    assert dj.migrate.rebuild_lineage(down, dry_run=False)["lineage_entries"] == len(declared)
    assert down.lineage == declared
