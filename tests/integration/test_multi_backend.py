"""
Integration tests that verify backend-agnostic behavior.

These tests run against both MySQL and PostgreSQL to ensure:
1. DDL generation is correct
2. SQL queries work identically
3. Data types map correctly

To run these tests:
    pytest tests/integration/test_multi_backend.py  # Run against both backends
    pytest -m "mysql" tests/integration/test_multi_backend.py  # MySQL only
    pytest -m "postgresql" tests/integration/test_multi_backend.py  # PostgreSQL only
"""

import pytest
import datajoint as dj


@pytest.mark.backend_agnostic
def test_simple_table_declaration(connection_by_backend, backend, prefix):
    """Test that simple tables can be declared on both backends."""
    schema = dj.Schema(
        f"{prefix}_multi_backend_{backend}_simple",
        connection=connection_by_backend,
    )

    @schema
    class User(dj.Manual):
        definition = """
        user_id : int
        ---
        username : varchar(255)
        created_at : datetime
        """

    # Verify table exists
    assert User.is_declared

    # Insert and fetch data
    from datetime import datetime

    User.insert1((1, "alice", datetime(2025, 1, 1)))
    data = User.fetch1()

    assert data["user_id"] == 1
    assert data["username"] == "alice"

    # Cleanup
    schema.drop()


@pytest.mark.backend_agnostic
def test_foreign_keys(connection_by_backend, backend, prefix):
    """Test foreign key declarations work on both backends."""
    schema = dj.Schema(
        f"{prefix}_multi_backend_{backend}_fk",
        connection=connection_by_backend,
    )

    @schema
    class Animal(dj.Manual):
        definition = """
        animal_id : int
        ---
        name : varchar(255)
        """

    @schema
    class Observation(dj.Manual):
        definition = """
        -> Animal
        obs_id : int
        ---
        notes : varchar(1000)
        """

    # Insert data
    Animal.insert1((1, "Mouse"))
    Observation.insert1((1, 1, "Active"))

    # Verify data was inserted
    assert len(Animal()) == 1
    assert len(Observation()) == 1

    # Cleanup
    schema.drop()


def _lineage_table(schema):
    adapter = schema.connection.adapter
    return f"{adapter.quote_identifier(schema.database)}.{adapter.quote_identifier('~lineage')}"


@pytest.mark.backend_agnostic
def test_rebuild_lineage(connection_by_backend, backend, prefix):
    """Test that rebuild_lineage restores lineage from the keys on both backends."""
    schema = dj.Schema(
        f"{prefix}_multi_backend_{backend}_rebuild",
        connection=connection_by_backend,
    )

    @schema
    class Animal(dj.Manual):
        definition = """
        animal_id : int
        """

    @schema
    class Observation(dj.Manual):
        definition = """
        -> Animal
        obs_id : int
        """

    connection_by_backend.query(f"DELETE FROM {_lineage_table(schema)}")
    assert schema.lineage == {}

    schema.rebuild_lineage()

    db = schema.database
    assert schema.lineage == {
        f"{db}.animal.animal_id": f"{db}.animal.animal_id",
        f"{db}.observation.animal_id": f"{db}.animal.animal_id",
        f"{db}.observation.obs_id": f"{db}.observation.obs_id",
    }

    # Cleanup
    schema.drop()


@pytest.mark.backend_agnostic
def test_failed_rebuild_lineage_keeps_entries(connection_by_backend, backend, prefix):
    """Test that a rebuild that cannot resolve a key leaves ~lineage unchanged."""
    upstream = dj.Schema(
        f"{prefix}_multi_backend_{backend}_rebuild_up",
        connection=connection_by_backend,
    )
    downstream = dj.Schema(
        f"{prefix}_multi_backend_{backend}_rebuild_down",
        connection=connection_by_backend,
    )

    @upstream
    class Animal(dj.Manual):
        definition = """
        animal_id : int
        """

    @downstream
    class Observation(dj.Manual):
        definition = """
        -> Animal
        obs_id : int
        """

    before = downstream.lineage
    assert before

    connection_by_backend.query(f"DELETE FROM {_lineage_table(upstream)}")

    with pytest.raises(dj.errors.DataJointError, match="has no lineage"):
        downstream.rebuild_lineage()

    assert downstream.lineage == before

    # Cleanup
    downstream.drop()
    upstream.drop()


@pytest.mark.backend_agnostic
def test_data_types(connection_by_backend, backend, prefix):
    """Test that core data types work on both backends."""
    schema = dj.Schema(
        f"{prefix}_multi_backend_{backend}_types",
        connection=connection_by_backend,
    )

    @schema
    class TypeTest(dj.Manual):
        definition = """
        id : int
        ---
        int_value : int
        str_value : varchar(255)
        float_value : float
        bool_value : bool
        """

    # Insert data
    TypeTest.insert1((1, 42, "test", 3.14, True))

    # Fetch and verify
    data = (TypeTest & {"id": 1}).fetch1()
    assert data["int_value"] == 42
    assert data["str_value"] == "test"
    assert abs(data["float_value"] - 3.14) < 0.001
    assert data["bool_value"] == 1  # MySQL stores as tinyint(1)

    # Cleanup
    schema.drop()


@pytest.mark.backend_agnostic
def test_braces_in_comments_by_backend(connection_by_backend, backend, prefix):
    """Braces in table and attribute comments are literal text on both
    backends — the MySQL path carries them inline in CREATE TABLE, the
    PostgreSQL path in post-DDL COMMENT ON statements."""
    schema = dj.Schema(
        f"{prefix}_multi_backend_{backend}_braces",
        connection=connection_by_backend,
    )

    @schema
    class BraceCommented(dj.Manual):
        definition = """
        # payload spec: {data, config}
        id : int
        ---
        payload = null : varchar(32)   # {data, config} payload
        """

    assert BraceCommented.is_declared
    assert BraceCommented.heading["payload"].comment == "{data, config} payload"

    # Cleanup
    schema.drop()


@pytest.mark.backend_agnostic
def test_table_comments(connection_by_backend, backend, prefix):
    """Test that table comments are preserved on both backends."""
    schema = dj.Schema(
        f"{prefix}_multi_backend_{backend}_comments",
        connection=connection_by_backend,
    )

    @schema
    class Commented(dj.Manual):
        definition = """
        # This is a test table for backend testing
        id : int  # primary key
        ---
        value : varchar(255)  # some value
        """

    # Verify table was created
    assert Commented.is_declared

    # Cleanup
    schema.drop()


@pytest.mark.backend_agnostic
@pytest.mark.requires_server(reason="alter() is refused on the in-memory backend")
def test_alter_adds_enum_attribute(connection_by_backend, backend, prefix):
    """Altering a table to add an enum attribute works on both backends.

    On PostgreSQL an enum column's type is emitted as a schema-qualified
    placeholder and the type must be created before the ALTER runs, so this
    exercises both the placeholder substitution and the pre-DDL path.
    """
    schema = dj.Schema(
        f"{prefix}_multi_backend_{backend}_alter_enum",
        connection=connection_by_backend,
    )

    @schema
    class Subject(dj.Manual):
        definition = """
        subject_id : int32
        ---
        species : enum('mouse', 'rat')
        """

    assert Subject.is_declared

    # A second enum with different values resolves to a distinct type name, so
    # the altered column cannot reuse the type created at declaration.
    Subject.definition = """
    subject_id : int32
    ---
    species : enum('mouse', 'rat')
    status  : enum('active', 'retired', 'transferred')
    """
    Subject.alter(prompt=False)

    heading = Subject().heading
    assert "status" in heading.names
    # `type` is the generated type name on PostgreSQL but the full spelling on
    # MySQL; `original_type` is the definition's own text on both.
    assert heading["status"].original_type == "enum('active', 'retired', 'transferred')"

    # The added column round-trips a value from its own domain.
    Subject.insert1({"subject_id": 1, "species": "mouse", "status": "active"})
    assert (Subject & {"subject_id": 1}).fetch1("status") == "active"

    # Altering again proves the first alter left the type recoverable: describe()
    # feeds the next alter, so a column whose declared type was not recorded
    # makes the table permanently un-alterable.
    Subject.definition = """
    subject_id : int32
    ---
    species : enum('mouse', 'rat')
    status  : enum('active', 'retired', 'transferred')
    note = null : varchar(32)
    """
    Subject.alter(prompt=False)
    assert "note" in Subject().heading.names

    schema.drop()


@pytest.mark.backend_agnostic
def test_insert_replace(connection_by_backend, backend, prefix):
    """insert(replace=True) replaces rows with the same primary key on every backend."""
    schema = dj.Schema(f"{prefix}_multi_backend_{backend}_replace", connection=connection_by_backend)

    @schema
    class Probe(dj.Entry):
        definition = """
        probe_id : int32
        ---
        label : varchar(16)
        gain = 7 : int32
        unique index(label)
        """

    @schema
    class Tag(dj.Lookup):
        definition = """
        tag : varchar(8)
        """

    try:
        Probe.insert([dict(probe_id=1, label="a", gain=1), dict(probe_id=2, label="b", gain=2)])
        Probe.insert1(dict(probe_id=1, label="c", gain=3), replace=True)
        assert (Probe & "probe_id = 1").fetch1("label", "gain") == ("c", 3)
        # An attribute the insert leaves out takes its default
        Probe.insert1(dict(probe_id=1, label="d"), replace=True)
        assert (Probe & "probe_id = 1").fetch1("label", "gain") == ("d", 7)
        # A new primary key is inserted
        Probe.insert1(dict(probe_id=3, label="e"), replace=True)
        assert len(Probe()) == 3
        # Rows from a query
        Probe.insert(Probe.proj(label="concat(label, 'x')", gain="gain + 1"), replace=True)
        assert sorted(Probe.to_arrays("label").tolist()) == ["bx", "dx", "ex"]
        # A table with only primary key attributes
        Tag.insert1(dict(tag="x"))
        Tag.insert1(dict(tag="x"), replace=True)
        assert len(Tag()) == 1
    finally:
        schema.drop(prompt=False)


@pytest.mark.backend_agnostic
def test_insert_replace_and_skip_without_declared_key(connection_by_backend, backend, prefix):
    """A table that declares no primary key holds one row, which replace=True and skip_duplicates=True respect."""
    schema = dj.Schema(f"{prefix}_multi_backend_{backend}_singleton", connection=connection_by_backend)

    @schema
    class Setting(dj.Lookup):
        definition = """
        ---
        value : int32
        """

    try:
        Setting.insert1(dict(value=3))
        Setting.insert1(dict(value=5), skip_duplicates=True)
        assert Setting.to_dicts() == [dict(value=3)]
        Setting.insert1(dict(value=5), replace=True)
        assert Setting.to_dicts() == [dict(value=5)]
    finally:
        schema.drop(prompt=False)


def _replace_schema(connection, backend, prefix, name):
    """Probe (unique label) and Session, which refers to Probe."""
    schema = dj.Schema(f"{prefix}_multi_backend_{backend}_{name}", connection=connection)

    @schema
    class Probe(dj.Entry):
        definition = """
        probe_id : int32
        ---
        label : varchar(16)
        gain = 7 : int32
        unique index(label)
        """

    @schema
    class Session(dj.Entry):
        definition = """
        -> Probe
        session : int32
        """

    return schema, Probe, Session


@pytest.mark.backend_agnostic
def test_insert_replace_refuses_a_referenced_row(connection_by_backend, backend, prefix):
    """Replacing a row that other rows refer to raises IntegrityError on every backend, and writes nothing."""
    schema, Probe, Session = _replace_schema(connection_by_backend, backend, prefix, "replace_ref")
    try:
        Probe.insert([dict(probe_id=1, label="a"), dict(probe_id=2, label="b")])
        Session.insert1(dict(probe_id=1, session=1))
        with pytest.raises(dj.errors.IntegrityError):
            Probe.insert1(dict(probe_id=1, label="c"), replace=True)
        # The whole call is refused, including the row nothing refers to
        with pytest.raises(dj.errors.IntegrityError):
            Probe.insert([dict(probe_id=2, label="d"), dict(probe_id=1, label="c")], replace=True)
        with pytest.raises(dj.errors.IntegrityError):
            Probe.insert(Probe.proj(label="concat(label, 'x')", gain="gain + 1"), replace=True)
        assert Probe.to_dicts(order_by="probe_id") == [
            dict(probe_id=1, label="a", gain=7),
            dict(probe_id=2, label="b", gain=7),
        ]
        assert len(Session()) == 1
        # Inside a transaction the refused replace leaves the transaction usable
        with connection_by_backend.transaction:
            with pytest.raises(dj.errors.IntegrityError):
                Probe.insert1(dict(probe_id=1, label="c"), replace=True)
            Probe.insert1(dict(probe_id=2, label="e"), replace=True)
        assert Probe.to_dicts(order_by="probe_id") == [
            dict(probe_id=1, label="a", gain=7),
            dict(probe_id=2, label="e", gain=7),
        ]
        # A row of the referring table is itself replaced
        Session.insert1(dict(probe_id=1, session=1), replace=True)
        assert len(Session()) == 1
    finally:
        schema.drop(prompt=False)


@pytest.mark.backend_agnostic
def test_insert_replace_refuses_a_repeated_key(connection_by_backend, backend, prefix):
    """
    The same primary key twice in one replacing insert (DuplicateError), or a key
    left out (DataJointError), is refused before anything is written.
    """
    schema, Probe, _ = _replace_schema(connection_by_backend, backend, prefix, "replace_twice")
    try:
        Probe.insert1(dict(probe_id=1, label="a"))
        with pytest.raises(dj.errors.DuplicateError, match="more than once"):
            Probe.insert([dict(probe_id=1, label="b"), dict(probe_id=1, label="c")], replace=True)
        with pytest.raises(dj.errors.DuplicateError, match="more than once"):
            Probe.insert([dict(probe_id=2, label="b"), dict(probe_id=2, label="c")], replace=True)
        with pytest.raises(dj.DataJointError, match="probe_id"):
            Probe.insert1(dict(label="b"), replace=True)
        assert Probe.to_dicts() == [dict(probe_id=1, label="a", gain=7)]
    finally:
        schema.drop(prompt=False)


@pytest.mark.backend_agnostic
def test_insert_replace_refuses_a_unique_index_match(connection_by_backend, backend, prefix):
    """A new row matching a different row on a unique index raises DuplicateError; no row is deleted."""
    schema, Probe, _ = _replace_schema(connection_by_backend, backend, prefix, "replace_unique")
    try:
        Probe.insert([dict(probe_id=1, label="a", gain=1), dict(probe_id=2, label="b", gain=2)])
        expected = [dict(probe_id=1, label="a", gain=1), dict(probe_id=2, label="b", gain=2)]
        with pytest.raises(dj.errors.DuplicateError):
            Probe.insert1(dict(probe_id=1, label="b"), replace=True)
        with pytest.raises(dj.errors.DuplicateError):
            Probe.insert1(dict(probe_id=3, label="a"), replace=True)
        with pytest.raises(dj.errors.DuplicateError):
            Probe.insert((Probe & "probe_id = 1").proj(label="'b'", gain="gain + 0"), replace=True)
        assert Probe.to_dicts(order_by="probe_id") == expected
        # The row keeps its own unique value when it is overwritten
        Probe.insert1(dict(probe_id=1, label="a", gain=5), replace=True)
        expected[0]["gain"] = 5
        assert Probe.to_dicts(order_by="probe_id") == expected
        # Two rows may trade unique values in one call: each overwrites only its own row
        Probe.insert([dict(probe_id=1, label="b"), dict(probe_id=2, label="a")], replace=True)
        assert Probe.to_dicts(order_by="probe_id") == [
            dict(probe_id=1, label="b", gain=7),
            dict(probe_id=2, label="a", gain=7),
        ]
        # Inside a transaction the refusal undoes the delete that preceded it
        try:
            with connection_by_backend.transaction:
                with pytest.raises(dj.errors.DuplicateError):
                    Probe.insert1(dict(probe_id=1, label="a"), replace=True)
                if backend != "duckdb":  # the in-memory backend aborts the transaction instead
                    assert len(Probe & "probe_id = 1") == 1
                raise RuntimeError("roll back")
        except RuntimeError:
            pass
        assert Probe.to_dicts(order_by="probe_id") == [
            dict(probe_id=1, label="b", gain=7),
            dict(probe_id=2, label="a", gain=7),
        ]
    finally:
        schema.drop(prompt=False)


@pytest.mark.backend_agnostic
def test_insert_replace_resets_job_metadata(connection_by_backend, backend, prefix):
    """An overwritten row's hidden _job_* attributes take their defaults, like every attribute left out."""
    original = dj.config.jobs.add_job_metadata
    dj.config.jobs.add_job_metadata = True
    connection_by_backend._config.jobs.add_job_metadata = True
    schema = dj.Schema(f"{prefix}_multi_backend_{backend}_replace_jobs", connection=connection_by_backend)
    try:

        @schema
        class Source(dj.Lookup):
            definition = """
            source_id : int32
            """
            contents = [dict(source_id=1)]

        @schema
        class Result(dj.Compute):
            definition = """
            -> Source
            ---
            value : int32
            """

            def make(self, key):
                self.insert1(dict(key, value=1))

        Result.populate()
        assert "_job_start_time" in Result.heading._attributes
        assert (Result & "_job_start_time IS NOT NULL").to_dicts() == [dict(source_id=1, value=1)]
        Result.insert1(dict(source_id=1, value=2), replace=True, allow_direct_insert=True)
        assert Result.to_dicts() == [dict(source_id=1, value=2)]
        assert len(Result & "_job_start_time IS NULL") == 1
    finally:
        dj.config.jobs.add_job_metadata = original
        connection_by_backend._config.jobs.add_job_metadata = original
        schema.drop(prompt=False)


@pytest.mark.backend_agnostic
def test_insert_replace_single_precision_key(connection_by_backend, backend, prefix):
    """A row keyed on a float32 attribute is overwritten, from rows and from a query."""
    schema = dj.Schema(f"{prefix}_multi_backend_{backend}_replace_float", connection=connection_by_backend)
    try:

        @schema
        class Reading(dj.Entry):
            definition = """
            level : float32
            ---
            value : int32
            """

        Reading.insert([dict(level=0.1, value=1), dict(level=0.7, value=1)])
        Reading.insert1(dict(level=0.1, value=2), replace=True)
        assert len(Reading()) == 2
        assert (Reading & "value = 2").fetch1("level") == pytest.approx(0.1)
        # The same key given twice, written differently, is still the same key
        with pytest.raises(dj.errors.DuplicateError, match="more than once"):
            Reading.insert([dict(level=0.1, value=3), dict(level=0.10000000149, value=4)], replace=True)
        Reading.insert(Reading.proj(value="value + 10"), replace=True)
        assert sorted(row["value"] for row in Reading.to_dicts()) == [11, 12]
    finally:
        schema.drop(prompt=False)
