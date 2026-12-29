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

import pandas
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
    """insert(replace=True) was removed in 2.4: it raises on every backend and writes nothing."""
    schema = dj.Schema(f"{prefix}_multi_backend_{backend}_replace", connection=connection_by_backend)

    @schema
    class Probe(dj.Entry):
        definition = """
        probe_id : int32
        ---
        label : varchar(16)
        gain = 7 : int32
        """

    try:
        Probe.insert([dict(probe_id=1, label="a", gain=1), dict(probe_id=2, label="b", gain=2)])
        removed = [
            lambda: Probe.insert1(dict(probe_id=1, label="c"), replace=True),
            lambda: Probe.insert([dict(probe_id=3, label="d")], replace=True),
            lambda: Probe.insert(Probe.proj(label="concat(label, 'x')", gain="gain + 1"), replace=True),
            lambda: Probe.insert_dataframe(pandas.DataFrame(dict(probe_id=[1], label=["c"])), replace=True),
        ]
        for insert in removed:
            with pytest.raises(dj.DataJointError, match="removed in DataJoint 2.4. Delete the rows .* in one transaction"):
                insert()
        assert Probe.to_dicts(order_by="probe_id") == [
            dict(probe_id=1, label="a", gain=1),
            dict(probe_id=2, label="b", gain=2),
        ]
    finally:
        schema.drop(prompt=False)


@pytest.mark.backend_agnostic
def test_insert_skip_without_declared_key(connection_by_backend, backend, prefix):
    """A table that declares no primary key holds one row, which skip_duplicates=True respects."""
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
    finally:
        schema.drop(prompt=False)
