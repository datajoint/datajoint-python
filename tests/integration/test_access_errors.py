"""
A user whom the server refuses an operation gets an AccessError that names the
operation and the server's reason, and the refused operation changes nothing.
"""

import pytest

import datajoint as dj
from datajoint.errors import AccessError
from datajoint.lineage import get_table_lineages

USER = "djlimited"


@pytest.fixture
def lab(connection_by_backend, prefix):
    """A schema with a foreign key, declared by an administrator."""
    name = f"{prefix}_access_{connection_by_backend.adapter.backend}"
    schema = dj.Schema(name, connection=connection_by_backend)
    schema.drop(prompt=False)
    schema = dj.Schema(name, connection=connection_by_backend)

    @schema
    class Subject(dj.Manual):
        definition = """
        subject_id : int32
        """

    @schema
    class Session(dj.Manual):
        definition = """
        -> Subject
        ---
        n_trials : int32
        """

    Subject.insert1((1,))
    Session.insert1((1, 10))
    yield schema
    schema.drop(prompt=False)


@pytest.fixture
def limited(lab):
    """Connect as a user who can read the schema and has the given additional privileges."""
    admin = lab.connection
    if admin.adapter.backend not in ("mysql", "postgresql"):
        pytest.skip("this backend has no user accounts")
    postgres = admin.adapter.backend == "postgresql"
    connections = []

    def connect(*privileges):
        granted = ", ".join(("SELECT", *privileges))
        if postgres:
            admin.query(f"CREATE ROLE {USER} LOGIN PASSWORD '{USER}'")
            admin.query(f'GRANT USAGE ON SCHEMA "{lab.database}" TO {USER}')
            admin.query(f'GRANT {granted} ON ALL TABLES IN SCHEMA "{lab.database}" TO {USER}')
        else:
            admin.query(f"CREATE USER {USER} IDENTIFIED BY '{USER}'")
            admin.query(f"GRANT {granted} ON `{lab.database}`.* TO {USER}")
        connections.append(
            dj.Connection(
                admin.conn_info["host"],
                USER,
                USER,
                port=admin.conn_info["port"],
                backend=admin.adapter.backend,
            )
        )
        return connections[-1]

    yield connect
    for connection in connections:
        connection.close()
    if postgres:
        admin.query(f"DROP OWNED BY {USER}")
        admin.query(f"DROP ROLE {USER}")
    else:
        admin.query(f"DROP USER {USER}")


def _classes(schema, connection):
    view = dj.Schema(schema.database, connection=connection, create_schema=False)
    names = {}
    view.make_classes(names)
    return view, names["Subject"], names["Session"]


def test_refused_rows_name_the_table(lab, limited):
    _, Subject, Session = _classes(lab, limited())
    operations = [
        lambda: Subject.insert1((2,)),
        lambda: Session.update1({"subject_id": 1, "n_trials": 11}),
        lambda: (Session & {"subject_id": 1}).delete_quick(),
    ]
    for operation, table in zip(operations, ("subject", "session", "session")):
        with pytest.raises(AccessError, match=rf"^Insufficient privileges: .*denied.*{table}[^\n]*$"):
            operation()


def test_refused_drop_keeps_the_lineage(lab, limited):
    _, _, Session = _classes(lab, limited("INSERT", "UPDATE", "DELETE"))
    before = get_table_lineages(lab.connection, lab.database, "session")
    assert before["subject_id"]
    for drop in (lambda: Session().drop_quick(), lambda: Session.drop(prompt=False)):
        with pytest.raises(AccessError, match=r"^Cannot drop table .*session.*Insufficient privileges: "):
            drop()
    assert "session" in lab.list_tables()
    assert get_table_lineages(lab.connection, lab.database, "session") == before


def test_drop_removes_the_lineage(lab):
    dj.FreeTable(lab.connection, lab.connection.adapter.make_full_table_name(lab.database, "session")).drop_quick()
    assert "session" not in lab.list_tables()
    assert not get_table_lineages(lab.connection, lab.database, "session")


@pytest.fixture
def dropper(lab, limited):
    """Connect as a user who can drop the tables but not change the schema's lineage."""
    if lab.connection.adapter.backend == "mysql":
        return limited("DROP")
    connection = limited()
    for table in ("subject", "session"):
        lab.connection.query(f'ALTER TABLE "{lab.database}"."{table}" OWNER TO {USER}')
    return connection


def test_drop_goes_on_when_the_lineage_cannot_be_deleted(lab, dropper, caplog):
    """The table is gone by then, so the refusal is a warning, and a cascading drop reaches every table."""
    _, Subject, _ = _classes(lab, dropper)
    with caplog.at_level("WARNING"):
        Subject.drop(prompt=False)
    assert [r.levelname for r in caplog.records if "its lineage entries remain" in r.message] == ["WARNING"] * 2
    assert "~lineage" not in lab.list_tables() and lab.list_tables() == []
    assert get_table_lineages(lab.connection, lab.database, "subject")

    # a table declared under the name by a user who can change the lineage gets its own
    @lab
    class Subject(dj.Manual):  # noqa: F811
        definition = """
        name : varchar(20)
        """

    assert list(get_table_lineages(lab.connection, lab.database, "subject")) == ["name"]


def test_drop_in_a_transaction_raises_when_the_lineage_cannot_be_deleted(lab, dropper):
    """The refusal ends the transaction on PostgreSQL, so the table is still there and must not be reported as dropped."""
    _, _, Session = _classes(lab, dropper)
    with pytest.raises(AccessError, match="Insufficient privileges"):
        with dropper.transaction:
            Session.drop_quick()
    if lab.connection.adapter.backend == "postgresql":  # MySQL commits a DROP TABLE at once
        assert "session" in lab.list_tables()
        assert get_table_lineages(lab.connection, lab.database, "session")


def test_refused_alter_raises(lab, limited):
    view, Subject, Session = _classes(lab, limited("INSERT", "UPDATE", "DELETE"))
    Session.definition = """
    -> Subject
    ---
    n_trials : int32
    note=""  : varchar(10)
    """
    with pytest.raises(AccessError, match=r"^Cannot alter table .*session.*Insufficient privileges: "):
        Session.alter(prompt=False, context={"Subject": Subject})
    table = dj.FreeTable(lab.connection, Session.full_table_name)
    assert table.heading.names == ["subject_id", "n_trials"]


def test_refused_schema_operations(lab, limited, prefix):
    connection = limited("INSERT", "UPDATE", "DELETE")
    view, *_ = _classes(lab, connection)
    with pytest.raises(AccessError, match=r"no access to it, and it could not be created\. Insufficient privileges: "):
        dj.Schema(f"{prefix}_access_new", connection=connection)
    with pytest.raises(AccessError, match=r"^Cannot drop schema .*Insufficient privileges: "):
        view.drop(prompt=False)
    assert lab.exists

    with pytest.raises(AccessError, match=r"^Cannot declare table .*extra.*Insufficient privileges: "):

        @view
        class Extra(dj.Manual):
            definition = """
            extra_id : int32
            """


def test_table_without_access(lab, limited):
    connection = limited()
    hidden = dj.Schema(f"{lab.database}_hidden", connection=lab.connection)
    try:

        @hidden
        class Secret(dj.Manual):
            definition = """
            secret_id : int32
            """

        with pytest.raises(dj.DataJointError, match="is not defined, or you have no access to it"):
            dj.FreeTable(connection, Secret.full_table_name).to_dicts()
    finally:
        hidden.drop(prompt=False)
