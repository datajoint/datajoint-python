"""
The in-memory backend (database.backend = "duckdb", #1795): what it does that the
servers do not need to, and what it refuses.

No container is needed: each test opens its own database in memory.
"""

import datetime
import subprocess
import sys
import uuid

import pytest

import datajoint as dj
from datajoint.errors import AccessError, DataJointError, DuplicateError, IntegrityError

duckdb = pytest.importorskip("duckdb")

pytestmark = pytest.mark.duckdb


@pytest.fixture
def conn():
    connection = dj.Connection(backend="duckdb")
    yield connection
    connection.close()


@pytest.fixture
def safemode_off():
    with dj.config.override(safemode=False):
        yield


@pytest.fixture
def lab(conn, safemode_off):
    """Two schemas: a child table in `acquisition` refers to a parent in `lab`."""
    lab = dj.Schema("lab", connection=conn)
    acquisition = dj.Schema("acquisition", connection=conn)

    @lab
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        ---
        species : varchar(8)
        """

    @acquisition
    class Session(dj.Entry):
        definition = """
        -> Subject
        session : int16
        ---
        -> [nullable] Subject.proj(partner="subject_id")
        """

    return Subject, Session, lab, acquisition


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------


def test_connection_needs_no_credentials(conn):
    assert conn.is_connected
    assert conn.query("SELECT 1").fetchone() == (1,)
    assert conn.connection_id == 0
    assert "in-memory" in repr(conn)


@pytest.mark.parametrize("argument", ["host", "user", "password", "port", "use_tls"])
def test_server_arguments_are_refused(argument):
    value = {"port": 5432, "use_tls": True}.get(argument, "x")
    with pytest.raises(DataJointError, match=argument):
        dj.Connection(backend="duckdb", **{argument: value})


def test_server_settings_in_config_are_ignored():
    with dj.config.override(database__host="nowhere.invalid", database__user="nobody", database__password="x"):
        connection = dj.Connection(backend="duckdb")
        assert connection.query("SELECT 2").fetchone() == (2,)
        connection.close()


def test_mysql_port_in_config_is_ignored():
    """Port 3306 is refused only when no backend is set."""
    with dj.config.override(database__port=3306):
        connection = dj.Connection(backend="duckdb")
        assert connection.query("SELECT 3").fetchone() == (3,)
        connection.close()
    with dj.config.override(database__backend="duckdb", database__port=3306):
        connection = dj.Connection()
        assert connection.query("SELECT 4").fetchone() == (4,)
        connection.close()


def test_instance_opens_its_own_database():
    first, second = dj.Instance(backend="duckdb"), dj.Instance(backend="duckdb")
    first.Schema("only_here")
    assert "only_here" in dj.list_schemas(first.connection)
    assert "only_here" not in dj.list_schemas(second.connection)
    assert first.connection != second.connection


def test_conn_reads_the_setting():
    import datajoint.instance as instance_module

    saved = instance_module._singleton_connection
    instance_module._singleton_connection = None
    try:
        with dj.config.override(database__backend="duckdb"):
            connection = dj.conn()
            assert not connection.adapter.connects_to_server
            with pytest.raises(DataJointError, match="user"):
                dj.conn(user="root")
            connection.query("CREATE SCHEMA kept")
            assert "kept" in dj.list_schemas(connection)
            fresh = dj.conn(reset=True)
            assert "kept" not in dj.list_schemas(fresh)
            with pytest.raises(DataJointError, match="closed"):
                connection.query("SELECT 1")
            fresh.close()
    finally:
        instance_module._singleton_connection = saved


def test_closed_database_is_not_reopened(conn):
    conn.close()
    assert not conn.is_connected
    with pytest.raises(DataJointError, match="closed"):
        conn.query("SELECT 1")
    with pytest.raises(DataJointError, match="cannot be reopened"):
        conn.connect()


def _setting(connection, name):
    return connection.query(f"SELECT current_setting('{name}')").fetchone()[0]


def test_resource_settings_apply_when_the_connection_opens(tmp_path):
    spill = str(tmp_path / "spill")
    with dj.config.override(
        database__duckdb__memory_limit="512MiB", database__duckdb__threads=2, database__duckdb__temp_directory=spill
    ):
        connection = dj.Connection(backend="duckdb")
    try:
        assert _setting(connection, "memory_limit") == "512.0 MiB"
        assert _setting(connection, "threads") == 2
        assert _setting(connection, "temp_directory") == spill
        # The settings are locked once the database is open
        with pytest.raises(DataJointError, match="settings cannot change once it is open"):
            connection.query("SET threads = 1")
    finally:
        connection.close()


def test_resource_settings_default_to_duckdb_defaults():
    connection = dj.Connection(backend="duckdb")
    reference = duckdb.connect(":memory:")
    try:
        for name in ("memory_limit", "threads"):
            assert _setting(connection, name) == reference.execute(f"SELECT current_setting('{name}')").fetchone()[0]
    finally:
        reference.close()
        connection.close()


def test_refused_resource_setting_raises_when_the_connection_opens():
    # Well formed, but more than DuckDB can count
    with dj.config.override(database__duckdb__memory_limit="1e30TB"):
        with pytest.raises(DataJointError, match="database.duckdb.memory_limit"):
            dj.Connection(backend="duckdb")


def test_running_out_of_memory_names_the_setting(safemode_off):
    with dj.config.override(database__duckdb__memory_limit="1MB"):
        connection = dj.Connection(backend="duckdb")
    try:
        with pytest.raises(DataJointError, match="database.duckdb.memory_limit"):
            schema = dj.Schema("tight", connection=connection)

            @schema
            class Wide(dj.Entry):
                definition = """
                k : int32
                ---
                v : varchar(64)
                """

            Wide.insert([dict(k=i, v="x" * 60) for i in range(20000)])
    finally:
        connection.close()


def test_instance_takes_resource_settings():
    instance = dj.Instance(backend="duckdb", database__duckdb__threads=3)
    try:
        assert _setting(instance.connection, "threads") == 3
    finally:
        instance.connection.close()


def test_import_does_not_import_duckdb():
    code = "import sys, datajoint; print('duckdb' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code], capture_output=True, text=True).stdout.strip() == "False"


def test_missing_package_names_the_extra(monkeypatch):
    from datajoint.adapters import duckdb as adapter_module

    monkeypatch.setitem(sys.modules, "duckdb", None)  # import duckdb now raises ImportError
    with pytest.raises(DataJointError, match=r"datajoint\[duckdb\]"):
        adapter_module.DuckDBAdapter()


# ---------------------------------------------------------------------------
# SQL confined to the database
# ---------------------------------------------------------------------------


def test_more_than_one_statement_is_refused(conn):
    conn.query("CREATE TABLE main.t (a INTEGER)")
    with pytest.raises(DataJointError, match="more than one statement"):
        conn.query("SELECT 1; DROP TABLE main.t")
    assert conn.query("SELECT count(*) FROM main.t").fetchone() == (0,)


@pytest.mark.parametrize("sql", ["ATTACH ':memory:' AS other", "DETACH memory", "USE temp"])
def test_other_databases_are_refused(conn, sql):
    with pytest.raises(DataJointError, match="one database"):
        conn.query(sql)


def test_file_access_and_settings_are_locked(conn, tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("a\n1\n")
    with pytest.raises(AccessError, match="cannot read or write files"):
        conn.query(f"SELECT * FROM read_csv('{path}')")
    with pytest.raises(DataJointError, match="settings cannot change once it is open"):
        conn.query("SET enable_external_access = true")


# ---------------------------------------------------------------------------
# Names
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["main", "MAIN", "temp", "memory", "system", "information_schema", "pg_catalog"])
def test_reserved_schema_names_are_refused(conn, name):
    with pytest.raises(DataJointError, match="reserved"):
        dj.Schema(name, connection=conn)


def test_schema_names_differing_by_case_are_refused(conn):
    dj.Schema("Lab", connection=conn)
    with pytest.raises(DataJointError, match="case"):
        dj.Schema("lab", connection=conn)


# ---------------------------------------------------------------------------
# Foreign keys recorded and checked by DataJoint
# ---------------------------------------------------------------------------


def test_cross_schema_foreign_key_is_recorded(lab):
    Subject, Session, *_ = lab
    rows = Session.connection.query(Session.connection.adapter.get_foreign_keys_sql("acquisition", "session")).fetchall()
    assert {(r[1], r[2], r[3]) for r in rows} == {
        ("subject_id", "subject", "subject_id"),
        ("partner", "subject", "subject_id"),
    }
    assert set(Session.parents()) == {Subject.full_table_name}
    assert Session.full_table_name in Subject.children()


def test_insert_refers_to_missing_parent(lab):
    Subject, Session, *_ = lab
    Subject.insert1(dict(subject_id=1, species="mouse"))
    Session.insert1(dict(subject_id=1, session=1))  # NULL partner is not checked
    with pytest.raises(IntegrityError, match="foreign key"):
        Session.insert1(dict(subject_id=2, session=1))
    with pytest.raises(IntegrityError):
        Session.insert1(dict(subject_id=1, session=2, partner=9))
    with pytest.raises(IntegrityError):
        Session.update1(dict(subject_id=1, session=1, partner=9))
    Subject.insert1(dict(subject_id=9, species="rat"))
    Session.update1(dict(subject_id=1, session=1, partner=9))
    assert Session.fetch1("partner") == 9


def test_insert_from_query_is_checked(lab):
    Subject, Session, lab_schema, _ = lab

    @lab_schema
    class Planned(dj.Lookup):
        definition = """
        subject_id : int32
        session : int16
        """
        contents = [(1, 1), (2, 1)]

    Subject.insert1(dict(subject_id=1, species="mouse"))
    with pytest.raises(IntegrityError):
        Session.insert(Planned())
    assert len(Session()) == 0
    Session.insert(Planned & {"subject_id": 1})
    assert len(Session()) == 1


def test_failed_check_leaves_the_transaction_usable(lab):
    Subject, Session, *_ = lab
    conn = Subject.connection
    with conn.transaction:
        Subject.insert1(dict(subject_id=1, species="mouse"))
        with pytest.raises(IntegrityError):
            Session.insert1(dict(subject_id=2, session=1))
        Session.insert1(dict(subject_id=1, session=1))
    assert len(Session()) == 1


def test_duplicate_aborts_the_transaction(lab):
    Subject, *_ = lab
    conn = Subject.connection
    with pytest.raises(DuplicateError):
        with conn.transaction:
            Subject.insert1(dict(subject_id=1, species="mouse"))
            Subject.insert1(dict(subject_id=1, species="mouse"))
    assert len(Subject()) == 0


def test_query_after_an_aborted_transaction_names_the_cause(conn):
    """After an error aborts a transaction, the next query says to cancel it."""
    conn.start_transaction()
    try:
        with pytest.raises(duckdb.ConversionException):
            conn.query("SELECT CAST('x' AS INTEGER)")
        with pytest.raises(DataJointError, match="aborted the transaction; cancel it"):
            conn.query("SELECT 1")
    finally:
        conn.cancel_transaction()
    assert conn.query("SELECT 1").fetchone() == (1,)


def test_delete_quick_and_cascading_delete(lab):
    Subject, Session, *_ = lab
    Subject.insert([dict(subject_id=1, species="mouse"), dict(subject_id=2, species="rat")])
    Session.insert([dict(subject_id=1, session=1, partner=None), dict(subject_id=2, session=1, partner=1)])
    with pytest.raises(IntegrityError, match="delete"):
        (Subject & {"subject_id": 1}).delete_quick()
    (Subject & {"subject_id": 1}).delete(prompt=False)  # cascades across schemas
    assert Subject.to_arrays("subject_id").tolist() == [2]
    assert len(Session()) == 0


def test_drop_quick_and_schema_drop_are_refused_while_referenced(lab):
    Subject, Session, lab_schema, acquisition = lab
    with pytest.raises(IntegrityError, match="drop"):
        Subject.drop_quick()
    with pytest.raises(IntegrityError, match="drop"):
        lab_schema.drop(prompt=False)
    acquisition.drop(prompt=False)
    lab_schema.drop(prompt=False)
    assert Subject.connection.query('SELECT count(*) FROM "main"."~foreign_keys"').fetchone() == (0,)


def test_drop_cascades_across_schemas(lab):
    Subject, Session, *_ = lab
    Subject.drop(prompt=False)
    assert not Session().is_declared and not Subject().is_declared


def test_rolled_back_drop_keeps_its_foreign_keys_checked(lab):
    Subject, Session, *_ = lab
    Subject.insert([dict(subject_id=1, species="mouse"), dict(subject_id=2, species="rat")])
    Session.insert1(dict(subject_id=1, session=1))
    with pytest.raises(RuntimeError):
        with Session.connection.transaction:
            Session.drop_quick()
            # A foreign-key read after the drop, inside the transaction
            (Subject & "subject_id=2").delete_quick()
            raise RuntimeError("roll back")
    assert len(Session()) == 1
    with pytest.raises(IntegrityError):
        (Subject & "subject_id=1").delete_quick()


def test_aggregation_keeps_renamed_attributes(lab):
    Subject, Session, *_ = lab
    Subject.insert([dict(subject_id=1, species="mouse"), dict(subject_id=2, species="rat")])
    Session.insert([dict(subject_id=1, session=1), dict(subject_id=1, session=2)])
    result = Subject.proj(kind="species").aggr(Session, ..., n="count(session)").to_dicts(order_by="subject_id")
    assert result == [dict(subject_id=1, kind="mouse", n=2), dict(subject_id=2, kind="rat", n=0)]


def test_unloaded_schema_blocks_delete(lab):
    Subject, Session, *_ = lab
    Subject.insert1(dict(subject_id=1, species="mouse"))
    Session.insert1(dict(subject_id=1, session=1))
    # A connection that has activated only `lab` still sees the records of `acquisition`
    other = dj.FreeTable(Subject.connection, Subject.full_table_name)
    other.connection.schemas.pop("acquisition")
    other.delete(prompt=False)
    assert len(Session()) == 0


def test_delete_checks_the_foreign_keys_of_every_batch(lab, monkeypatch):
    """A delete that would leave a row without its parent raises, whichever batch of keys holds the parent."""
    from datajoint import delete, foreign_key_catalog
    from datajoint.expand import Keys

    Subject, Session, *_ = lab
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    Subject.insert([dict(subject_id=i, species="mouse") for i in range(5)])
    Session.insert1(dict(subject_id=4, session=1))
    name = Subject.full_table_name
    lists = delete.KeyLists(Subject.connection)
    keys = lists.materialize(name, ["subject_id"], True)
    assert isinstance(keys, Keys)
    with pytest.raises(IntegrityError, match="Cannot delete or update a parent row"):
        lists.delete(name, keys)
    assert len(Subject()) == 5  # checked before the first batch is deleted
    assert len(list(foreign_key_catalog.referring_rows(Subject.connection, name))) == 2
    Subject.delete(prompt=False)
    assert len(Subject()) == len(Session()) == 0


# ---------------------------------------------------------------------------
# Object storage
# ---------------------------------------------------------------------------


def test_store_writes_without_garbage_collection(conn, safemode_off, tmp_path):
    """Store-backed values are written, rewritten, copied and read; no labels are kept, and collection is refused."""
    from datajoint import gc

    stores = {"default": "local", "local": {"protocol": "file", "location": str(tmp_path)}}
    with dj.config.override(stores=stores):
        schema = dj.Schema("stored", connection=conn)

        @schema
        class Trace(dj.Entry):
            definition = """
            trace_id : int32
            ---
            signal : <blob@local>
            """

        @schema
        class TraceCopy(dj.Entry):
            definition = Trace.definition

        Trace.insert([dict(trace_id=i, signal=[1, 2, 3]) for i in range(2)])
        Trace.insert1(dict(trace_id=2, signal=[1, 2, 3]))  # reuses the stored file
        TraceCopy.insert(Trace & "trace_id > 0")  # copied within the schema
        TraceCopy.insert((Trace & "trace_id = 0").to_dicts())
        assert len(TraceCopy()) == 3
        assert (TraceCopy & "trace_id = 2").fetch1("signal") == [1, 2, 3]
        assert "~gc_mark" not in {row[0] for row in conn.query(conn.adapter.list_tables_sql("stored")).fetchall()}
        with pytest.raises(DataJointError, match="does not run on an in-memory database"):
            gc.GarbageCollector(schema, store="local")


# ---------------------------------------------------------------------------
# Types
# ---------------------------------------------------------------------------


@pytest.fixture
def typed(conn, safemode_off):
    schema = dj.Schema("types", connection=conn)

    @schema
    class Typed(dj.Lookup):
        definition = """
        id : int32
        ---
        code : char(3)
        name : varchar(5)
        amount : decimal(38, 2)
        precise = null : datetime(3)
        exact = null : datetime
        uid = null : uuid
        flag = 0 : bool
        level = "low" : enum("low", "high")
        created = CURRENT_TIMESTAMP : datetime(3)
        doc = null : json
        payload = null : <blob>
        """

    return Typed


def test_core_types_round_trip(typed):
    value = uuid.uuid4()
    typed.insert1(
        dict(id=1, code="ab", name="five5", amount="12.34", uid=value, flag=True, doc={"a": [1, 2]}, payload={"x": 1})
    )
    row = typed.fetch1()
    assert row["code"] == "ab"  # not padded
    assert row["uid"] == value
    assert row["flag"] in (True, 1)
    assert row["level"] == "low"
    assert row["doc"] == {"a": [1, 2]}
    assert row["payload"] == {"x": 1}
    assert isinstance(row["created"], datetime.datetime) and row["created"].tzinfo is None
    assert row["created"].microsecond % 1000 == 0
    assert (typed & {"uid": value}).fetch1("id") == 1


def test_declared_lengths_are_checked(typed):
    with pytest.raises(DataJointError, match="longer"):
        typed.insert1(dict(id=1, code="abcd", name="x", amount=1))
    with pytest.raises(DataJointError, match="longer"):
        typed.insert1(dict(id=1, code="a", name="sixsix", amount=1))


def test_datetime_is_rounded_to_its_precision(typed):
    moment = datetime.datetime(2026, 1, 2, 3, 4, 5, 123_600)
    typed.insert1(dict(id=1, code="a", name="b", amount=1, precise=moment, exact=moment))
    row = typed.fetch1()
    assert row["precise"] == datetime.datetime(2026, 1, 2, 3, 4, 5, 124_000)
    assert row["exact"] == moment
    # A string is rounded as a datetime is, as the servers do
    typed.insert1(dict(id=2, code="a", name="b", amount=1, precise="2026-01-01 00:00:00.9999"))
    assert (typed & "id=2").fetch1("precise") == datetime.datetime(2026, 1, 1, 0, 0, 1)


def test_float32_out_of_range_is_refused(conn, safemode_off):
    schema = dj.Schema("floats", connection=conn)

    @schema
    class Single(dj.Lookup):
        definition = """
        id : int32
        ---
        value : float32
        """

    with pytest.raises(DataJointError, match="out of range"):
        Single.insert1(dict(id=1, value=1e39))
    Single.insert1(dict(id=2, value=3e38))
    assert Single.fetch1("value") == pytest.approx(3e38)


def test_current_timestamp_default_reads_back(conn, safemode_off):
    schema = dj.Schema("stamps", connection=conn)

    @schema
    class Stamped(dj.Entry):
        definition = """
        id : int32
        ---
        stamp = CURRENT_TIMESTAMP : datetime(3)
        """

    assert Stamped.heading.attributes["stamp"].default == "CURRENT_TIMESTAMP(3)"
    assert "stamp=CURRENT_TIMESTAMP(3)" in Stamped.describe(printout=False).replace(" ", "")
    Stamped.insert1(dict(id=1))
    assert Stamped.fetch1("stamp").microsecond % 1000 == 0


def test_alter_is_refused(conn, safemode_off):
    schema = dj.Schema("revised", connection=conn)

    @schema
    class Note(dj.Lookup):
        definition = """
        id : int32
        ---
        text : varchar(8)
        """

    Note.definition = """
    id : int32
    ---
    text : varchar(16)
    """
    with pytest.raises(DataJointError, match="declare the schema again"):
        Note.alter(prompt=False)
    with pytest.raises(DataJointError, match="declare the schema again"):
        described = Note.describe(printout=False)
        dj.declare.alter(Note.definition, described, {}, conn.adapter, full_table_name=Note.full_table_name)
    assert Note.heading.attributes["text"].type == "varchar(8)"


def test_percent_signs_in_declared_text_are_kept(conn, safemode_off):
    schema = dj.Schema("percent", connection=conn)

    @schema
    class Ratio(dj.Lookup):
        definition = """
        # 50%s done, 10% left
        id : int32
        ---
        note = "a%sb" : varchar(8)   # 20%s ratio
        level = "100%" : enum('100%', 'a%sb')
        """

    Ratio.insert1(dict(id=1))
    Ratio.insert1(dict(id=2, level="a%sb"))
    assert Ratio.heading.attributes["note"].comment == "20%s ratio"
    assert Ratio.heading.table_status["comment"] == "50%s done, 10% left"
    assert (Ratio & "id=1").fetch1("note", "level") == ("a%sb", "100%")
    assert len(Ratio & {"level": "a%sb"}) == 1
    assert len(Ratio & "note LIKE 'a%'") == 2


def test_placeholders_must_match_the_arguments(conn):
    with pytest.raises(DataJointError, match="placeholders"):
        conn.query("SELECT %s")
    assert conn.query("SELECT %s, '%s'", args=(1,)).fetchone() == (1, "%s")


def test_types_beyond_duckdb_are_refused(conn):
    schema = dj.Schema("refused", connection=conn)
    with pytest.raises(DataJointError, match="38"):

        @schema
        class Wide(dj.Lookup):
            definition = """
            id : int32
            ---
            amount : decimal(39, 2)
            """

    with pytest.raises(DataJointError, match="6 fractional"):

        @schema
        class Fine(dj.Lookup):
            definition = """
            id : int32
            ---
            moment : datetime(7)
            """


def test_auto_increment_uses_a_sequence(conn, safemode_off):
    schema = dj.Schema("counter", connection=conn)

    @schema
    class Counter(dj.Entry):
        definition = """
        id : int auto_increment
        ---
        label : varchar(8)
        """

    Counter.insert([dict(label="a"), dict(label="b")])
    assert Counter.to_arrays("id", order_by="id").tolist() == [1, 2]
    assert Counter.heading.attributes["id"].autoincrement


# ---------------------------------------------------------------------------
# One process
# ---------------------------------------------------------------------------


def test_populate_with_several_processes_is_refused(conn, safemode_off):
    schema = dj.Schema("compute", connection=conn)

    @schema
    class Source(dj.Lookup):
        definition = """
        n : int32
        """
        contents = [(1,), (2,)]

    @schema
    class Square(dj.Compute):
        definition = """
        -> Source
        ---
        sq : int32
        """

        def make(self, key):
            self.insert1(dict(key, sq=key["n"] ** 2))

    for processes in (2, 0, None):  # 0 and None mean one process per CPU
        with pytest.raises(DataJointError, match="process"):
            Square.populate(processes=processes)
    Square.populate(reserve_jobs=True)
    assert sorted(Square.to_arrays("sq").tolist()) == [1, 4]
