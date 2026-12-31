"""
A delete reads the keys it must not evaluate live into key lists in client memory.

The keys go back to the server as query parameters, in batches of
``KEY_BATCH_SIZE``. Each key type must compare equal to the stored value when
sent back, a DELETE that runs once for each batch must delete exactly the rows
the preview counts, an empty key list deletes nothing, and a login without the
privilege to create temporary tables can delete.
"""

import datetime
import decimal
import time
import uuid
from unittest import mock

import pytest

import datajoint as dj
from datajoint import delete
from datajoint.delete import KeyLists


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, on each backend."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_dkeys_{backend}_{test_id}"[:64]
    connection_by_backend.query(connection_by_backend.adapter.drop_schema_sql(schema_name))
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.is_connected:
        connection_by_backend.query(connection_by_backend.adapter.drop_schema_sql(schema_name))


@pytest.fixture
def statements():
    """Every statement the delete's key lists run, as (sql, args)."""
    recorded = []
    run = KeyLists.run

    def recording_run(self, sql, args=()):
        recorded.append((sql, tuple(args)))
        return run(self, sql, args)

    with mock.patch.object(KeyLists, "run", recording_run):
        yield recorded


def _rows(tables):
    return {t.full_table_name: len(t()) for t in tables}


def _deletes(statements, table):
    return [sql for sql, _ in statements if sql.startswith(f"DELETE FROM {table.full_table_name}")]


STRINGS = ["back\\slash", "per%cent", "under_score", "quo'te", 'double"quote', "semi;colon", "ünïcödé", "*/ end", "plain"]

# (type, values) for both backends
KEY_TYPES = {
    "varchar": ("varchar(32)", STRINGS),
    "char": ("char(12)", ["a%", "b_", "c\\", "d'"]),
    "datetime": (
        "datetime(6)",
        [
            datetime.datetime(2026, 1, 2, 3, 4, 5, 678901),
            datetime.datetime(2026, 1, 2, 3, 4, 5, 678902),
            datetime.datetime(1999, 12, 31, 23, 59, 59, 999999),
            datetime.datetime(2026, 1, 2, 3, 4, 5),
        ],
    ),
    "datetime_seconds": ("datetime", [datetime.datetime(2026, 1, 2, 3, 4, s) for s in range(5)]),
    "date": ("date", [datetime.date(2026, 1, d) for d in range(1, 6)]),
    "float32": ("float32", [0.1, 1 / 3, 1e-7, -2.5, 16777217.0, 3.4e38]),
    "float64": ("float64", [0.1, 0.1 + 0.2, 1 / 3, 123456789.123456789, -2.5e-300, 1.7976931348623157e308]),
    "decimal": ("decimal(12,4)", [decimal.Decimal(v) for v in ("1.1000", "-0.0001", "12345678.9012", "0")]),
    "uuid": ("uuid", [uuid.UUID(int=i * 0x0101010101010101) for i in range(1, 6)] + [uuid.UUID(int=2**128 - 1)]),
    # an enum value holding % cannot be declared yet (the CREATE TABLE does not escape it)
    "enum": ("enum('a_b', 'c d', 'e''f', 'plain')", ["a_b", "c d", "e'f", "plain"]),
    "int64": ("int64", [-(2**63), -1, 0, 1, 2**63 - 1]),
    "int8": ("int8", [-128, -1, 0, 1, 127]),
}

# native types on one backend only
NATIVE_KEY_TYPES = {
    "mysql": {
        "bigint_unsigned": ("bigint unsigned", [0, 1, 2**63, 2**64 - 1]),
        "time": ("time(6)", [datetime.timedelta(hours=h, microseconds=h * 7) for h in range(5)]),
    },
    "postgresql": {
        "time": ("time(6)", [datetime.time(h, 1, 2, h * 7) for h in range(5)]),
    },
}


def _check_key_type(schema, key_type, values):
    """Delete the items marked 1 through a key list; exactly they and their marks go."""

    @schema
    class Item(dj.Entry):
        definition = f"""
        k : {key_type}
        """

    @schema
    class Mark(dj.Entry):
        definition = """
        -> Item
        ---
        flag : int32
        """

    if key_type == "uuid" and schema.connection.adapter.backend == "postgresql":
        # insert() sends a uuid as bytes, which a PostgreSQL uuid column refuses; insert the text form
        query = schema.connection.query
        for i, v in enumerate(values):
            query(f"INSERT INTO {Item.full_table_name} (k) VALUES (%s)", args=(str(v),))
            query(f"INSERT INTO {Mark.full_table_name} (k, flag) VALUES (%s, %s)", args=(str(v), i % 2))
    else:
        Item.insert([{"k": v} for v in values])
        Mark.insert([{"k": v, "flag": i % 2} for i, v in enumerate(values)])

    # the keys as the server returns them, read without decoding
    def keys(table, where=""):
        rows = schema.connection.query(f"SELECT k FROM {table.full_table_name}{where}").fetchall()
        return sorted(repr(bytes(k) if isinstance(k, memoryview) else k) for (k,) in rows)

    kept = keys(Mark, " WHERE flag = 0")
    dropped = keys(Mark, " WHERE flag = 1")
    assert len(kept) + len(dropped) == len(values)

    seed = Item & (Mark & "flag = 1")  # a seed restricted by a descendant is read into a key list
    counts = seed.cascade().counts()
    before = _rows([Item, Mark])
    deleted = seed.delete(prompt=False)
    assert deleted == counts
    assert counts[Item.full_table_name] == len(dropped) == counts[Mark.full_table_name]
    after = _rows([Item, Mark])
    for name in before:
        assert before[name] - after[name] == counts[name], name

    assert keys(Item) == kept
    assert keys(Mark) == kept


@pytest.mark.parametrize("name", sorted(KEY_TYPES))
def test_keys_of_each_type_round_trip(schema_by_backend, monkeypatch, name):
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)  # several statements, and an IN list of several keys
    key_type, values = KEY_TYPES[name]
    _check_key_type(schema_by_backend, key_type, values)


@pytest.mark.parametrize("name", ["bigint_unsigned", "time"])
def test_native_keys_round_trip(schema_by_backend, db_creds_by_backend, monkeypatch, name):
    native = NATIVE_KEY_TYPES.get(db_creds_by_backend["backend"], {})
    if name not in native:
        pytest.skip(f"{name} is not a key type on {db_creds_by_backend['backend']}")
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    key_type, values = native[name]
    _check_key_type(schema_by_backend, key_type, values)


# (type, the selected values, the unselected values) as PostgreSQL and DuckDB literals. psycopg2
# reads infinity as the largest datetime or date, -infinity as the smallest, 24:00 as
# midnight, and cannot read years outside 1..9999; each pair below would collide.
DATE_TIME_EDGES = [
    (
        "datetime(6)",
        ["'infinity'", "'-infinity'", "'0044-03-15 12:00 BC'", "'12000-01-01'"],
        ["'9999-12-31 23:59:59.999999'", "'0001-01-01 00:00:00'", "'2020-01-01'"],
    ),
    ("date", ["'infinity'", "'-infinity'", "'0044-03-15 BC'", "'12000-01-01'"], ["'9999-12-31'", "'0001-01-01'"]),
    ("time", ["'24:00:00'"], ["'00:00:00'"]),
]


@pytest.mark.parametrize("key_type,selected,unselected", DATE_TIME_EDGES)
def test_date_time_values_python_cannot_hold(
    schema_by_backend, db_creds_by_backend, monkeypatch, key_type, selected, unselected
):
    """Dates and times outside Python's range, or that Python reads as other values, delete exactly."""
    backend = db_creds_by_backend["backend"]
    if backend == "mysql":
        pytest.skip("MySQL has no such date and time values")
    if backend == "duckdb":  # stores microseconds since 1970, and writes years before 1 as '... (BC)'
        selected = [
            v.replace("'0044-03-15 12:00 BC'", "'0044-03-15 (BC) 12:00:00'").replace("'0044-03-15 BC'", "'0044-03-15 (BC)'")
            for v in selected
        ]
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    schema = schema_by_backend

    @schema
    class Item(dj.Entry):
        definition = f"""
        k : {key_type}
        """

    @schema
    class Mark(dj.Entry):
        definition = """
        -> Item
        ---
        flag : int32
        """

    query = schema.connection.query
    for flag, literals in ((1, selected), (0, unselected)):
        for v in literals:
            query(f"INSERT INTO {Item.full_table_name} (k) VALUES ({v})")
            query(f"INSERT INTO {Mark.full_table_name} (k, flag) VALUES ({v}, {flag})")

    def keys(table):
        return sorted(k for (k,) in query(f"SELECT CAST(k AS text) FROM {table.full_table_name}").fetchall())

    kept = sorted(k for (k,) in query(f"SELECT CAST(k AS text) FROM {Mark.full_table_name} WHERE flag = 0").fetchall())
    seed = Item & (Mark & "flag = 1")  # read into a key list
    counts = seed.cascade().counts()
    deleted = seed.delete(prompt=False)
    assert deleted == counts
    assert counts[Item.full_table_name] == len(selected) == counts[Mark.full_table_name]
    assert keys(Item) == kept
    assert keys(Mark) == kept


def test_composite_keys_with_strings_and_floats(schema_by_backend, monkeypatch):
    """A key of several attributes is sent as row values, each attribute in its place."""
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 3)
    schema = schema_by_backend

    @schema
    class Item(dj.Entry):
        definition = """
        name : varchar(32)
        x : float32
        at : datetime(6)
        """

    @schema
    class Mark(dj.Entry):
        definition = """
        -> Item
        ---
        flag : int32
        """

    rows = [
        {"name": s, "x": x, "at": datetime.datetime(2026, 1, 1, 0, 0, 0, 1 + i)}
        for i, (s, x) in enumerate((s, x) for s in STRINGS for x in (0.1, 1 / 3))
    ]
    Item.insert(rows)
    Mark.insert([{**r, "flag": i % 3 == 0} for i, r in enumerate(rows)])
    seed = Item & (Mark & "flag = 1")
    counts = seed.cascade().counts()
    deleted = seed.delete(prompt=False)
    assert deleted == counts and counts[Item.full_table_name] == 6
    assert len(Item()) == len(rows) - 6 and len(Mark & "flag = 1") == 0


# --- batches -----------------------------------------------------------------------


@pytest.fixture
def subjects(schema_by_backend):
    schema = schema_by_backend

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        """

    @schema
    class Session(dj.Entry):
        definition = """
        -> Subject
        session_id : int32
        ---
        quality : int32
        """

    @schema
    class Trial(dj.Entry):
        definition = """
        -> Session
        trial_id : int32
        """

    Subject.insert([{"subject_id": s} for s in range(1, 12)])
    # subjects 1, 3, ..., 11 have a session of quality 0
    Session.insert(
        [{"subject_id": s, "session_id": i, "quality": int(s % 2 == 0 or i > 0)} for s in range(1, 12) for i in range(3)]
    )
    Trial.insert([{**k, "trial_id": t} for k in Session.keys() for t in range(2)])
    return Subject, Session, Trial


@pytest.mark.parametrize("batch_size", [1, 2, 4, 6, 1000])
def test_a_delete_in_batches_deletes_the_rows_of_the_preview(subjects, statements, monkeypatch, batch_size):
    """Six subjects are read into a key list; each DELETE runs once per batch, and the counts add up."""
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", batch_size)
    Subject, Session, Trial = subjects
    seed = Subject & (Session & "quality = 0")
    counts = seed.cascade().counts()
    before = _rows([Subject, Session, Trial])
    deleted = seed.delete(prompt=False)
    after = _rows([Subject, Session, Trial])
    assert deleted == counts
    assert counts == {Subject.full_table_name: 6, Session.full_table_name: 18, Trial.full_table_name: 36}
    for name in before:
        assert before[name] - after[name] == counts[name], name
    assert sorted(Subject.to_arrays("subject_id")) == [2, 4, 6, 8, 10]
    assert sorted(set(Trial.to_arrays("subject_id"))) == [2, 4, 6, 8, 10]
    assert len(_deletes(statements, Subject)) == -(-6 // batch_size)  # one DELETE for each batch


def test_prompt_counts_in_batches(subjects, monkeypatch):
    """The counts shown at the prompt add up over the batches, like the rows deleted."""
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 4)
    Subject, Session, Trial = subjects
    with mock.patch("builtins.input", return_value="no"), mock.patch.object(delete.logger, "info") as info:
        deleted = (Subject & (Session & "quality = 0")).delete(prompt=True)
    assert not any(deleted.values())
    shown = [call.args[0] for call in info.call_args_list]
    assert f"{Subject.full_table_name} (6 tuples)" in shown
    assert f"{Trial.full_table_name} (36 tuples)" in shown
    assert len(Subject()) == 11  # rolled back


def test_an_empty_key_list_deletes_nothing(subjects, statements):
    """A restriction that selects no row is read as an empty key list: it matches nothing and runs no DELETE."""
    Subject, Session, Trial = subjects
    seed = Subject & (Session & "quality = 7")
    assert not any(seed.cascade().counts().values())
    deleted = seed.delete(prompt=False)
    assert not any(deleted.values())
    assert not _deletes(statements, Subject)
    assert _rows([Subject, Session, Trial]) == {
        Subject.full_table_name: 11,
        Session.full_table_name: 33,
        Trial.full_table_name: 66,
    }


def test_no_value_is_written_into_the_sql(schema_by_backend, statements):
    """The keys of a key list are parameters: a string key never appears in the SQL that DataJoint writes."""
    schema = schema_by_backend

    @schema
    class Item(dj.Entry):
        definition = """
        k : varchar(32)
        """

    @schema
    class Mark(dj.Entry):
        definition = """
        -> Item
        """

    Item.insert([{"k": "x'); DROP TABLE y; --"}, {"k": "keep"}])
    Mark.insert([{"k": "x'); DROP TABLE y; --"}])
    (Item & Mark).delete(prompt=False)
    assert Item.keys() == [{"k": "keep"}]
    item_deletes = _deletes(statements, Item)
    assert item_deletes and not any("DROP" in sql for sql in item_deletes)
    assert any("x'); DROP TABLE y; --" in args for _, args in statements)


# --- the "enforce" check, run again inside the delete -------------------------------


def _groups(schema, group_type, values):
    """Ext; Group, held through Ext 1 except the last; Group.Member, which references Ext."""

    @schema
    class Ext(dj.Lookup):
        definition = """
        ext_id : int32
        """

    @schema
    class Group(dj.Entry):
        definition = f"""
        group_id : {group_type}
        ---
        -> Ext
        """

        class Member(dj.Part):
            definition = """
            -> master
            member_id : int32
            ---
            -> Ext
            """

    Ext.insert([{"ext_id": 1}, {"ext_id": 2}])
    ext = [1] * (len(values) - 1) + [2]
    Group.insert([{"group_id": v, "ext_id": e} for v, e in zip(values, ext)])
    Group.Member.insert([{"group_id": v, "member_id": m, "ext_id": e} for v, e in zip(values, ext) for m in (1, 2)])
    return Ext, Group


GROUP_KEYS = {
    "int32": ("int32", list(range(8))),
    # NaN equals NaN on PostgreSQL, so a NaN master key is held like any other
    "float64_nan": ("float64", [float("nan"), 0.5, -1.5, 1e300, 2.25, 3.0, 7.0, 9.5]),
}


@pytest.mark.parametrize("name", sorted(GROUP_KEYS))
def test_enforce_check_sends_the_held_masters_in_batches(
    schema_by_backend, db_creds_by_backend, statements, monkeypatch, name
):
    """The check compares the masters of the part rows with the masters held without sending the whole key list."""
    if name == "float64_nan" and db_creds_by_backend["backend"] != "postgresql":
        pytest.skip("MySQL stores no NaN")
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    group_type, values = GROUP_KEYS[name]
    Ext, Group = _groups(schema_by_backend, group_type, values)
    cascade = (Ext & {"ext_id": 1}).cascade(part_integrity="enforce")
    counts = cascade.counts()
    deleted = cascade.delete(prompt=False)
    assert deleted == counts
    assert counts[Group.full_table_name] == 7 and counts[Group.Member.full_table_name] == 14
    assert len(Group()) == 1 and len(Group.Member()) == 2
    assert statements and max(len(args) for _, args in statements) <= 2


@pytest.mark.parametrize("name", sorted(GROUP_KEYS))
def test_enforce_check_finds_a_part_row_added_since(schema_by_backend, db_creds_by_backend, monkeypatch, name):
    """A part row of a master that is not held, added after the cascade was built, fails the delete."""
    if name == "float64_nan" and db_creds_by_backend["backend"] != "postgresql":
        pytest.skip("MySQL stores no NaN")
    monkeypatch.setattr(delete, "KEY_BATCH_SIZE", 2)
    group_type, values = GROUP_KEYS[name]
    Ext, Group = _groups(schema_by_backend, group_type, values)
    cascade = (Ext & {"ext_id": 1}).cascade(part_integrity="enforce")
    Group.Member.insert1({"group_id": values[-1], "member_id": 3, "ext_id": 1})  # its group is not held
    before = _rows([Ext, Group, Group.Member])
    with pytest.raises(dj.DataJointError, match="before its master"):
        cascade.delete(prompt=False)
    assert _rows([Ext, Group, Group.Member]) == before


# --- a login without the privilege to create temporary tables ------------------------

DELETER = "djnotemp"


def _drop_deleter(conn, backend, database_name):
    if backend == "postgresql":
        if conn.query("SELECT 1 FROM pg_roles WHERE rolname = %s", args=(DELETER,)).fetchone():
            conn.query(f"DROP OWNED BY {DELETER}")
            conn.query(f"DROP ROLE {DELETER}")
        conn.query(f"GRANT TEMPORARY ON DATABASE {database_name} TO PUBLIC")
    else:
        conn.query(f"DROP USER IF EXISTS '{DELETER}'@'%%'")


@pytest.fixture
def deleter(subjects, schema_by_backend, connection_by_backend, db_creds_by_backend):
    """A connection whose login can select and delete but not create temporary tables."""
    backend = db_creds_by_backend["backend"]
    owner = connection_by_backend
    database = owner.adapter.quote_identifier(schema_by_backend.database)
    database_name = None
    if backend == "postgresql":
        database_name = owner.adapter.quote_identifier(owner.query("SELECT current_database()").fetchone()[0])
    _drop_deleter(owner, backend, database_name)
    if backend == "postgresql":
        owner.query(f"CREATE ROLE {DELETER} LOGIN PASSWORD '{DELETER}'")
        owner.query(f"REVOKE TEMPORARY ON DATABASE {database_name} FROM PUBLIC")
        owner.query(f"GRANT USAGE ON SCHEMA {database} TO {DELETER}")
        owner.query(f"GRANT SELECT, DELETE ON ALL TABLES IN SCHEMA {database} TO {DELETER}")
    else:
        owner.query(f"CREATE USER '{DELETER}'@'%%' IDENTIFIED BY '{DELETER}'")
        owner.query(f"GRANT SELECT, DELETE ON {database}.* TO '{DELETER}'@'%%'")
    conn = dj.Connection(host=db_creds_by_backend["host"], user=DELETER, password=DELETER)
    try:
        yield conn, schema_by_backend.database
    finally:
        conn.close()
        _drop_deleter(owner, backend, database_name)


@pytest.mark.requires_server(reason="an in-memory database has no logins")
def test_a_login_without_temporary_tables_can_delete(deleter, subjects):
    conn, database = deleter
    # the login really lacks the privilege (PostgreSQL keeps temporary tables in a schema of their own)
    name = conn.adapter.quote_identifier("t")
    if conn.adapter.backend == "mysql":
        name = f"{conn.adapter.quote_identifier(database)}.{name}"
    with pytest.raises(Exception, match="(?i)denied"):
        conn.query(f"CREATE TEMPORARY TABLE {name} (a int)")
    if conn.in_transaction:
        conn.cancel_transaction()
    module = dj.VirtualModule("deleter", database, connection=conn)
    seed = module.Subject & (module.Session & "quality = 0")  # needs a key list
    counts = seed.cascade().counts()
    deleted = seed.delete(prompt=False)
    assert deleted == counts and counts[module.Subject.full_table_name] == 6
    Subject, Session, Trial = subjects
    assert sorted(Subject.to_arrays("subject_id")) == [2, 4, 6, 8, 10]
    assert len(Trial()) == 30
