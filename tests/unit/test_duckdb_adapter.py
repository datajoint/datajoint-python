"""SQL generation of the in-memory (DuckDB) adapter; no database is opened."""

import pytest

from datajoint.adapters import get_adapter
from datajoint.errors import DataJointError

pytest.importorskip("duckdb")

pytestmark = pytest.mark.duckdb


@pytest.fixture
def adapter():
    return get_adapter("duckdb")


@pytest.mark.parametrize(
    "core_type, sql_type",
    [
        ("int8", "TINYINT"),
        ("int16", "SMALLINT"),
        ("int32", "INTEGER"),
        ("int64", "BIGINT"),
        ("float32", "FLOAT"),
        ("float64", "DOUBLE"),
        ("bool", "BOOLEAN"),
        ("uuid", "UUID"),
        ("bytes", "BLOB"),
        ("json", "JSON"),
        ("date", "DATE"),
        ("datetime", "TIMESTAMP"),
        ("datetime(3)", "TIMESTAMP"),
        ("char(3)", "VARCHAR(3)"),
        ("varchar(255)", "VARCHAR(255)"),
        ("decimal(38,2)", "DECIMAL(38,2)"),
        ("enum('a', \"b\")", "ENUM('a', 'b')"),
    ],
)
def test_core_types(adapter, core_type, sql_type):
    assert adapter.core_type_to_sql(core_type) == sql_type


@pytest.mark.parametrize("core_type", ["decimal(39,2)", "datetime(7)"])
def test_core_types_beyond_duckdb(adapter, core_type):
    with pytest.raises(DataJointError):
        adapter.core_type_to_sql(core_type)


def test_length_check(adapter):
    assert adapter.format_column_definition("name", "VARCHAR(5)") == '"name" VARCHAR(5) NOT NULL CHECK (length("name") <= 5)'
    # DuckDB cannot add a column with a CHECK
    assert adapter.add_column_clause('"name" VARCHAR(5) NOT NULL CHECK (length("name") <= 5)') == (
        'ADD COLUMN "name" VARCHAR(5) NOT NULL'
    )


def test_alter_is_refused(adapter):
    assert not adapter.supports_alter
    with pytest.raises(DataJointError, match="declare the schema again"):
        adapter.alter_table_ddl('"s"."t"', ["a"], [])
    with pytest.raises(DataJointError, match="declare the schema again"):
        adapter.alter_table_sql('"s"."t"')


def test_current_timestamp_default(adapter):
    column = adapter.format_column_definition(
        "t", "TIMESTAMP", default="NOT NULL DEFAULT CURRENT_TIMESTAMP", comment=":datetime(3):"
    )
    assert "make_timestamp((epoch_us(current_localtimestamp()) // 1000) * 1000)" in column
    parsed = adapter.parse_column_info(
        dict(
            column_name="t",
            data_type="TIMESTAMP",
            is_nullable="NO",
            column_default="make_timestamp((epoch_us(current_localtimestamp()) // 1000) * 1000)",
            column_comment=":datetime(3):",
        )
    )
    assert parsed["type"] == "datetime" and parsed["default"] == "CURRENT_TIMESTAMP(3)"


def test_auto_increment_draws_from_a_sequence(adapter):
    column = adapter.format_column_definition("id", "int auto_increment")
    assert column.startswith('"id" int NOT NULL DEFAULT nextval(')
    (ddl,) = adapter.get_pending_enum_ddl("s")
    assert ddl.startswith('CREATE SEQUENCE "s"."~seq_')
    assert adapter.get_pending_enum_ddl("s") == []


def test_foreign_keys_are_split_from_create_table(adapter):
    sql = (
        'CREATE TABLE IF NOT EXISTS "s"."child" (\n"a" INTEGER NOT NULL,\n"b" INTEGER NOT NULL,\n'
        'PRIMARY KEY ("a", "b"),\n'
        'FOREIGN KEY ("a") REFERENCES "s"."parent" ("a") ON UPDATE CASCADE ON DELETE RESTRICT,\n'
        'FOREIGN KEY ("b") REFERENCES "t"."other" ("id") ON UPDATE CASCADE ON DELETE RESTRICT\n) '
    )
    stripped, foreign_keys = adapter.split_foreign_keys(sql)
    assert "FOREIGN KEY" not in stripped and stripped.rstrip().endswith('PRIMARY KEY ("a", "b")\n)')
    assert foreign_keys == [
        dict(columns=["a"], parent='"s"."parent"', ref_columns=["a"]),
        dict(columns=["b"], parent='"t"."other"', ref_columns=["id"]),
    ]


def test_foreign_key_error_is_parsed(adapter):
    message = (
        'Cannot delete or update a parent row: a foreign key constraint fails ("s"."child", CONSTRAINT "child_ibfk_1" '
        'FOREIGN KEY ("a") REFERENCES "s"."parent" ("a"))'
    )
    assert adapter.parse_foreign_key_error(message) == dict(
        child='"s"."child"', name='"child_ibfk_1"', fk_attrs=["a"], parent='"s"."parent"', pk_attrs=["a"]
    )


def test_json_path(adapter):
    assert adapter.json_path_expr("d", "a.b[0]") == """json_extract_string("d", '$."a"."b"[0]')"""
    assert adapter.json_path_expr("d", "n", "unsigned").startswith("CAST(") and "UBIGINT" in adapter.json_path_expr(
        "d", "n", "unsigned"
    )


@pytest.mark.parametrize("name", ["main", "Temp", "PG_CATALOG"])
def test_reserved_schema_names(adapter, name):
    with pytest.raises(DataJointError, match="reserved"):
        adapter.validate_schema_name(name)


def test_out_of_memory_is_translated(adapter):
    import duckdb

    error = adapter.translate_error(duckdb.OutOfMemoryException("Out of Memory Error: failed to allocate"))
    assert isinstance(error, DataJointError)
    assert "database.duckdb.memory_limit" in str(error)


@pytest.mark.parametrize(
    "exception, message, error_class, says",
    [
        (
            "PermissionException",
            'Permission Error: Cannot access file "data.csv" - file system operations are disabled by configuration',
            "AccessError",
            "cannot read or write files",
        ),
        (
            "InvalidInputException",
            'Invalid Input Error: Cannot change configuration option "threads" - the configuration has been locked',
            "DataJointError",
            "settings cannot change once it is open",
        ),
        ("InvalidInputException", "Invalid Input Error: something else", "DataJointError", "something else"),
        (
            "TransactionException",
            "TransactionContext Error: Current transaction is aborted (please ROLLBACK)",
            "DataJointError",
            "aborted the transaction; cancel it",
        ),
        ("TransactionException", "TransactionContext Error: other", "DataJointError", "other"),
    ],
)
def test_errors_are_translated(adapter, exception, message, error_class, says):
    import duckdb

    from datajoint import errors

    error = adapter.translate_error(getattr(duckdb, exception)(message), "SELECT 1")
    assert type(error) is getattr(errors, error_class)
    assert says in str(error)


def test_replace_source_table(adapter):
    """A replacing insert from a query copies the rows to a connection-private table, without savepoints."""
    name = adapter.replace_source_table("lab")
    assert name == 'temp.main."_dj_replace_source"'
    assert adapter.create_temporary_table_sql(name, "SELECT 1") == f"CREATE TEMPORARY TABLE {name} AS SELECT 1"
    assert adapter.drop_temporary_table_sql(name) == f"DROP TABLE IF EXISTS {name}"
    assert not adapter.supports_savepoints
