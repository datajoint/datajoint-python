"""
Unit tests for database adapters.

Tests adapter functionality without requiring actual database connections.
"""

import re
import sys

import pytest

from datajoint.adapters import DatabaseAdapter, MySQLAdapter, PostgreSQLAdapter, get_adapter
from datajoint.connection import Connection
from datajoint.errors import DataJointError


class TestAdapterRegistry:
    """Test adapter registry and factory function."""

    def test_get_adapter_mysql(self):
        """Test getting MySQL adapter."""
        adapter = get_adapter("mysql")
        assert isinstance(adapter, MySQLAdapter)
        assert isinstance(adapter, DatabaseAdapter)

    def test_get_adapter_postgresql(self):
        """Test getting PostgreSQL adapter."""
        pytest.importorskip("psycopg2")
        adapter = get_adapter("postgresql")
        assert isinstance(adapter, PostgreSQLAdapter)
        assert isinstance(adapter, DatabaseAdapter)

    def test_get_adapter_postgres_alias(self):
        """Test 'postgres' alias for PostgreSQL."""
        pytest.importorskip("psycopg2")
        adapter = get_adapter("postgres")
        assert isinstance(adapter, PostgreSQLAdapter)

    def test_get_adapter_case_insensitive(self):
        """Test case-insensitive backend names."""
        assert isinstance(get_adapter("MySQL"), MySQLAdapter)
        # Only test PostgreSQL if psycopg2 is available
        try:
            pytest.importorskip("psycopg2")
            assert isinstance(get_adapter("POSTGRESQL"), PostgreSQLAdapter)
            assert isinstance(get_adapter("PoStGrEs"), PostgreSQLAdapter)
        except pytest.skip.Exception:
            pass  # Skip PostgreSQL tests if psycopg2 not available

    def test_get_adapter_invalid(self):
        """Test error on invalid backend name."""
        with pytest.raises(ValueError, match="Unknown database backend"):
            get_adapter("sqlite")


# Each backend, the driver module its adapter imports, and the extra that installs it.
MISSING_DRIVER_CASES = [
    ("mysql", "pymysql", "mysql"),
    ("postgresql", "psycopg2", "postgres"),
    ("postgres", "psycopg2", "postgres"),
]


class TestMissingDriver:
    """A missing database driver is reported with the extra that installs it."""

    @pytest.mark.parametrize("backend, driver, extra", MISSING_DRIVER_CASES)
    def test_get_adapter_names_extra(self, monkeypatch, backend, driver, extra):
        """Creating the adapter without its driver raises a DataJointError naming the extra."""
        # A None entry in sys.modules makes `import <driver>` raise ImportError.
        monkeypatch.setitem(sys.modules, driver, None)
        with pytest.raises(DataJointError, match=re.escape(f'pip install "datajoint[{extra}]"')) as info:
            get_adapter(backend)
        assert driver in str(info.value)
        assert isinstance(info.value.__cause__, ImportError)

    @pytest.mark.parametrize("backend, driver, extra", MISSING_DRIVER_CASES)
    def test_connection_names_extra(self, monkeypatch, backend, driver, extra):
        """Connecting without the driver fails before contacting any server."""
        monkeypatch.setitem(sys.modules, driver, None)
        with pytest.raises(DataJointError, match=re.escape(f'pip install "datajoint[{extra}]"')):
            Connection("localhost", "user", "password", backend=backend)

    def test_other_driver_not_required(self, monkeypatch):
        """Each backend needs only its own driver."""
        pytest.importorskip("psycopg2")
        with monkeypatch.context() as patch:
            patch.setitem(sys.modules, "pymysql", None)
            assert isinstance(get_adapter("postgresql"), PostgreSQLAdapter)
        with monkeypatch.context() as patch:
            patch.setitem(sys.modules, "psycopg2", None)
            assert isinstance(get_adapter("mysql"), MySQLAdapter)


class TestMySQLAdapter:
    """Test MySQL adapter implementation."""

    @pytest.fixture
    def adapter(self):
        """MySQL adapter instance."""
        return MySQLAdapter()

    def test_default_port(self, adapter):
        """Test MySQL default port is 3306."""
        assert adapter.default_port == 3306

    def test_parameter_placeholder(self, adapter):
        """Test MySQL parameter placeholder is %s."""
        assert adapter.parameter_placeholder == "%s"

    def test_quote_identifier(self, adapter):
        """Test identifier quoting with backticks."""
        assert adapter.quote_identifier("table_name") == "`table_name`"
        assert adapter.quote_identifier("my_column") == "`my_column`"

    def test_quote_string(self, adapter):
        """Test string literal quoting."""
        assert "test" in adapter.quote_string("test")
        # Should handle escaping
        result = adapter.quote_string("It's a test")
        assert "It" in result
        # Quotes are doubled, not backslash-escaped
        assert adapter.quote_string("It's") == "'It''s'"

    def test_core_type_to_sql_simple(self, adapter):
        """Test core type mapping for simple types."""
        assert adapter.core_type_to_sql("int64") == "bigint"
        assert adapter.core_type_to_sql("int32") == "int"
        assert adapter.core_type_to_sql("int16") == "smallint"
        assert adapter.core_type_to_sql("int8") == "tinyint"
        assert adapter.core_type_to_sql("float32") == "float"
        assert adapter.core_type_to_sql("float64") == "double"
        assert adapter.core_type_to_sql("bool") == "tinyint"
        assert adapter.core_type_to_sql("uuid") == "binary(16)"
        assert adapter.core_type_to_sql("bytes") == "longblob"
        assert adapter.core_type_to_sql("json") == "json"
        assert adapter.core_type_to_sql("date") == "date"

    def test_core_type_to_sql_parametrized(self, adapter):
        """Test core type mapping for parametrized types."""
        assert adapter.core_type_to_sql("datetime") == "datetime"
        assert adapter.core_type_to_sql("datetime(3)") == "datetime(3)"
        assert adapter.core_type_to_sql("char(10)") == "char(10)"
        assert adapter.core_type_to_sql("varchar(255)") == "varchar(255)"
        assert adapter.core_type_to_sql("decimal(10,2)") == "decimal(10,2)"
        assert adapter.core_type_to_sql("enum('a','b','c')") == "enum('a','b','c')"

    def test_core_type_to_sql_invalid(self, adapter):
        """Test error on invalid core type."""
        with pytest.raises(ValueError, match="Unknown core type"):
            adapter.core_type_to_sql("invalid_type")

    def test_sql_type_to_core(self, adapter):
        """Test reverse type mapping."""
        assert adapter.sql_type_to_core("bigint") == "int64"
        assert adapter.sql_type_to_core("int") == "int32"
        assert adapter.sql_type_to_core("float") == "float32"
        assert adapter.sql_type_to_core("double") == "float64"
        assert adapter.sql_type_to_core("longblob") == "bytes"
        assert adapter.sql_type_to_core("datetime(3)") == "datetime(3)"
        # Unmappable types return None
        assert adapter.sql_type_to_core("mediumint") is None

    def test_create_schema_sql(self, adapter):
        """Test CREATE DATABASE statement."""
        sql = adapter.create_schema_sql("test_db")
        assert sql == "CREATE DATABASE `test_db`"

    def test_drop_schema_sql(self, adapter):
        """Test DROP DATABASE statement."""
        sql = adapter.drop_schema_sql("test_db")
        assert "DROP DATABASE" in sql
        assert "IF EXISTS" in sql
        assert "`test_db`" in sql

    def test_insert_sql_basic(self, adapter):
        """Test basic INSERT statement."""
        sql = adapter.insert_sql("users", ["id", "name"])
        assert sql == "INSERT INTO users (`id`, `name`) VALUES (%s, %s)"

    def test_insert_sql_ignore(self, adapter):
        """Test INSERT IGNORE statement."""
        sql = adapter.insert_sql("users", ["id", "name"], on_duplicate="ignore")
        assert "INSERT IGNORE" in sql

    def test_insert_sql_replace(self, adapter):
        """Test REPLACE INTO statement."""
        sql = adapter.insert_sql("users", ["id"], on_duplicate="replace")
        assert "REPLACE INTO" in sql

    def test_insert_sql_update(self, adapter):
        """Test INSERT ... ON DUPLICATE KEY UPDATE statement."""
        sql = adapter.insert_sql("users", ["id", "name"], on_duplicate="update")
        assert "INSERT INTO" in sql
        assert "ON DUPLICATE KEY UPDATE" in sql

    def test_update_sql(self, adapter):
        """Test UPDATE statement."""
        sql = adapter.update_sql("users", ["name"], ["id"])
        assert "UPDATE users SET" in sql
        assert "`name` = %s" in sql
        assert "WHERE" in sql
        assert "`id` = %s" in sql

    def test_delete_sql(self, adapter):
        """Test DELETE statement."""
        sql = adapter.delete_sql("users")
        assert sql == "DELETE FROM users"

    def test_current_timestamp_expr(self, adapter):
        """Test CURRENT_TIMESTAMP expression."""
        assert adapter.current_timestamp_expr() == "CURRENT_TIMESTAMP"
        assert adapter.current_timestamp_expr(3) == "CURRENT_TIMESTAMP(3)"

    def test_statement_timestamp_expr(self, adapter):
        """Test statement start time expression."""
        assert adapter.statement_timestamp_expr() == "NOW()"
        assert adapter.statement_timestamp_expr(3) == "NOW(3)"

    def test_interval_expr(self, adapter):
        """Test INTERVAL expression."""
        assert adapter.interval_expr(5, "second") == "INTERVAL 5 SECOND"
        assert adapter.interval_expr(10, "minute") == "INTERVAL 10 MINUTE"

    def test_json_path_expr(self, adapter):
        """Test JSON path extraction."""
        assert adapter.json_path_expr("data", "field") == "json_value(`data`, _utf8mb4'$.field')"
        assert adapter.json_path_expr("record", "nested") == "json_value(`record`, _utf8mb4'$.nested')"

    def test_json_path_expr_with_return_type(self, adapter):
        """Test JSON path extraction with return type."""
        result = adapter.json_path_expr("data", "value", "decimal(10,2)")
        assert result == "json_value(`data`, _utf8mb4'$.value' returning decimal(10,2))"

    @pytest.mark.parametrize(
        "annotation, returning",
        [
            # integer spellings, display widths dropped
            ("int", "signed"),
            ("INTEGER", "signed"),
            ("int2", "signed"),
            ("int4", "signed"),
            ("int8", "signed"),
            ("tinyint", "signed"),
            ("smallint", "signed"),
            ("mediumint", "signed"),
            ("bigint", "signed"),
            ("int(11)", "signed"),
            ("signed integer", "signed"),
            ("unsigned int", "unsigned"),
            ("year", "signed"),
            ("bool", "signed"),
            ("boolean", "signed"),
            # a decimal without precision keeps the value instead of rounding it
            ("numeric", "decimal(65,30)"),
            ("decimal", "decimal(65,30)"),
            ("dec", "decimal(65,30)"),
            ("numeric(5,1)", "decimal(5,1)"),
            ("decimal(4, 1)", "decimal(4, 1)"),
            ("dec(7)", "decimal(7)"),
            # floats: precision as on PostgreSQL, where float is double precision and
            # real is single; RETURNING FLOAT is single precision for every float(p)
            ("double precision", "double"),
            ("double", "double"),
            ("float", "double"),
            ("float8", "double"),
            ("float(25)", "double"),
            ("float(53)", "double"),
            ("real", "float"),
            ("float4", "float"),
            ("float(1)", "float"),
            ("float(24)", "float"),
            # strings: CHAR without a length is unlimited in RETURNING
            ("char", "char"),
            ("character", "char"),
            ("nchar", "char"),
            ("text", "char"),
            ("varchar", "char"),
            ("character varying", "char"),
            ("char(20)", "char(20)"),
            ("varchar(16)", "char(16)"),
            ("char varying(16)", "char(16)"),
            ("char(20) character set utf8mb4", "char(20) character set utf8mb4"),
            ("char(20) charset utf8mb4", "char(20) character set utf8mb4"),
            # binary and JSON
            ("binary(4)", "binary(4)"),
            ("varbinary(4)", "binary"),
            ("bytea", "binary"),
            ("json", "json"),
            ("jsonb", "json"),
            # dates and times
            ("date", "date"),
            ("time", "time"),
            ("time(3)", "time(3)"),
            ("datetime", "datetime"),
            ("datetime(6)", "datetime(6)"),
            ("timestamp", "datetime"),
            ("timestamp(3) without time zone", "datetime(3)"),
        ],
    )
    def test_json_path_expr_maps_return_type(self, adapter, annotation, returning):
        """PostgreSQL type spellings in a JSON path annotation are valid on MySQL (#1563)."""
        result = adapter.json_path_expr("data", "n", annotation)
        assert result == f"json_value(`data`, _utf8mb4'$.n' returning {returning})"

    def test_json_path_expr_collation(self, adapter):
        """RETURNING takes no COLLATE clause, so the returned string is collated."""
        assert adapter.json_path_expr("data", "s", "char(20) character set utf8mb4 collate utf8mb4_bin") == (
            "json_value(`data`, _utf8mb4'$.s' returning char(20) character set utf8mb4) collate utf8mb4_bin"
        )

    @pytest.mark.parametrize(
        "annotation",
        ["uuid", "interval", "bit", "bit(3)", "timetz", "timestamptz", "time with time zone", "timestamp with time zone"],
    )
    def test_json_path_expr_rejects_type_without_equivalent(self, adapter, annotation):
        """A type MySQL cannot return raises a DataJointError instead of a SQL syntax error."""
        from datajoint.errors import DataJointError

        with pytest.raises(DataJointError, match="has no MySQL equivalent"):
            adapter.json_path_expr("data", "n", annotation)

    def test_json_path_equals(self, adapter):
        """Test JSON path comparison with a JSON literal."""
        assert adapter.json_path_equals("data", "n", "64") == "json_extract(`data`, _utf8mb4'$.n') = cast('64' as json)"
        assert (
            adapter.json_path_equals("data", "a[0].b", "true")
            == "json_extract(`data`, _utf8mb4'$.a[0].b') = cast('true' as json)"
        )

    def test_transaction_sql(self, adapter):
        """Test transaction statements."""
        assert "START TRANSACTION" in adapter.start_transaction_sql()
        assert adapter.commit_sql() == "COMMIT"
        assert adapter.rollback_sql() == "ROLLBACK"

    def test_validate_native_type(self, adapter):
        """Test native type validation."""
        assert adapter.validate_native_type("int")
        assert adapter.validate_native_type("bigint")
        assert adapter.validate_native_type("varchar(255)")
        assert adapter.validate_native_type("text")
        assert adapter.validate_native_type("json")
        assert not adapter.validate_native_type("invalid_type")


class TestPostgreSQLAdapter:
    """Test PostgreSQL adapter implementation."""

    @pytest.fixture
    def adapter(self):
        """PostgreSQL adapter instance."""
        # Skip if psycopg2 not installed
        pytest.importorskip("psycopg2")
        return PostgreSQLAdapter()

    def test_default_port(self, adapter):
        """Test PostgreSQL default port is 5432."""
        assert adapter.default_port == 5432

    def test_parameter_placeholder(self, adapter):
        """Test PostgreSQL parameter placeholder is %s."""
        assert adapter.parameter_placeholder == "%s"

    def test_quote_identifier(self, adapter):
        """Test identifier quoting with double quotes."""
        assert adapter.quote_identifier("table_name") == '"table_name"'
        assert adapter.quote_identifier("my_column") == '"my_column"'

    def test_quote_string(self, adapter):
        """Test string literal quoting."""
        assert adapter.quote_string("test") == "'test'"
        # PostgreSQL doubles single quotes for escaping
        assert adapter.quote_string("It's a test") == "'It''s a test'"

    def test_core_type_to_sql_simple(self, adapter):
        """Test core type mapping for simple types."""
        assert adapter.core_type_to_sql("int64") == "bigint"
        assert adapter.core_type_to_sql("int32") == "integer"
        assert adapter.core_type_to_sql("int16") == "smallint"
        assert adapter.core_type_to_sql("int8") == "smallint"  # No tinyint in PostgreSQL
        assert adapter.core_type_to_sql("float32") == "real"
        assert adapter.core_type_to_sql("float64") == "double precision"
        assert adapter.core_type_to_sql("bool") == "boolean"
        assert adapter.core_type_to_sql("uuid") == "uuid"
        assert adapter.core_type_to_sql("bytes") == "bytea"
        assert adapter.core_type_to_sql("json") == "jsonb"
        assert adapter.core_type_to_sql("date") == "date"

    def test_core_type_to_sql_parametrized(self, adapter):
        """Test core type mapping for parametrized types."""
        assert adapter.core_type_to_sql("datetime") == "timestamp"
        assert adapter.core_type_to_sql("datetime(3)") == "timestamp(3)"
        assert adapter.core_type_to_sql("char(10)") == "char(10)"
        assert adapter.core_type_to_sql("varchar(255)") == "varchar(255)"
        assert adapter.core_type_to_sql("decimal(10,2)") == "numeric(10,2)"

    def test_sql_type_to_core(self, adapter):
        """Test reverse type mapping."""
        assert adapter.sql_type_to_core("bigint") == "int64"
        assert adapter.sql_type_to_core("integer") == "int32"
        assert adapter.sql_type_to_core("real") == "float32"
        assert adapter.sql_type_to_core("double precision") == "float64"
        assert adapter.sql_type_to_core("boolean") == "bool"
        assert adapter.sql_type_to_core("uuid") == "uuid"
        assert adapter.sql_type_to_core("bytea") == "bytes"
        assert adapter.sql_type_to_core("jsonb") == "json"
        assert adapter.sql_type_to_core("timestamp") == "datetime"
        assert adapter.sql_type_to_core("timestamp(3)") == "datetime(3)"
        assert adapter.sql_type_to_core("numeric(10,2)") == "decimal(10,2)"

    def test_create_schema_sql(self, adapter):
        """Test CREATE SCHEMA statement."""
        sql = adapter.create_schema_sql("test_schema")
        assert sql == 'CREATE SCHEMA "test_schema"'

    def test_drop_schema_sql(self, adapter):
        """Test DROP SCHEMA statement."""
        sql = adapter.drop_schema_sql("test_schema")
        assert "DROP SCHEMA" in sql
        assert "IF EXISTS" in sql
        assert '"test_schema"' in sql
        assert "CASCADE" in sql

    def test_insert_sql_basic(self, adapter):
        """Test basic INSERT statement."""
        sql = adapter.insert_sql("users", ["id", "name"])
        assert sql == 'INSERT INTO users ("id", "name") VALUES (%s, %s)'

    def test_insert_sql_ignore(self, adapter):
        """Test INSERT ... ON CONFLICT DO NOTHING statement."""
        sql = adapter.insert_sql("users", ["id", "name"], on_duplicate="ignore")
        assert "INSERT INTO" in sql
        assert "ON CONFLICT DO NOTHING" in sql

    def test_insert_sql_update(self, adapter):
        """Test INSERT ... ON CONFLICT DO UPDATE statement."""
        sql = adapter.insert_sql("users", ["id", "name"], on_duplicate="update")
        assert "INSERT INTO" in sql
        assert "ON CONFLICT DO UPDATE" in sql
        assert "EXCLUDED" in sql

    def test_update_sql(self, adapter):
        """Test UPDATE statement."""
        sql = adapter.update_sql("users", ["name"], ["id"])
        assert "UPDATE users SET" in sql
        assert '"name" = %s' in sql
        assert "WHERE" in sql
        assert '"id" = %s' in sql

    def test_delete_sql(self, adapter):
        """Test DELETE statement."""
        sql = adapter.delete_sql("users")
        assert sql == "DELETE FROM users"

    def test_current_timestamp_expr(self, adapter):
        """Test CURRENT_TIMESTAMP expression."""
        assert adapter.current_timestamp_expr() == "CURRENT_TIMESTAMP"
        assert adapter.current_timestamp_expr(3) == "CURRENT_TIMESTAMP(3)"

    def test_statement_timestamp_expr(self, adapter):
        """Test statement start time expression: not CURRENT_TIMESTAMP, which is the transaction's start."""
        assert adapter.statement_timestamp_expr() == "statement_timestamp()"
        assert adapter.statement_timestamp_expr(3) == "CAST(statement_timestamp() AS timestamptz(3))"

    def test_interval_expr(self, adapter):
        """Test INTERVAL expression with PostgreSQL syntax."""
        assert adapter.interval_expr(5, "second") == "INTERVAL '5 seconds'"
        assert adapter.interval_expr(10, "minute") == "INTERVAL '10 minutes'"

    def test_json_path_expr(self, adapter):
        """Test JSON path extraction for PostgreSQL."""
        assert adapter.json_path_expr("data", "field") == "jsonb_extract_path_text(\"data\", 'field')"
        assert adapter.json_path_expr("record", "name") == "jsonb_extract_path_text(\"record\", 'name')"

    def test_json_path_expr_nested(self, adapter):
        """Test JSON path extraction with nested paths."""
        result = adapter.json_path_expr("data", "nested.field")
        assert result == "jsonb_extract_path_text(\"data\", 'nested', 'field')"

    @pytest.mark.parametrize(
        "annotation, cast",
        [
            # every integer is 64-bit, like MySQL's SIGNED and UNSIGNED
            ("signed", "bigint"),
            ("unsigned", "bigint"),
            ("signed integer", "bigint"),
            ("UNSIGNED INT", "bigint"),
            ("tinyint", "bigint"),
            ("smallint", "bigint"),
            ("int2", "bigint"),
            ("mediumint", "bigint"),
            ("year", "bigint"),
            ("int(11)", "bigint"),
            ("int", "bigint"),
            ("integer", "bigint"),
            ("int4", "bigint"),
            ("int8", "bigint"),
            ("bigint", "bigint"),
            # floats and decimals
            ("double", "double precision"),
            ("double precision", "double precision"),
            ("float", "double precision"),
            ("float8", "double precision"),
            ("float(53)", "double precision"),
            ("float(10)", "real"),
            ("float(24)", "real"),
            ("float4", "real"),
            ("real", "real"),
            ("decimal(5,1)", "decimal(5,1)"),
            ("numeric", "numeric"),
            ("dec", "dec"),
            ("bool", "bool"),
            # strings: char alone is char(1) and char(n) pads, so both become varchar or text
            ("char", "text"),
            ("character", "text"),
            ("nchar", "text"),
            ("text", "text"),
            ("char(20)", "varchar(20)"),
            ("nchar(20)", "varchar(20)"),
            ("varchar", "varchar"),
            ("varchar(16)", "varchar(16)"),
            ("character varying", "character varying"),
            ("char(20) character set utf8mb4", "varchar(20)"),
            # binary and other types
            ("binary", "bytea"),
            ("varbinary(4)", "bytea"),
            ("bytea", "bytea"),
            ("uuid", "uuid"),
            # bit alone means bit(1), which keeps only the first bit
            ("bit", "bit varying"),
            ("bit(3)", "bit(3)"),
            ("interval", "interval"),
            # dates and times
            ("date", "date"),
            ("datetime", "timestamp"),
            ("datetime(3)", "timestamp(3)"),
            ("timestamp", "timestamp"),
            ("timestamptz", "timestamptz"),
            ("timestamp(3) with time zone", "timestamp(3) with time zone"),
            ("time", "time"),
            ("timetz", "timetz"),
        ],
    )
    def test_json_path_expr_maps_return_type(self, adapter, annotation, cast):
        """MySQL RETURNING spellings in a JSON path annotation are valid on PostgreSQL."""
        result = adapter.json_path_expr("data", "n", annotation)
        assert result == f"(jsonb_extract_path_text(\"data\", 'n'))::{cast}"

    @pytest.mark.parametrize("annotation", ["json", "jsonb"])
    def test_json_path_expr_json_type(self, adapter, annotation):
        """A JSON annotation casts the JSON value, since the text of a JSON string is not JSON."""
        result = adapter.json_path_expr("data", "n", annotation)
        assert result == f"(jsonb_extract_path(\"data\", 'n'))::{annotation}"

    def test_json_path_expr_collation(self, adapter):
        assert adapter.json_path_expr("data", "s", "text collate ucs_basic") == (
            "(jsonb_extract_path_text(\"data\", 's'))::text collate ucs_basic"
        )

    def test_json_path_equals(self, adapter):
        """Test JSON path comparison with a JSON literal."""
        assert adapter.json_path_equals("data", "n", "64") == "jsonb_extract_path(\"data\", 'n') = '64'::jsonb"
        assert (
            adapter.json_path_equals("data", "a[0].b", "true") == "jsonb_extract_path(\"data\", 'a', '0', 'b') = 'true'::jsonb"
        )

    def test_transaction_sql(self, adapter):
        """Test transaction statements."""
        assert adapter.start_transaction_sql() == "BEGIN"
        assert adapter.commit_sql() == "COMMIT"
        assert adapter.rollback_sql() == "ROLLBACK"

    def test_validate_native_type(self, adapter):
        """Test native type validation."""
        assert adapter.validate_native_type("integer")
        assert adapter.validate_native_type("bigint")
        assert adapter.validate_native_type("varchar")
        assert adapter.validate_native_type("text")
        assert adapter.validate_native_type("jsonb")
        assert adapter.validate_native_type("uuid")
        assert adapter.validate_native_type("boolean")
        assert not adapter.validate_native_type("invalid_type")

    def test_enum_type_sql(self, adapter):
        """Test PostgreSQL enum type creation."""
        sql = adapter.create_enum_type_sql("myschema", "mytable", "status", ["pending", "complete"])
        assert "CREATE TYPE" in sql
        assert "myschema_mytable_status_enum" in sql
        assert "AS ENUM" in sql
        assert "'pending'" in sql
        assert "'complete'" in sql

    def test_drop_enum_type_ddl_does_not_cascade(self, adapter):
        """An enum type shared by other columns must not take them with it."""
        sql = adapter.drop_enum_type_ddl("myschema.enum_abc")
        assert sql == 'DROP TYPE IF EXISTS "myschema"."enum_abc"'

    def test_enum_type_in_use_sql(self, adapter):
        """The usage check looks the type up by its quoted, qualified name."""
        sql = adapter.enum_type_in_use_sql("myschema.enum_abc")
        assert "pg_attribute" in sql
        assert """'"myschema"."enum_abc"'::regtype""" in sql
        assert "NOT attisdropped" in sql

    def test_get_indexes_sql_leaves_out_primary_key(self, adapter):
        """Secondary indexes only, one row per key column, expressions kept as NULL columns."""
        sql = adapter.get_indexes_sql("myschema", "mytable")
        assert "FROM pg_index " in sql
        assert "NOT i.indisprimary" in sql
        assert "LEFT JOIN pg_attribute" in sql
        assert "k.ord <= i.indnkeyatts" in sql

    @pytest.mark.parametrize(
        "data_type, precision, expected",
        [
            ("time without time zone", 6, "time"),
            ("time without time zone", 3, "time(3)"),
            ("time without time zone", 0, "time(0)"),
            ("timestamp without time zone", 6, "timestamp"),
            ("timestamp without time zone", 3, "timestamp(3)"),
        ],
    )
    def test_parse_column_info_time_types(self, adapter, data_type, precision, expected):
        """time and timestamp columns report the type as declared, so it can be declared again."""
        row = {
            "column_name": "t",
            "data_type": data_type,
            "udt_name": "",
            "is_nullable": "NO",
            "column_default": None,
            "datetime_precision": precision,
        }
        assert adapter.parse_column_info(row)["type"] == expected

    def test_drop_enum_type_sql(self, adapter):
        """Test PostgreSQL enum type dropping."""
        sql = adapter.drop_enum_type_sql("myschema", "mytable", "status")
        assert "DROP TYPE" in sql
        assert "IF EXISTS" in sql
        assert "myschema_mytable_status_enum" in sql
        assert "CASCADE" in sql


class TestAdapterInterface:
    """Test that adapters implement the full interface."""

    @pytest.mark.parametrize("backend", ["mysql", "postgresql"])
    def test_adapter_implements_interface(self, backend):
        """Test that adapter implements all abstract methods."""
        if backend == "postgresql":
            pytest.importorskip("psycopg2")

        adapter = get_adapter(backend)

        # Check that all abstract methods are implemented (not abstract)
        abstract_methods = [
            "connect",
            "close",
            "ping",
            "get_connection_id",
            "quote_identifier",
            "quote_string",
            "core_type_to_sql",
            "sql_type_to_core",
            "create_schema_sql",
            "drop_schema_sql",
            "create_table_sql",
            "drop_table_sql",
            "alter_table_sql",
            "add_comment_sql",
            "insert_sql",
            "update_sql",
            "delete_sql",
            "list_schemas_sql",
            "list_tables_sql",
            "get_table_info_sql",
            "get_columns_sql",
            "get_primary_key_sql",
            "get_foreign_keys_sql",
            "get_indexes_sql",
            "parse_column_info",
            "start_transaction_sql",
            "commit_sql",
            "rollback_sql",
            "current_timestamp_expr",
            "statement_timestamp_expr",
            "interval_expr",
            "json_path_expr",
            "json_path_equals",
            "format_column_definition",
            "table_options_clause",
            "table_comment_ddl",
            "column_comment_ddl",
            "enum_type_ddl",
            "translate_error",
            "validate_native_type",
        ]

        for method_name in abstract_methods:
            assert hasattr(adapter, method_name), f"Adapter missing method: {method_name}"
            method = getattr(adapter, method_name)
            assert callable(method), f"Adapter.{method_name} is not callable"

        # Check properties
        assert hasattr(adapter, "default_port")
        assert isinstance(adapter.default_port, int)
        assert hasattr(adapter, "parameter_placeholder")
        assert isinstance(adapter.parameter_placeholder, str)

    @pytest.mark.parametrize("backend", ["mysql", "postgresql"])
    def test_indexes_sql_names_heading_columns(self, backend):
        """The index query returns the columns Heading reads (#1699)."""
        if backend == "postgresql":
            pytest.importorskip("psycopg2")
        sql = get_adapter(backend).get_indexes_sql("myschema", "mytable")
        for column in ("index_name", "column_name", "non_unique", "seq_in_index"):
            assert re.search(rf"\bAS\s+{column}\b", sql, re.I), f"query does not return {column}"
        assert "'myschema'" in sql
        assert "'mytable'" in sql


class TestDDLMethods:
    """Test DDL generation adapter methods."""

    @pytest.fixture
    def adapter(self):
        """MySQL adapter instance."""
        return MySQLAdapter()

    def test_format_column_definition_mysql(self, adapter):
        """Test MySQL column definition formatting."""
        result = adapter.format_column_definition("user_id", "bigint", nullable=False, comment="user ID")
        assert result == '`user_id` bigint NOT NULL COMMENT "user ID"'

        # Test without comment
        result = adapter.format_column_definition("name", "varchar(255)", nullable=False)
        assert result == "`name` varchar(255) NOT NULL"

        # Test nullable
        result = adapter.format_column_definition("description", "text", nullable=True)
        assert result == "`description` text"

        # Test with default
        result = adapter.format_column_definition("status", "int", default="DEFAULT 1")
        assert result == "`status` int DEFAULT 1"

    def test_table_options_clause_mysql(self, adapter):
        """Test MySQL table options clause."""
        result = adapter.table_options_clause("test table")
        assert result == 'ENGINE=InnoDB, COMMENT "test table"'

        result = adapter.table_options_clause()
        assert result == "ENGINE=InnoDB"

    def test_table_comment_ddl_mysql(self, adapter):
        """Test MySQL table comment DDL (should be None)."""
        result = adapter.table_comment_ddl("`schema`.`table`", "test comment")
        assert result is None

    def test_column_comment_ddl_mysql(self, adapter):
        """Test MySQL column comment DDL (should be None)."""
        result = adapter.column_comment_ddl("`schema`.`table`", "column", "test comment")
        assert result is None

    def test_enum_type_ddl_mysql(self, adapter):
        """Test MySQL enum type DDL (should be None)."""
        result = adapter.enum_type_ddl("status_type", ["active", "inactive"])
        assert result is None

    def test_job_metadata_columns_mysql(self, adapter):
        """Job metadata is declared in DataJoint notation, compiled like any attribute."""
        from datajoint.declare import compile_attribute
        from datajoint.declare import JOB_METADATA_DEFINITION

        compiled = [
            compile_attribute(line, in_key=False, foreign_key_sql=[], context={}, adapter=adapter)
            for line in JOB_METADATA_DEFINITION
        ]
        names = [c[0] for c in compiled]
        sql = [c[1] for c in compiled]
        assert names == ["_job_start_time", "_job_duration", "_job_version"]
        assert "datetime(3)" in sql[0] and ":datetime(3):" in sql[0]
        assert "float" in sql[1]
        assert "varchar(64)" in sql[2]


class TestPostgreSQLDDLMethods:
    """Test PostgreSQL-specific DDL generation methods."""

    @pytest.fixture
    def postgres_adapter(self):
        """Get PostgreSQL adapter for testing."""
        pytest.importorskip("psycopg2")
        return get_adapter("postgresql")

    def test_format_column_definition_postgres(self, postgres_adapter):
        """Test PostgreSQL column definition formatting."""
        result = postgres_adapter.format_column_definition("user_id", "bigint", nullable=False, comment="user ID")
        assert result == '"user_id" bigint NOT NULL'

        # Test without comment (comment handled separately in PostgreSQL)
        result = postgres_adapter.format_column_definition("name", "varchar(255)", nullable=False)
        assert result == '"name" varchar(255) NOT NULL'

        # Test nullable
        result = postgres_adapter.format_column_definition("description", "text", nullable=True)
        assert result == '"description" text'

    def test_table_options_clause_postgres(self, postgres_adapter):
        """Test PostgreSQL table options clause (should be empty)."""
        result = postgres_adapter.table_options_clause("test table")
        assert result == ""

        result = postgres_adapter.table_options_clause()
        assert result == ""

    def test_table_comment_ddl_postgres(self, postgres_adapter):
        """Test PostgreSQL table comment DDL."""
        result = postgres_adapter.table_comment_ddl('"schema"."table"', "test comment")
        assert result == 'COMMENT ON TABLE "schema"."table" IS \'test comment\''

    def test_column_comment_ddl_postgres(self, postgres_adapter):
        """Test PostgreSQL column comment DDL."""
        result = postgres_adapter.column_comment_ddl('"schema"."table"', "column", "test comment")
        assert result == 'COMMENT ON COLUMN "schema"."table"."column" IS \'test comment\''

    def test_enum_type_ddl_postgres(self, postgres_adapter):
        """Test PostgreSQL enum type DDL."""
        result = postgres_adapter.enum_type_ddl("status_type", ["active", "inactive"])
        assert result == "CREATE TYPE \"status_type\" AS ENUM ('active', 'inactive')"

    def test_replica_identity_ddl_full(self, postgres_adapter):
        """Test PostgreSQL replica identity DDL for 'full' mode."""
        result = postgres_adapter.replica_identity_ddl('"schema"."table"', "full")
        assert result == 'ALTER TABLE "schema"."table" REPLICA IDENTITY FULL'

    def test_replica_identity_ddl_default(self, postgres_adapter):
        """Test PostgreSQL replica identity DDL for 'default' mode."""
        result = postgres_adapter.replica_identity_ddl('"schema"."table"', "default")
        assert result == 'ALTER TABLE "schema"."table" REPLICA IDENTITY DEFAULT'

    def test_replica_identity_ddl_invalid_mode(self, postgres_adapter):
        """Invalid mode raises DataJointError."""
        from datajoint.errors import DataJointError

        with pytest.raises(DataJointError, match="Unsupported replica_identity mode"):
            postgres_adapter.replica_identity_ddl('"schema"."table"', "nothing")

    def test_job_metadata_columns_postgres(self, postgres_adapter):
        """Precision is the point: a bare `timestamp` gave PostgreSQL microseconds.

        The hand-written column declared `timestamp`, so PostgreSQL applied its
        default precision while MySQL got `datetime(3)`. Compiling the DataJoint
        type keeps the two backends on the same declared precision -- #1566.
        """
        from datajoint.declare import compile_attribute
        from datajoint.declare import JOB_METADATA_DEFINITION

        sql = [
            compile_attribute(line, in_key=False, foreign_key_sql=[], context={}, adapter=postgres_adapter)[1]
            for line in JOB_METADATA_DEFINITION
        ]
        assert "timestamp(3)" in sql[0], "must match MySQL's datetime(3)"
        assert "real" in sql[1]
        assert "varchar(64)" in sql[2]
        # PostgreSQL carries no inline comment; it is applied via COMMENT ON.
        assert "COMMENT" not in sql[0].upper()


class TestMySQLErrorTranslation:
    """Tests for MySQL error translation."""

    def test_column_permission_denied(self):
        """MySQL error 1143 should become AccessError."""
        from datajoint import errors

        adapter = MySQLAdapter()

        mysql_error = Exception(1143, "SELECT command denied for column 'salary'")

        result = adapter.translate_error(mysql_error)

        assert isinstance(result, errors.AccessError)


class TestPostgreSQLLostConnectionTranslation:
    """psycopg2 reports a lost connection without a SQLSTATE (#1776)."""

    @pytest.fixture
    def psycopg2(self):
        return pytest.importorskip("psycopg2")

    @pytest.mark.parametrize(
        "error_class, message",
        [
            ("OperationalError", "server closed the connection unexpectedly"),
            ("InterfaceError", "connection already closed"),
        ],
    )
    def test_lost_connection(self, psycopg2, error_class, message):
        from datajoint import errors

        result = PostgreSQLAdapter().translate_error(getattr(psycopg2, error_class)(message))
        assert isinstance(result, errors.LostConnectionError)
        assert message in str(result)

    @pytest.mark.parametrize("pgcode", ["57P01", "57P02", "57P05", "25P03"])
    def test_server_ended_session(self, pgcode):
        from datajoint import errors

        class ServerError(Exception):
            pass

        error = ServerError("terminating connection")
        error.pgcode = pgcode
        assert isinstance(PostgreSQLAdapter().translate_error(error), errors.LostConnectionError)

    @pytest.mark.parametrize("pgcode", ["23503", "23001"])
    def test_referenced_row(self, pgcode):
        """A foreign key that keeps a row is an IntegrityError, also as PostgreSQL 19 reports it."""
        from datajoint import errors

        class ServerError(Exception):
            pass

        error = ServerError("update or delete on table violates foreign key constraint")
        error.pgcode = pgcode
        assert isinstance(PostgreSQLAdapter().translate_error(error), errors.IntegrityError)

    def test_other_error_without_sqlstate_unchanged(self, psycopg2):
        error = psycopg2.ProgrammingError("can't execute an empty query")
        assert PostgreSQLAdapter().translate_error(error) is error

    def test_no_cursor_on_closed_connection(self, psycopg2):
        from datajoint import errors

        class Closed:
            closed = 1

        with pytest.raises(errors.LostConnectionError):
            PostgreSQLAdapter().get_cursor(Closed())
