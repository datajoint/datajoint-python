"""
DuckDB database adapter for DataJoint: the in-memory backend.

DuckDB runs inside the Python process. Each connection opens its own database
in memory, with no server, network, or credentials, and the database is gone
when the connection closes.

DuckDB's SQL is close to PostgreSQL's, so this adapter borrows the PostgreSQL
adapter's quoting, DML, and transaction statements. It differs in four ways:

- DuckDB is imported only when the first in-memory connection opens.
- Foreign keys are not declared in the engine. DuckDB refuses a foreign key to
  a table in another schema, and refuses to delete a referenced row even after
  the rows that refer to it were deleted earlier in the same transaction, which
  a cascading delete does. DataJoint records each foreign key in a hidden
  table and checks it itself (see ``datajoint.foreign_key_catalog``).
- SQL text is confined to the database: file, URL, and extension access are
  turned off and the settings are locked when the database opens, and SQL text
  holding more than one statement is refused.
- Declared lengths of ``char(n)`` and ``varchar(n)``, which DuckDB ignores, are
  enforced with a ``CHECK`` on the column.
"""

from __future__ import annotations

import datetime
import re
import uuid
from typing import Any

import numpy

from .. import errors
from .base import (
    JSON_BINARY_TYPES,
    JSON_DECIMAL_TYPES,
    JSON_FLOAT_TYPES,
    JSON_INTEGER_TYPES,
    JSON_JSON_TYPES,
    JSON_STRING_TYPES,
    DatabaseAdapter,
    JsonType,
    parse_json_type,
)
from .postgres import _DATE_OR_TIME, PostgreSQLAdapter

#: Hidden table, in DuckDB's ``main`` schema, that records every foreign key of
#: the database: one row per column pair.
FOREIGN_KEY_CATALOG = '"main"."~foreign_keys"'

# DuckDB's own catalogs and the schema that holds the foreign-key records
# cannot be used as schema names (case ignored).
RESERVED_SCHEMA_NAMES = frozenset(("main", "temp", "memory", "system", "information_schema", "pg_catalog"))

# DuckDB's DECIMAL holds at most 38 digits.
MAX_DECIMAL_PRECISION = 38

# The largest finite single-precision float
_FLOAT32_MAX = float(numpy.finfo(numpy.float32).max)

# Core types without parameters → DuckDB types
CORE_TYPE_MAP = {
    "int64": "BIGINT",
    "int32": "INTEGER",
    "int16": "SMALLINT",
    "int8": "TINYINT",
    "float32": "FLOAT",
    "float64": "DOUBLE",
    "bool": "BOOLEAN",
    "uuid": "UUID",
    "bytes": "BLOB",
    "json": "JSON",
    "date": "DATE",
}

# DuckDB's names for its types (duckdb_columns().data_type) → the spelling DataJoint
# reports for them. The spellings are those Heading recognizes on the servers, so
# that numeric, string, and blob attributes are classified as there.
_REPORTED_TYPES = {
    "TINYINT": "tinyint",
    "SMALLINT": "smallint",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "HUGEINT": "hugeint",
    "UTINYINT": "utinyint",
    "USMALLINT": "usmallint",
    "UINTEGER": "uinteger",
    "UBIGINT": "ubigint",
    "FLOAT": "float",
    "DOUBLE": "double",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "TIMESTAMP": "datetime",
    "TIME": "time",
    "BLOB": "blob",
    "JSON": "json",
    "UUID": "uuid",
    "VARCHAR": "varchar",
}

# The default DataJoint writes for ``= CURRENT_TIMESTAMP`` or ``CURRENT_TIMESTAMP(n)``.
# DuckDB's CURRENT_TIMESTAMP is a timestamp with time zone and takes no precision,
# so the local time without time zone is used, cut to n fractional digits.
_CURRENT_TIMESTAMP = re.compile(r"CURRENT_TIMESTAMP(?:\s*\(\s*(\d)\s*\))?", re.I)
_LOCAL_NOW = "current_localtimestamp()"
# That default as DuckDB reports it, with spaces and parentheses removed: DuckDB adds
# parentheses of its own to the expression it stores.
_LOCAL_NOW_TRUNCATED = re.compile(r"make_timestampepoch_uscurrent_localtimestamp//(\d+)\*\1")

# One ``FOREIGN KEY`` clause of a CREATE TABLE statement, as ``declare`` writes it
_FOREIGN_KEY_CLAUSE = re.compile(
    r",\s*FOREIGN KEY \((?P<columns>[^)]*)\) REFERENCES (?P<parent>\"[^\"]+\"\.\"[^\"]+\") "
    r"\((?P<ref_columns>[^)]*)\) ON UPDATE CASCADE ON DELETE RESTRICT"
)
_QUOTED_NAME = re.compile(r'"((?:[^"]|"")*)"')

# The parts of SQL text the placeholder conversion tells apart: a quoted string or
# identifier, an escaped percent sign, a %s placeholder, or any other run of text.
_SQL_PART = re.compile(r"'(?:[^']|'')*'?|\"(?:[^\"]|\"\")*\"?|%%|%s|[^'\"%]+|%")

# Statements that would make another database the default one, which DataJoint
# would then read as an empty database.
_SWITCH_DATABASE = re.compile(r"\s*USE\b", re.I)


def _import_duckdb():
    """Import DuckDB, or raise a DataJointError naming the extra to install."""
    try:
        import duckdb
    except ImportError:
        raise errors.DataJointError(
            "The in-memory backend (database.backend = 'duckdb') requires DuckDB. "
            "Install it with: pip install 'datajoint[duckdb]'"
        ) from None
    return duckdb


def _convert_placeholders(query: str, n_args: int) -> str:
    """
    Convert the DB-API placeholders of SQL text to DuckDB's.

    Outside quotes, ``%s`` is a parameter, written as ``?``, and ``%%`` a percent
    sign, as the server drivers read them. Inside a quoted string or identifier,
    ``%%`` is a percent sign, as DataJoint escapes restriction literals, and any
    other ``%`` is kept as written, so a declared comment, default, or enum value
    holding ``%s`` is stored as written.

    Raises
    ------
    DataJointError
        If the number of placeholders differs from the number of arguments.
    """
    parts = []
    placeholders = 0
    for part in _SQL_PART.findall(query):
        if part == "%s":
            placeholders += 1
            parts.append("?")
        elif part == "%%":
            parts.append("%")
        elif part[:1] in ("'", '"'):
            parts.append(part.replace("%%", "%"))
        else:
            parts.append(part)
    if placeholders != n_args:
        raise errors.DataJointError(
            f"The query has {placeholders} placeholders but {n_args} arguments were given: {query[:200]}"
        )
    return "".join(parts)


def _convert_parameter(value: Any) -> Any:
    """Convert a query parameter to a type DuckDB's Python client accepts."""
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    item = getattr(value, "item", None)
    if item is not None and type(value).__module__ == "numpy":
        return item()  # numpy scalar → Python scalar
    return value


def _round_datetime(value: datetime.datetime, declared_type: str | None) -> datetime.datetime:
    """
    Round a datetime to the fractional digits of a ``datetime(n)`` attribute.

    MySQL and PostgreSQL round a value with more digits than the column keeps;
    DuckDB's TIMESTAMP keeps six and would truncate. A bare ``datetime`` keeps
    microseconds, as on PostgreSQL.
    """
    digits = re.fullmatch(r"datetime\s*\(\s*(\d)\s*\)", declared_type or "")
    if digits is None or int(digits[1]) >= 6:
        return value
    unit = 10 ** (6 - int(digits[1]))
    remainder = value.microsecond % unit
    value = value - datetime.timedelta(microseconds=remainder)
    return value + datetime.timedelta(microseconds=unit) if 2 * remainder >= unit else value


def _single(value: Any) -> Any:
    """A single-precision float as the shortest decimal that reads back as the same value."""
    return value if value is None else float(str(numpy.float32(value)))


class DuckDBConnection:
    """
    The in-memory database of one DataJoint connection.

    Wraps the DuckDB connection object: closing it discards the database, and a
    closed database cannot be reopened.
    """

    def __init__(self, connection: Any) -> None:
        self.connection = connection
        self.closed = False

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self.connection.close()


class DuckDBCursor:
    """
    A DB-API style cursor over one in-memory database.

    Each query runs as one statement with ``%s`` placeholders, as the server
    drivers take them. Results are read in full when the statement runs, so
    ``rowcount`` holds the number of rows returned or affected.
    """

    def __init__(self, connection: DuckDBConnection, as_dict: bool = False) -> None:
        self._connection = connection
        self._as_dict = as_dict
        self._rows: list = []
        self._position = 0
        self.rowcount = -1
        self.description: Any = None
        self.statusmessage: str | None = None  # "ROLLBACK" after a COMMIT that did not commit, as in psycopg2

    def execute(self, query: str, args: Any = ()) -> None:
        duckdb = _import_duckdb()
        con = self._connection.connection
        sql = _convert_placeholders(query, len(args or ()))
        statements = con.extract_statements(sql)
        # SQL text holding more than one statement is refused, so a restriction
        # string cannot carry a second statement.
        if len(statements) > 1:
            raise errors.DataJointError(
                "SQL text holding more than one statement is refused by the in-memory backend: " + query[:200]
            )
        statement_type = statements[0].type if statements else None
        if statement_type in (duckdb.StatementType.ATTACH, duckdb.StatementType.DETACH) or (
            statement_type == duckdb.StatementType.SET and _SWITCH_DATABASE.match(sql)
        ):
            raise errors.DataJointError(
                "The in-memory backend keeps one database per connection: ATTACH, DETACH, and USE are refused."
            )
        self.statusmessage = None
        if statement_type == duckdb.StatementType.TRANSACTION and sql.strip().upper().startswith("COMMIT"):
            try:
                con.execute("SELECT 1")
            except duckdb.TransactionException:
                # An earlier statement failed, so DuckDB would roll back on COMMIT without saying so
                sql = "ROLLBACK"
                self.statusmessage = "ROLLBACK"
        params = [_convert_parameter(v) for v in (args or ())]
        try:
            result = con.execute(sql, params) if params else con.execute(sql)
        except duckdb.TransactionException as error:
            # The servers accept a ROLLBACK when no transaction is open, and so does this backend
            if sql.strip().upper() == "ROLLBACK" and "no transaction is active" in str(error):
                return
            raise
        self.description = result.description
        rows = result.fetchall() if result.description else []
        floats = [i for i, column in enumerate(self.description or ()) if column[1] == "FLOAT"]
        if floats and rows:
            # Single-precision values are returned at the precision they hold, as the
            # servers return them (15.3, not 15.300000190734863)
            rows = [tuple(_single(v) if i in floats else v for i, v in enumerate(row)) for row in rows]
        if statement_type in (duckdb.StatementType.INSERT, duckdb.StatementType.UPDATE, duckdb.StatementType.DELETE):
            # DuckDB returns the number of rows changed as the statement's only row
            self.rowcount = rows[0][0] if rows else 0
            self.description = None
            rows = []
        else:
            self.rowcount = len(rows)
        if self._as_dict and self.description:
            names = [d[0] for d in self.description]
            rows = [dict(zip(names, row)) for row in rows]
        self._rows = rows
        self._position = 0

    def fetchone(self) -> Any:
        if self._position >= len(self._rows):
            return None
        row = self._rows[self._position]
        self._position += 1
        return row

    def fetchall(self) -> list:
        rows = self._rows[self._position :]
        self._position = len(self._rows)
        return rows

    def fetchmany(self, size: int = 1) -> list:
        rows = self._rows[self._position : self._position + size]
        self._position += len(rows)
        return rows

    def __iter__(self):
        return self

    def __next__(self) -> Any:
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def close(self) -> None:
        self._rows = []


class DuckDBAdapter(DatabaseAdapter):
    """DuckDB adapter: the in-memory backend."""

    #: Quoted name of the table that records the foreign keys (``datajoint.foreign_key_catalog``)
    foreign_key_catalog = FOREIGN_KEY_CATALOG

    def __init__(self) -> None:
        # Raises the missing-package error when the first in-memory connection opens
        self._duckdb = _import_duckdb()
        self._pending_sequences: dict[str, str] = {}

    # =========================================================================
    # Backend properties
    # =========================================================================

    @property
    def backend(self) -> str:
        """Backend identifier: 'duckdb'."""
        return "duckdb"

    @property
    def default_port(self) -> int:
        """An in-memory database has no port."""
        return 0

    @property
    def connects_to_server(self) -> bool:
        """The database lives in the process: no server, credentials, or reconnection."""
        return False

    @property
    def records_foreign_keys(self) -> bool:
        """Foreign keys are recorded and checked by DataJoint, not by DuckDB."""
        return True

    @property
    def max_table_name_length(self) -> int:
        """Same limit as PostgreSQL, so that names stay portable."""
        return 63

    supports_inline_indexes = False
    supports_column_position = False
    supports_transactional_ddl = True
    auto_indexes_foreign_keys = False

    # =========================================================================
    # Connection Management
    # =========================================================================

    def connect(
        self,
        host: str | None = None,
        port: int | None = None,
        user=None,
        password=None,
        *,
        memory_limit: str | None = None,
        threads: int | None = None,
        temp_directory: str | None = None,
        **kwargs: Any,
    ) -> Any:
        """
        Open a new, empty database in memory.

        The server arguments are not used. File, URL, and extension access are
        turned off and DuckDB's settings are locked, so SQL text can reach only
        the tables of the database.

        Parameters
        ----------
        memory_limit : str, optional
            Most memory the database may use, such as ``"4GB"`` or ``"50%"``
            (``database.duckdb.memory_limit``). None keeps DuckDB's default.
        threads : int, optional
            Number of worker threads (``database.duckdb.threads``). None keeps DuckDB's default.
        temp_directory : str, optional
            Directory where data larger than memory spills (``database.duckdb.temp_directory``).
            None keeps DuckDB's default.

        Returns
        -------
        DuckDBConnection
            The database's connection.
        """
        con = self._duckdb.connect(":memory:")
        try:
            # The settings are applied with SET after connecting: the order of a
            # config dict passed to connect() is not kept, and lock_configuration
            # must come last. The resource settings are applied first: they cannot
            # change once the settings are locked.
            for name, value in (
                ("memory_limit", memory_limit),
                ("threads", threads),
                ("temp_directory", temp_directory),
            ):
                if value is None:
                    continue
                literal = str(int(value)) if name == "threads" else self.quote_string(str(value))
                try:
                    con.execute(f"SET {name} = {literal}")
                except self._duckdb.Error as error:
                    raise errors.DataJointError(
                        f"The in-memory database refused database.duckdb.{name} = {value!r}: {error}"
                    ) from None
            for setting in (
                "SET enable_external_access = false",
                "SET autoinstall_known_extensions = false",
                "SET autoload_known_extensions = false",
                "SET lock_configuration = true",
            ):
                con.execute(setting)
            con.execute(
                f"CREATE TABLE {FOREIGN_KEY_CATALOG} ("
                '"child_schema" VARCHAR NOT NULL, "child_table" VARCHAR NOT NULL, '
                '"constraint_name" VARCHAR NOT NULL, "ordinal" INTEGER NOT NULL, '
                '"parent_schema" VARCHAR NOT NULL, "parent_table" VARCHAR NOT NULL, '
                '"column_name" VARCHAR NOT NULL, "referenced_column_name" VARCHAR NOT NULL, '
                'PRIMARY KEY ("child_schema", "child_table", "constraint_name", "ordinal"))'
            )
        except Exception:
            con.close()
            raise
        return DuckDBConnection(con)

    def close(self, connection: Any) -> None:
        """Close the connection, discarding the database."""
        connection.close()

    def ping(self, connection: Any) -> bool:
        """An in-memory database is alive until it is closed."""
        return connection is not None and not connection.closed

    def get_connection_id(self, connection: Any) -> int:
        """An in-memory database has no connection ID: 0."""
        return 0

    def get_cursor(self, connection: Any, as_dict: bool = False) -> Any:
        """Return a cursor; raise if the database was closed."""
        if connection is None or connection.closed:
            raise errors.DataJointError("The in-memory database was closed; its contents are gone and it cannot be reopened.")
        return DuckDBCursor(connection, as_dict=as_dict)

    # =========================================================================
    # SQL Syntax (as PostgreSQL)
    # =========================================================================

    def quote_identifier(self, name: str) -> str:
        """Quote an identifier with double quotes: "name"."""
        return f'"{name}"'

    def quote_string(self, value: str) -> str:
        """Quote a string literal, doubling single quotes; a backslash is an ordinary character."""
        return "'" + value.replace("'", "''") + "'"

    def exact_key_column(self, column: str, sql_type: str) -> str:
        """
        Read a key column so that its value compares equal when sent back.

        A date or time column is read as text, as on PostgreSQL: DuckDB returns
        ``'infinity'`` and ``'-infinity'`` as the largest and smallest Python date
        or datetime, which are other values.
        """
        if _DATE_OR_TIME.match(sql_type):
            return f"CAST({column} AS text)"
        return super().exact_key_column(column, sql_type)

    split_full_table_name = PostgreSQLAdapter.split_full_table_name
    get_master_table_name = PostgreSQLAdapter.get_master_table_name

    def quote_comment(self, comment: str) -> str:
        """DuckDB reads a backslash as an ordinary character, so the comment is quoted as a string, with ``%`` doubled."""
        return self.quote_string(comment).replace("%", "%%")

    @property
    def parameter_placeholder(self) -> str:
        """DataJoint writes %s placeholders; the cursor converts them for DuckDB."""
        return "%s"

    def validate_schema_name(self, schema_name: str) -> None:
        """
        Refuse schema names that DuckDB reserves (case ignored).
        """
        if schema_name.lower() in RESERVED_SCHEMA_NAMES:
            raise errors.DataJointError(
                f"Schema name `{schema_name}` is reserved by the in-memory backend. "
                f"Reserved names (any case): {', '.join(sorted(RESERVED_SCHEMA_NAMES))}."
            )

    # =========================================================================
    # Type Mapping
    # =========================================================================

    def core_type_to_sql(self, core_type: str) -> str:
        """
        Convert a DataJoint core type to a DuckDB type.

        ``char(n)`` and ``varchar(n)`` are reported as
        ``varchar(n)``, to which ``format_column_definition`` adds a length check;
        ``decimal`` precision above 38 and ``datetime`` precision above 6 are
        refused; ``datetime(n)`` is a TIMESTAMP, whose values DataJoint rounds to
        ``n`` digits on insert.
        """
        if core_type in CORE_TYPE_MAP:
            return CORE_TYPE_MAP[core_type]
        match = re.fullmatch(r"datetime\s*(?:\(\s*(\d+)\s*\))?", core_type, re.I)
        if match:
            if match[1] is not None and int(match[1]) > 6:
                raise errors.DataJointError(
                    f"`{core_type}`: the in-memory backend stores at most 6 fractional digits of seconds."
                )
            return "TIMESTAMP"
        match = re.fullmatch(r"(?:var)?char\s*\(\s*(\d+)\s*\)", core_type, re.I)
        if match:
            return f"VARCHAR({match[1]})"
        match = re.fullmatch(r"decimal\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", core_type, re.I)
        if match:
            if int(match[1]) > MAX_DECIMAL_PRECISION:
                raise errors.DataJointError(
                    f"`{core_type}`: the in-memory backend stores decimals of at most {MAX_DECIMAL_PRECISION} digits."
                )
            return f"DECIMAL({match[1]},{match[2]})"
        enum = re.fullmatch(r"enum\s*\((.+)\)", core_type, re.I | re.S)
        if enum:
            # DuckDB reads double quotes as identifiers: write each value as a string literal
            values = re.findall(r"'((?:[^']|'')*)'|\"((?:[^\"]|\"\")*)\"", enum[1])
            literals = [
                self.quote_string(single.replace("''", "'") if single or not double else double.replace('""', '"'))
                for single, double in values
            ]
            return f"ENUM({', '.join(literals)})"
        raise ValueError(f"Unknown core type: {core_type}")

    def sql_type_to_core(self, sql_type: str) -> str | None:
        """Convert a DuckDB type to a DataJoint core type, if one corresponds."""
        reverse = {v: k for k, v in CORE_TYPE_MAP.items()}
        upper = sql_type.strip().upper()
        if upper in reverse:
            return reverse[upper]
        if upper in ("TIMESTAMP", "DATETIME"):
            return "datetime"
        match = re.fullmatch(r"(?:VAR)?CHAR\s*\((\d+)\)", upper)
        if match:
            return f"varchar({match[1]})"
        match = re.fullmatch(r"(?:DECIMAL|NUMERIC)\s*\((\d+),\s*(\d+)\)", upper)
        if match:
            return f"decimal({match[1]},{match[2]})"
        return None

    def validate_native_type(self, type_str: str) -> bool:
        """
        Native types are passed to DuckDB as written; DuckDB refuses a type it lacks.
        """
        return True

    # =========================================================================
    # DDL Generation
    # =========================================================================

    def create_schema_sql(self, schema_name: str) -> str:
        """CREATE SCHEMA statement. Reserved names are refused when the schema is activated."""
        return f"CREATE SCHEMA {self.quote_identifier(schema_name)}"

    def drop_schema_sql(self, schema_name: str, if_exists: bool = True) -> str:
        """DROP SCHEMA ... CASCADE statement."""
        if_exists_clause = "IF EXISTS " if if_exists else ""
        return f"DROP SCHEMA {if_exists_clause}{self.quote_identifier(schema_name)} CASCADE"

    def create_table_sql(
        self,
        table_name: str,
        columns: list[dict[str, Any]],
        primary_key: list[str],
        foreign_keys: list[dict[str, Any]],
        indexes: list[dict[str, Any]],
        comment: str | None = None,
    ) -> str:
        """CREATE TABLE statement. Foreign keys are recorded by DataJoint, not declared."""
        lines = [
            self.format_column_definition(
                col["name"],
                col["type"],
                nullable=col.get("nullable", False),
                default=f"DEFAULT {col['default']}" if "default" in col else None,
            )
            for col in columns
        ]
        if primary_key:
            lines.append(f"PRIMARY KEY ({', '.join(self.quote_identifier(c) for c in primary_key)})")
        return f"CREATE TABLE IF NOT EXISTS {table_name} (\n  " + ",\n  ".join(lines) + "\n)"

    def drop_table_sql(self, table_name: str, if_exists: bool = True) -> str:
        """DROP TABLE statement."""
        return f"DROP TABLE {'IF EXISTS ' if if_exists else ''}{table_name}"

    supports_alter = False

    def _refuse_alter(self, *args: Any, **kwargs: Any) -> Any:
        raise errors.DataJointError(
            "alter() is not available on the in-memory backend: declare the schema again with the new definitions."
        )

    alter_table_sql = _refuse_alter

    def alter_table_ddl(
        self,
        full_table_name: str,
        drop: list[str],
        changes: list[dict[str, Any]],
        table_comment: str | None = None,
    ) -> list[str]:
        """Refused: an in-memory schema is revised by declaring it again."""
        return self._refuse_alter()

    def add_column_clause(self, column_sql: str) -> str:
        """
        ADD COLUMN without the length check.

        DuckDB cannot add a column with a CHECK constraint, so an attribute added to
        an existing table (``migrate_job_metadata``) has no length check.
        """
        return "ADD COLUMN " + re.sub(r" CHECK \(length\(.+\) <= \d+\)$", "", column_sql)

    add_comment_sql = PostgreSQLAdapter.add_comment_sql

    # =========================================================================
    # DML Generation (as PostgreSQL)
    # =========================================================================

    insert_sql = PostgreSQLAdapter.insert_sql
    update_sql = PostgreSQLAdapter.update_sql
    delete_sql = PostgreSQLAdapter.delete_sql
    upsert_on_duplicate_sql = PostgreSQLAdapter.upsert_on_duplicate_sql
    skip_duplicates_clause = PostgreSQLAdapter.skip_duplicates_clause

    def get_pending_enum_ddl(self, schema_name: str) -> list[str]:
        """
        CREATE SEQUENCE statements for the ``auto_increment`` columns of the table
        being declared, clearing the pending list.

        Each sequence starts at 1 and is named uniquely, so a table declared again
        starts again at 1.
        """
        ddl = [f"CREATE SEQUENCE {name.replace('{database}', schema_name)} START 1" for name in self._pending_sequences]
        self._pending_sequences = {}
        return ddl

    # =========================================================================
    # Foreign keys recorded by DataJoint
    # =========================================================================

    def split_foreign_keys(self, create_table_sql: str) -> tuple[str, list[dict[str, Any]]]:
        """
        Remove the FOREIGN KEY clauses from a CREATE TABLE statement.

        DataJoint records the foreign keys in
        ``foreign_key_catalog`` and checks them itself.

        Returns
        -------
        tuple
            The statement without foreign keys, and one dict per foreign key with
            keys ``columns``, ``parent`` (quoted full table name) and ``ref_columns``.
        """
        foreign_keys = []
        for match in _FOREIGN_KEY_CLAUSE.finditer(create_table_sql):
            foreign_keys.append(
                dict(
                    columns=[c.replace('""', '"') for c in _QUOTED_NAME.findall(match["columns"])],
                    parent=match["parent"],
                    ref_columns=[c.replace('""', '"') for c in _QUOTED_NAME.findall(match["ref_columns"])],
                )
            )
        return _FOREIGN_KEY_CLAUSE.sub("", create_table_sql), foreign_keys

    # =========================================================================
    # Introspection
    # =========================================================================

    def list_schemas_sql(self) -> str:
        """Schemas of the database, without DuckDB's own."""
        return (
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE catalog_name = current_database() "
            "AND schema_name NOT IN ('main', 'information_schema', 'pg_catalog') "
            "ORDER BY schema_name"
        )

    def schema_exists_sql(self, schema_name: str) -> str:
        """Query returning a row if the schema exists."""
        return (
            "SELECT schema_name FROM information_schema.schemata "
            f"WHERE catalog_name = current_database() AND schema_name = {self.quote_string(schema_name)}"
        )

    def list_tables_sql(self, schema_name: str, pattern: str | None = None) -> str:
        """Base tables of a schema."""
        sql = (
            "SELECT table_name FROM duckdb_tables() "
            f"WHERE database_name = current_database() AND schema_name = {self.quote_string(schema_name)}"
        )
        if pattern:
            sql += f" AND table_name LIKE '{pattern}'"
        return sql

    def get_table_info_sql(self, schema_name: str, table_name: str) -> str:
        """Table metadata, with the comment as ``table_comment``."""
        return (
            "SELECT table_name, schema_name AS table_schema, comment AS table_comment FROM duckdb_tables() "
            f"WHERE database_name = current_database() AND schema_name = {self.quote_string(schema_name)} "
            f"AND table_name = {self.quote_string(table_name)}"
        )

    def get_columns_sql(self, schema_name: str, table_name: str) -> str:
        """Column definitions, with comments and any one-column CHECK expression."""
        schema, table = self.quote_string(schema_name), self.quote_string(table_name)
        return (
            "SELECT c.column_name, c.data_type, c.is_nullable, c.column_default, c.comment AS column_comment, "
            "k.expression AS check_expression "
            "FROM duckdb_columns() c "
            "LEFT JOIN (SELECT schema_name, table_name, constraint_column_names[1] AS column_name, "
            "  min(expression) AS expression FROM duckdb_constraints() "
            "  WHERE constraint_type = 'CHECK' AND len(constraint_column_names) = 1 "
            "  GROUP BY ALL) k "
            "ON k.schema_name = c.schema_name AND k.table_name = c.table_name AND k.column_name = c.column_name "
            f"WHERE c.database_name = current_database() AND c.schema_name = {schema} AND c.table_name = {table} "
            "ORDER BY c.column_index"
        )

    def _primary_key_columns(self, where: str) -> str:
        """Primary key columns in key order, as (schema_name, table_name, column_name, ord)."""
        return (
            "SELECT schema_name, table_name, unnest(constraint_column_names) AS column_name, "
            "generate_subscripts(constraint_column_names, 1) AS ord "
            "FROM duckdb_constraints() "
            f"WHERE database_name = current_database() AND constraint_type = 'PRIMARY KEY' AND {where}"
        )

    def get_primary_key_sql(self, schema_name: str, table_name: str) -> str:
        """Primary key columns, in key order."""
        where = f"schema_name = {self.quote_string(schema_name)} AND table_name = {self.quote_string(table_name)}"
        return f"SELECT column_name FROM ({self._primary_key_columns(where)}) ORDER BY ord"

    def get_foreign_keys_sql(self, schema_name: str, table_name: str) -> str:
        """Foreign keys of a table, from the records DataJoint keeps."""
        return (
            "SELECT constraint_name, column_name, parent_table AS foreign_table_name, "
            "referenced_column_name AS foreign_column_name "
            f"FROM {FOREIGN_KEY_CATALOG} "
            f"WHERE child_schema = {self.quote_string(schema_name)} AND child_table = {self.quote_string(table_name)} "
            "ORDER BY constraint_name, ordinal"
        )

    def load_primary_keys_sql(self, schemas_list: str, like_pattern: str) -> str:
        """Primary key columns of every table in the schemas, for the dependency graph."""
        where = f"schema_name IN ({schemas_list}) AND table_name NOT LIKE {like_pattern}"
        return (
            "SELECT '\"' || schema_name || '\".\"' || table_name || '\"' AS tab, column_name "
            f"FROM ({self._primary_key_columns(where)}) ORDER BY schema_name, table_name, ord"
        )

    def load_foreign_keys_sql(self, schemas_list: str, like_pattern: str) -> str:
        """
        Foreign keys to or from the schemas, from the records DataJoint keeps.

        The dependency graph is read from these records,
        where the servers read it from the engine's catalog.
        """
        return (
            "SELECT constraint_name, "
            "'\"' || child_schema || '\".\"' || child_table || '\"' AS referencing_table, "
            "'\"' || parent_schema || '\".\"' || parent_table || '\"' AS referenced_table, "
            "column_name, referenced_column_name "
            f"FROM {FOREIGN_KEY_CATALOG} "
            f"WHERE child_table NOT LIKE {like_pattern} "
            f"AND (parent_schema IN ({schemas_list}) OR child_schema IN ({schemas_list})) "
            "ORDER BY child_schema, child_table, constraint_name, ordinal"
        )

    def find_downstream_schemas_sql(self, schemas_list: str) -> str:
        """Schemas with foreign keys to the given schemas."""
        return (
            f"SELECT DISTINCT child_schema AS schema_name FROM {FOREIGN_KEY_CATALOG} "
            f"WHERE parent_schema IN ({schemas_list}) AND child_schema NOT IN ({schemas_list})"
        )

    def find_upstream_schemas_sql(self, schemas_list: str) -> str:
        """Schemas that the given schemas refer to."""
        return (
            f"SELECT DISTINCT parent_schema AS schema_name FROM {FOREIGN_KEY_CATALOG} "
            f"WHERE child_schema IN ({schemas_list}) AND parent_schema NOT IN ({schemas_list})"
        )

    def get_constraint_info_sql(self, constraint_name: str, schema_name: str, table_name: str) -> str:
        """Columns of a recorded foreign key, in order."""
        return (
            "SELECT column_name AS fk_attrs, "
            "'\"' || parent_schema || '\".\"' || parent_table || '\"' AS parent, "
            f"referenced_column_name AS pk_attrs FROM {FOREIGN_KEY_CATALOG} "
            "WHERE constraint_name = %s AND child_schema = %s AND child_table = %s "
            "ORDER BY ordinal"
        )

    def parse_foreign_key_error(self, error_message: str) -> dict[str, str | list[str] | None] | None:
        """
        Parse the message of an IntegrityError raised by DataJoint's foreign-key checks.

        The message names the referencing table, the constraint, and the referenced
        table, all quoted with their schema (see ``datajoint.foreign_key_catalog``).
        """
        match = re.search(
            r'\((?P<child>"[^"]+"\."[^"]+"), CONSTRAINT (?P<name>"[^"]+") FOREIGN KEY \((?P<fk_attrs>[^)]*)\) '
            r'REFERENCES (?P<parent>"[^"]+"\."[^"]+") \((?P<pk_attrs>[^)]*)\)\)',
            error_message,
        )
        if match is None:
            return None
        return dict(
            child=match["child"],
            name=match["name"],
            fk_attrs=_QUOTED_NAME.findall(match["fk_attrs"]),
            parent=match["parent"],
            pk_attrs=_QUOTED_NAME.findall(match["pk_attrs"]),
        )

    def get_indexes_sql(self, schema_name: str, table_name: str) -> str:
        """
        Secondary indexes, one row per key column.

        DuckDB lists an index's key parts as text, e.g. ``[a, b]``. A part that is
        not a column of the table gets a NULL ``column_name``, as an expression
        does on the servers.
        """
        schema, table = self.quote_string(schema_name), self.quote_string(table_name)
        return (
            "SELECT i.index_name, col.column_name, CASE WHEN i.is_unique THEN 0 ELSE 1 END AS non_unique, "
            "i.seq_in_index FROM ("
            "  SELECT index_name, schema_name, table_name, is_unique, "
            "  unnest(parts) AS part, generate_subscripts(parts, 1) AS seq_in_index FROM ("
            "    SELECT index_name, schema_name, table_name, is_unique, "
            "    string_split(trim(expressions, '[]'), ', ') AS parts FROM duckdb_indexes() "
            f"    WHERE database_name = current_database() AND schema_name = {schema} AND table_name = {table} "
            "    AND NOT is_primary)"
            ") i LEFT JOIN duckdb_columns() col ON col.database_name = current_database() "
            "AND col.schema_name = i.schema_name AND col.table_name = i.table_name "
            "AND col.column_name = trim(i.part, '\"') "
            "ORDER BY i.index_name, i.seq_in_index"
        )

    def parse_column_info(self, row: dict[str, Any]) -> dict[str, Any]:
        """
        Parse a column row from ``get_columns_sql``.

        Types are reported in the spellings Heading recognizes on the servers:
        ``integer``, ``double``, ``datetime``, ``decimal(p,s)``, ``enum(...)``,
        and ``varchar(n)`` when the column has DataJoint's length check. A column
        whose default draws from a sequence is reported as ``auto_increment``.
        """
        data_type = row["data_type"]
        upper = data_type.upper()
        if upper.startswith("ENUM("):
            sql_type = "enum" + data_type[4:]
        elif upper.startswith("DECIMAL("):
            sql_type = "decimal" + data_type[7:].replace(" ", "")
        elif upper == "VARCHAR":
            # The length is in DataJoint's CHECK, or, for an attribute added to an existing
            # table, which DuckDB cannot add with a CHECK, in the core-type marker of the comment
            length = re.fullmatch(r"\(length\(.+\) <= (\d+)\)", row.get("check_expression") or "") or re.match(
                r":(?:var)?char\((\d+)\):", row.get("column_comment") or ""
            )
            sql_type = f"varchar({length[1]})" if length else "varchar"
        else:
            sql_type = _REPORTED_TYPES.get(upper, data_type.lower())

        default = row["column_default"]
        extra = ""
        if default is not None:
            if default.startswith("nextval("):
                extra, default = "auto_increment", None
            elif default == _LOCAL_NOW:
                default = "CURRENT_TIMESTAMP"
            elif truncated := _LOCAL_NOW_TRUNCATED.fullmatch(re.sub(r"[()\s]", "", default)):
                digits = 7 - len(truncated[1])  # the unit is 10 ** (6 - digits)
                default = f"CURRENT_TIMESTAMP({digits})"
            else:
                # DuckDB reports a literal default cast to the column type, e.g.
                # CAST('abc' AS VARCHAR), or quoted: report the value alone.
                literal = re.fullmatch(r"(?:CAST\()?'((?:[^']|'')*)'(?: AS [^)]+\))?(?:::[\w\s\"().,']+)?", default)
                if literal:
                    default = literal[1].replace("''", "'")
                elif default.upper() == "NULL" or default.upper().startswith("CAST(NULL"):
                    default = None
        return {
            "name": row["column_name"],
            "type": sql_type,
            "nullable": row["is_nullable"] in (True, "YES"),
            "default": default,
            "comment": row.get("column_comment"),
            "key": "",
            "extra": extra,
        }

    # =========================================================================
    # Transactions
    # =========================================================================

    def start_transaction_sql(self, isolation_level: str | None = None) -> str:
        """BEGIN TRANSACTION. DuckDB has one isolation level (snapshot isolation)."""
        return "BEGIN TRANSACTION"

    commit_sql = PostgreSQLAdapter.commit_sql
    rollback_sql = PostgreSQLAdapter.rollback_sql

    # =========================================================================
    # Functions and Expressions
    # =========================================================================

    def current_timestamp_expr(self, precision: int | None = None) -> str:
        """
        The current local time, as a timestamp without time zone.

        DuckDB's CURRENT_TIMESTAMP carries a time zone and takes no precision.
        With a precision below 6, the time is cut to that many fractional digits.
        """
        if precision is None or precision >= 6:
            return _LOCAL_NOW
        unit = 10 ** (6 - precision)
        return f"make_timestamp((epoch_us({_LOCAL_NOW}) // {unit}) * {unit})"

    def adapt_insert_value(self, attr: Any, value: Any) -> Any:
        """
        Round ``datetime(n)`` values and refuse ``float`` values out of range, as the servers do.

        - A ``datetime(n)`` value, given as a datetime or an ISO string, is rounded
          to ``n`` fractional digits: DuckDB's TIMESTAMP keeps six and would
          truncate the rest.
        - A finite value beyond the range of a single-precision ``float`` raises:
          DuckDB would store it as infinity.
        """
        if attr.type == "datetime":
            if isinstance(value, str):
                try:
                    parsed = datetime.datetime.fromisoformat(value)
                except ValueError:
                    return value  # left for DuckDB to read, or to refuse
                if parsed.tzinfo is not None:
                    return value
                value = parsed
            if isinstance(value, datetime.datetime):
                return _round_datetime(value, attr.original_type)
        elif attr.type == "float" and not isinstance(value, (bool, numpy.bool_)):
            try:
                number = float(value)
            except (TypeError, ValueError):
                return value
            if numpy.isfinite(number) and abs(number) > _FLOAT32_MAX:
                raise errors.DataJointError(
                    f"Value {value!r} is out of range for the single-precision attribute `{attr.name}`."
                )
        return value

    def statement_timestamp_expr(self, precision: int | None = None) -> str:
        """
        The local time when the statement is written, as a timestamp literal.

        DuckDB has no statement time: its current time is the start of the
        transaction. The database runs in this process, so the process clock
        is the database's clock.
        """
        now = datetime.datetime.now()
        if precision is not None and precision < 6:
            unit = 10 ** (6 - precision)
            now = now.replace(microsecond=now.microsecond // unit * unit)
        return f"TIMESTAMP '{now.isoformat(sep=' ')}'"

    interval_expr = PostgreSQLAdapter.interval_expr

    def current_user_expr(self) -> str:
        """An in-memory database has no user: the empty string."""
        return "''"

    def _json_path(self, path: str) -> str:
        """A DataJoint JSON path (``a.b[0]``) as a quoted DuckDB JSONPath literal."""
        parts = []
        for part in path.split("."):
            name, _, indices = part.partition("[")
            parts.append('."' + name.replace('"', '\\"') + '"' if name else "")
            if indices:
                parts.append("[" + indices)
        return self.quote_string("$" + "".join(parts))

    def json_path_expr(self, column: str, path: str, return_type: str | None = None) -> str:
        """
        JSON path extraction: the value's text, cast to ``return_type`` if given.

        Examples
        --------
        >>> adapter.json_path_expr('data', 'a.b')
        'json_extract_string("data", \\'$."a"."b"\\')'
        """
        quoted_col = self.quote_identifier(column)
        json_path = self._json_path(path)
        if not return_type:
            return f"json_extract_string({quoted_col}, {json_path})"
        json_type = parse_json_type(return_type)
        if json_type.name in JSON_JSON_TYPES:
            return f"json_extract({quoted_col}, {json_path})"
        expr = f"CAST(json_extract_string({quoted_col}, {json_path}) AS {self._json_cast_type(json_type)})"
        return expr + (f" COLLATE {json_type.collate}" if json_type.collate else "")

    @staticmethod
    def _json_cast_type(json_type: JsonType) -> str:
        """Map a parsed JSON path type annotation onto a DuckDB type to cast to."""
        name, args = json_type.name, json_type.args
        if name in JSON_INTEGER_TYPES:
            # MySQL's UNSIGNED is 64-bit unsigned; every other integer is 64-bit signed
            return "UBIGINT" if name.startswith("unsigned") else "BIGINT"
        if name in JSON_FLOAT_TYPES:
            return "FLOAT" if json_type.single_precision else "DOUBLE"
        if name in JSON_DECIMAL_TYPES:
            return "DECIMAL" + args
        if name in JSON_STRING_TYPES:
            return "VARCHAR"
        if name in JSON_BINARY_TYPES:
            return "BLOB"
        if name in ("bool", "boolean"):
            return "BOOLEAN"
        if name in ("date", "uuid", "interval"):
            return name.upper()
        if name == "bit":
            return "BIT"
        if name in ("timetz",) or (name == "time" and json_type.zone == "with"):
            return "TIMETZ"
        if name == "time":
            return "TIME"
        if name == "timestamptz" or json_type.zone == "with":
            return "TIMESTAMPTZ"
        return "TIMESTAMP"  # datetime, timestamp: DuckDB takes no fractional precision

    def json_path_equals(self, column: str, path: str, value: str) -> str:
        """
        Compare the JSON value at a path with a JSON literal, as JSON values.

        Numbers compare numerically (``64`` equals ``64.0``); other values compare
        by their JSON text, so a string never equals a number or a boolean.
        """
        quoted_col, json_path = self.quote_identifier(column), self._json_path(path)
        extracted = f"json_extract({quoted_col}, {json_path})"
        # % is doubled for the placeholder conversion, as in other restriction literals
        literal = self.quote_string(value).replace("%", "%%")
        number = re.fullmatch(r"-?\d+(?:\.(\d+))?", value)
        if number:
            # Compared as exact numbers (TRY_CAST: the conditions are not evaluated in
            # order, so a string is cast too). An integer compares as a 128-bit integer
            # when the stored number is integral; a fraction compares at its own scale.
            text = f"json_extract_string({quoted_col}, {json_path})"
            numeric = f"json_type({extracted}) IN ('UBIGINT', 'BIGINT', 'DOUBLE')"
            if number[1] is None:
                return (
                    f"({numeric} AND CASE WHEN TRY_CAST({text} AS HUGEINT) IS NOT NULL "
                    f"AND NOT regexp_matches({text}, '[.eE]') "
                    f"THEN TRY_CAST({text} AS HUGEINT) = {value} "
                    f"ELSE TRY_CAST({text} AS DOUBLE) = {value} END)"
                )
            scale = min(len(number[1]), 38 - len(value.split(".")[0].lstrip("-")))
            return (
                f"({numeric} AND TRY_CAST({text} AS DOUBLE) = CAST({literal} AS DOUBLE) "
                f"AND TRY_CAST({text} AS DECIMAL(38, {scale})) = CAST({literal} AS DECIMAL(38, {scale})))"
            )
        # json() writes the literal as DuckDB writes extracted JSON, without spaces
        return f"{extracted} = json({literal})"

    def translate_expression(self, expr: str) -> str:
        """Translate MySQL functions as for PostgreSQL (GROUP_CONCAT → STRING_AGG and others)."""
        return PostgreSQLAdapter.translate_expression(self, expr)  # type: ignore[arg-type]

    # =========================================================================
    # Column definitions
    # =========================================================================

    def format_column_definition(
        self,
        name: str,
        sql_type: str,
        nullable: bool = False,
        default: str | None = None,
        comment: str | None = None,
    ) -> str:
        """
        Format a column definition.

        - ``varchar(n)`` and ``char(n)`` get a CHECK on the length, which DuckDB
          does not enforce on its own.
        - ``auto_increment`` draws its default from a sequence of its own, created
          before the table (``get_pending_enum_ddl``).
        - A ``CURRENT_TIMESTAMP`` default is the local time without time zone.
        """
        quoted = self.quote_identifier(name)
        auto_increment = re.search(r"\s+auto_increment\b", sql_type, re.I)
        if auto_increment:
            sql_type = sql_type[: auto_increment.start()] + sql_type[auto_increment.end() :]
            sequence = '"{database}".' + self.quote_identifier(f"~seq_{uuid.uuid4().hex}")
            self._pending_sequences[sequence] = name
            default = f"NOT NULL DEFAULT nextval({self.quote_string(sequence)})"
        length = re.fullmatch(r"(?:var)?char\s*\(\s*(\d+)\s*\)", sql_type.strip(), re.I)
        parts = [quoted, f"VARCHAR({length[1]})" if length else sql_type]
        if default:
            parts.append(self._default_expression(default, comment))
        elif not nullable:
            parts.append("NOT NULL")
        if length:
            parts.append(f"CHECK (length({quoted}) <= {length[1]})")
        return " ".join(parts)

    def _default_expression(self, default: str, comment: str | None) -> str:
        """
        A column default with ``CURRENT_TIMESTAMP`` written as the local time, cut
        to the declared ``datetime(n)``, whose precision only the core-type marker
        of the comment records.
        """
        precision = re.match(r":datetime\s*\(\s*(\d)\s*\):", comment or "")
        if precision:
            default = re.sub(r"\bCURRENT_TIMESTAMP\b(?!\s*\()", f"CURRENT_TIMESTAMP({precision[1]})", default, flags=re.I)
        return _CURRENT_TIMESTAMP.sub(lambda m: self.current_timestamp_expr(int(m[1]) if m[1] else None), default)

    def table_options_clause(self, comment: str | None = None) -> str:
        """No table options: the comment is set with COMMENT ON."""
        return ""

    table_comment_ddl = PostgreSQLAdapter.table_comment_ddl
    column_comment_ddl = PostgreSQLAdapter.column_comment_ddl

    def enum_type_ddl(self, type_name: str, values: list[str]) -> str | None:
        """Enums are spelled inline: ENUM('a', 'b')."""
        return None

    # =========================================================================
    # Error Translation
    # =========================================================================

    def translate_error(self, error: Exception, query: str = "") -> Exception:
        """
        Translate a DuckDB exception into DataJoint's error classes.

        LostConnectionError is never raised: an in-memory database has no network.
        It has no privileges either; AccessError reports SQL that reaches for a file,
        URL, or extension, which the connection turns off.
        """
        if isinstance(error, errors.DataJointError):
            return error
        duckdb = self._duckdb
        message = str(error)
        if isinstance(error, duckdb.ConstraintException):
            if "Duplicate key" in message or "duplicate key" in message:
                return errors.DuplicateError(message)
            if "NOT NULL constraint failed" in message:
                return errors.MissingAttributeError(message)
            if "CHECK constraint failed" in message and "length(" in message:
                return errors.DataJointError("A value is longer than its attribute's declared length. " + message)
            return errors.IntegrityError(message)
        if isinstance(error, duckdb.ParserException):
            return errors.QuerySyntaxError(message, query)
        if isinstance(error, duckdb.CatalogException):
            if re.search(r"Table with name .* does not exist", message):
                return errors.MissingTableError(message, query)
            schema_exists = re.match(r'.*Schema with name "(.+)" already exists', message, re.S)
            if schema_exists and re.match(r"\s*CREATE\s+SCHEMA", query, re.I):
                return errors.DataJointError(
                    f"Schema `{schema_exists[1]}` collides with an existing schema whose name differs only by case. "
                    "The in-memory backend treats names as case-insensitive."
                )
            return errors.DataJointError(message)
        if isinstance(error, duckdb.BinderException):
            if "Referenced column" in message and "not found" in message:
                return errors.UnknownAttributeError(message)
            return errors.QuerySyntaxError(message, query)
        if isinstance(error, duckdb.DependencyException):
            return errors.DataJointError(message)
        if isinstance(error, duckdb.OutOfMemoryException):
            return errors.DataJointError(
                "The in-memory database ran out of memory; database.duckdb.memory_limit sets how much "
                "it may use. " + message
            )
        if isinstance(error, duckdb.PermissionException):
            return errors.AccessError(
                "The in-memory database cannot read or write files, URLs, or extensions.", message, query
            )
        if isinstance(error, duckdb.InvalidInputException):
            if "configuration has been locked" in message:
                return errors.DataJointError(
                    "The in-memory database's settings cannot change once it is open; set "
                    "database.duckdb.memory_limit, threads, and temp_directory before connecting. " + message
                )
            return errors.DataJointError(message)
        if isinstance(error, duckdb.TransactionException):
            if "transaction is aborted" in message:
                return errors.DataJointError(
                    "An earlier error aborted the transaction; cancel it before running another query. " + message
                )
            return errors.DataJointError(message)
        if isinstance(error, duckdb.ConnectionException):
            return errors.DataJointError("The in-memory database was closed; its contents are gone. " + message)
        return error
