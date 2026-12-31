"""
Abstract base class for database backend adapters.

This module defines the interface that all database adapters must implement
to support multiple database backends (MySQL, PostgreSQL, etc.) in DataJoint.
"""

from __future__ import annotations

import hashlib
import importlib
import re
from abc import ABC, abstractmethod
from types import ModuleType
from typing import Any, NamedTuple

from ..errors import DataJointError

# Parts of a JSON path type annotation (``attr.path:type``). The annotation has
# already passed ``condition._JSON_TYPE_PATTERN``; this only splits it.
_JSON_TYPE_PARTS = re.compile(
    r"\s*(?P<name>(?:un)?signed(?:\s+int(?:eger)?)?|double(?:\s+precision)?|char(?:acter)?(?:\s+varying)?|[a-z]+\d?)"
    r"(?:\s*\((?P<args>\s*\d+\s*(?:,\s*\d+\s*)?)\))?"
    r"(?:\s+(?P<zone>with|without)\s+time\s+zone)?"
    r"(?:\s+(?:character\s+set|charset)\s+(?P<charset>\w+))?"
    r"(?:\s+collate\s+(?P<collate>\w+))?\s*",
    re.IGNORECASE,
)

# Type names accepted in a JSON path annotation, grouped by the kind of value they name.
# Each adapter maps every name onto its own types, or rejects it with a DataJointError.
JSON_INTEGER_TYPES = frozenset(
    "signed, signed int, signed integer, unsigned, unsigned int, unsigned integer, "
    "int, int2, int4, int8, integer, tinyint, smallint, mediumint, bigint, year".split(", ")
)
JSON_FLOAT_TYPES = frozenset("real, float, float4, float8, double, double precision".split(", "))
JSON_DECIMAL_TYPES = frozenset(("decimal", "numeric", "dec"))
JSON_BOOLEAN_TYPES = frozenset(("bool", "boolean"))
JSON_STRING_TYPES = frozenset("char, character, nchar, varchar, char varying, character varying, text".split(", "))
JSON_BINARY_TYPES = frozenset(("binary", "varbinary", "bytea"))
JSON_JSON_TYPES = frozenset(("json", "jsonb"))
JSON_TIME_TYPES = frozenset(("date", "time", "timetz", "datetime", "timestamp", "timestamptz", "interval"))
JSON_OTHER_TYPES = frozenset(("bit", "uuid"))

# A single-precision float column, as the server reports its type
_SINGLE_PRECISION = re.compile(r"\s*(float|float4|real)\s*(\([^)]*\))?(\s+unsigned)?\s*$", re.IGNORECASE)

_JSON_TYPE_NAMES = (
    JSON_INTEGER_TYPES
    | JSON_FLOAT_TYPES
    | JSON_DECIMAL_TYPES
    | JSON_BOOLEAN_TYPES
    | JSON_STRING_TYPES
    | JSON_BINARY_TYPES
    | JSON_JSON_TYPES
    | JSON_TIME_TYPES
    | JSON_OTHER_TYPES
)

# How many arguments a type takes: precision and scale for a decimal; a length, a float
# precision, or fractional seconds; or an integer display width, which is dropped.
# Every other type takes none.
_JSON_TYPE_MAX_ARGS = {
    **dict.fromkeys(JSON_DECIMAL_TYPES, 2),
    **dict.fromkeys(
        JSON_INTEGER_TYPES
        | JSON_STRING_TYPES
        | {"float", "binary", "varbinary", "bit", "time", "timetz", "datetime", "timestamp", "timestamptz", "interval"},
        1,
    ),
}

# Annotations that work on every backend, for error messages
JSON_PORTABLE_TYPES = (
    "signed, unsigned, int, integer, smallint, bigint, decimal(p,s), numeric(p,s), real, float, float(p), "
    "double, bool, boolean, char(n), varchar(n), text, date, time, datetime, timestamp, json"
)


class JsonType(NamedTuple):
    """A JSON path type annotation split into its parts (see ``parse_json_type``)."""

    name: str  # lower case with single spaces, e.g. 'int', 'double precision'
    args: str  # '' or the argument list as written, e.g. '(10, 2)'
    zone: str | None  # 'with' or 'without' (time zone), or None
    charset: str | None
    collate: str | None

    @property
    def single_precision(self) -> bool:
        """
        Whether a floating-point type is single precision.

        As in PostgreSQL, ``real``, ``float4`` and ``float(p)`` with ``p`` up to 24 are
        single precision; ``float``, ``float8``, ``double``, ``double precision`` and
        ``float(p)`` with ``p`` from 25 to 53 are double precision.
        """
        return self.name in ("real", "float4") or (self.name == "float" and bool(self.args) and int(self.args[1:-1]) <= 24)


def parse_json_type(annotation: str) -> JsonType:
    """
    Split a JSON path type annotation into its parts.

    Parameters
    ----------
    annotation : str
        Type annotation from an ``attr.path:type`` key, e.g. ``'decimal(10, 2)'``.

    Returns
    -------
    JsonType
        Name, arguments, time zone qualifier, character set, and collation.

    Raises
    ------
    DataJointError
        If the annotation is not a known type name, gives a type more arguments than
        it takes (e.g. ``float(10,2)``), gives ``float`` a precision outside 1 to 53,
        or combines a qualifier with a type that does not take it (e.g. ``int with
        time zone``).
    """
    match = _JSON_TYPE_PARTS.fullmatch(annotation)
    name = " ".join(match["name"].lower().split()) if match else None
    if match is None or name not in _JSON_TYPE_NAMES:
        raise DataJointError(f"Unsupported JSON path type `{annotation}`. Portable types: {JSON_PORTABLE_TYPES}.")
    max_args = _JSON_TYPE_MAX_ARGS.get(name, 0)
    if match["args"] and match["args"].count(",") + 1 > max_args:
        raise DataJointError(
            f"JSON path type `{annotation}`: {name} takes "
            + ("no arguments." if max_args == 0 else "one argument. Only decimal and numeric take precision and scale.")
        )
    if name == "float" and match["args"] and not 1 <= int(match["args"]) <= 53:
        # MySQL would take float(0) and PostgreSQL would not; neither takes more than 53
        raise DataJointError(f"JSON path type `{annotation}`: float takes a precision from 1 to 53.")
    if match["zone"] and name not in ("time", "datetime", "timestamp"):
        raise DataJointError(f"JSON path type `{annotation}`: only time and timestamp types take a time zone qualifier.")
    if (match["charset"] or match["collate"]) and name not in JSON_STRING_TYPES:
        raise DataJointError(f"JSON path type `{annotation}`: only string types take a character set or collation.")
    args = f"({match['args']})" if match["args"] else ""
    return JsonType(name, args, match["zone"] and match["zone"].lower(), match["charset"], match["collate"])


def import_driver(module: str, backend: str, extra: str) -> ModuleType:
    """
    Import a database driver, or name the extra that installs it.

    Database drivers are optional extras, so adapters import them when they are
    created rather than when ``datajoint`` is imported.

    Parameters
    ----------
    module : str
        Import name of the driver, e.g. ``'pymysql'`` or ``'psycopg2'``.
    backend : str
        Backend name for the error message, e.g. ``'MySQL'``.
    extra : str
        The ``datajoint`` extra that installs the driver, e.g. ``'mysql'``.

    Returns
    -------
    ModuleType
        The imported driver module.

    Raises
    ------
    DataJointError
        If the driver is not installed.
    """
    try:
        return importlib.import_module(module)
    except ImportError as error:
        raise DataJointError(
            f"The {backend} backend requires the {module} driver, which is not installed. "
            f'Install it with: pip install "datajoint[{extra}]"'
        ) from error


# Keys accepted in a ``use_tls`` dict, for every backend (PyMySQL ``ssl`` names)
TLS_KEYS = ("ca", "capath", "cert", "key", "password", "cipher", "check_hostname", "verify_mode")


def check_tls_keys(use_tls: dict) -> None:
    """
    Raise if a ``use_tls`` dict has a key that DataJoint does not know.

    A misspelled key (for example ``ssl_ca`` for ``ca``) would otherwise be
    ignored, and the connection would run without the intended certificate
    check.

    Raises
    ------
    DataJointError
        If ``use_tls`` has a key not in :data:`TLS_KEYS`.
    """
    unknown = sorted(repr(k) for k in use_tls if k not in TLS_KEYS)
    if unknown:
        raise DataJointError(f"Unknown use_tls key(s): {', '.join(unknown)}. Accepted keys: {', '.join(TLS_KEYS)}.")


class DatabaseAdapter(ABC):
    """
    Abstract base class for database backend adapters.

    Adapters provide database-specific implementations for SQL generation,
    type mapping, error translation, and connection management.
    """

    # =========================================================================
    # Connection Management
    # =========================================================================

    @abstractmethod
    def connect(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        **kwargs: Any,
    ) -> Any:
        """
        Establish database connection.

        Parameters
        ----------
        host : str
            Database server hostname.
        port : int
            Database server port.
        user : str
            Username for authentication.
        password : str
            Password for authentication.
        **kwargs : Any
            Additional backend-specific connection parameters.

        Returns
        -------
        Any
            Database connection object (backend-specific).
        """
        ...

    @abstractmethod
    def close(self, connection: Any) -> None:
        """
        Close the database connection.

        Parameters
        ----------
        connection : Any
            Database connection object to close.
        """
        ...

    @abstractmethod
    def ping(self, connection: Any) -> bool:
        """
        Check if connection is alive.

        Parameters
        ----------
        connection : Any
            Database connection object to check.

        Returns
        -------
        bool
            True if connection is alive, False otherwise.
        """
        ...

    @abstractmethod
    def get_connection_id(self, connection: Any) -> int:
        """
        Get the current connection/backend process ID.

        Parameters
        ----------
        connection : Any
            Database connection object.

        Returns
        -------
        int
            Connection or process ID.
        """
        ...

    @property
    @abstractmethod
    def default_port(self) -> int:
        """
        Default port for this database backend.

        Returns
        -------
        int
            Default port number (3306 for MySQL, 5432 for PostgreSQL).
        """
        ...

    @property
    @abstractmethod
    def backend(self) -> str:
        """
        Backend identifier string.

        Returns
        -------
        str
            Backend name: 'mysql', 'postgresql', or 'duckdb'.
        """
        ...

    @property
    def connects_to_server(self) -> bool:
        """
        Whether the backend is a database server reached with credentials.

        True for MySQL and PostgreSQL. False for the in-memory backend, whose
        database lives in the process: it takes no host, user, or password, and
        a closed connection cannot be reopened.

        Returns
        -------
        bool
            True for server backends.
        """
        return True

    @property
    def records_foreign_keys(self) -> bool:
        """
        Whether DataJoint records and checks foreign keys itself.

        False for MySQL and PostgreSQL, which declare and enforce them. True for
        the in-memory backend, whose engine cannot serve foreign keys across
        schemas or cascading deletes: DataJoint keeps the foreign keys in a
        hidden table and checks them on insert, update, delete, and drop (see
        ``datajoint.foreign_key_catalog``).

        Returns
        -------
        bool
            False for server backends.
        """
        return False

    def validate_schema_name(self, schema_name: str) -> None:
        """
        Raise if the backend cannot hold a schema of this name.

        Parameters
        ----------
        schema_name : str
            Name of the schema to activate.

        Raises
        ------
        DataJointError
            If the name is reserved by the backend. The servers reserve none.
        """

    def adapt_insert_value(self, attr: Any, value: Any) -> Any:
        """
        Adjust a value to insert where the backend would store it differently from
        the servers, or accept a value they refuse.

        Parameters
        ----------
        attr : Attribute
            The attribute inserted into.
        value : Any
            The value, not None.

        Returns
        -------
        Any
            The value to insert. The servers take every value as given.

        Raises
        ------
        DataJointError
            If the value is refused.
        """
        return value

    @abstractmethod
    def get_cursor(self, connection: Any, as_dict: bool = False) -> Any:
        """
        Get a cursor from the database connection.

        Parameters
        ----------
        connection : Any
            Database connection object.
        as_dict : bool, optional
            If True, return cursor that yields rows as dictionaries.
            If False, return cursor that yields rows as tuples.
            Default False.

        Returns
        -------
        Any
            Database cursor object (backend-specific).
        """
        ...

    # =========================================================================
    # SQL Syntax
    # =========================================================================

    @abstractmethod
    def quote_identifier(self, name: str) -> str:
        """
        Quote an identifier (table/column name) for this backend.

        Parameters
        ----------
        name : str
            Identifier to quote.

        Returns
        -------
        str
            Quoted identifier (e.g., `name` for MySQL, "name" for PostgreSQL).
        """
        ...

    @abstractmethod
    def split_full_table_name(self, full_table_name: str) -> tuple[str, str]:
        """
        Split a fully-qualified table name into schema and table components.

        Inverse of quoting: strips backend-specific identifier quotes
        and splits into (schema, table).

        Parameters
        ----------
        full_table_name : str
            Quoted full table name (e.g., ```\\`schema\\`.\\`table\\` ``` or
            ``"schema"."table"``).

        Returns
        -------
        tuple[str, str]
            (schema_name, table_name) with quotes stripped.
        """
        ...

    @abstractmethod
    def quote_string(self, value: str) -> str:
        """
        Quote a string literal for this backend.

        Parameters
        ----------
        value : str
            String value to quote.

        Returns
        -------
        str
            Quoted string literal with proper escaping.
        """
        ...

    def quote_comment(self, comment: str) -> str:
        """
        Quote a table or column comment as a string literal for this backend.

        The comment is stored exactly as given: quotes and backslashes in it are
        part of the comment and cannot end the literal. A percent sign is
        doubled, because ``Connection.query`` always formats the statement with
        its arguments. One exception: on MySQL with NO_BACKSLASH_ESCAPES set,
        each backslash is stored doubled (see ``MySQLAdapter.quote_comment``).

        Parameters
        ----------
        comment : str
            Comment text as declared, including any ``:type:`` marker.

        Returns
        -------
        str
            Quoted string literal.
        """
        return self.quote_string(comment).replace("%", "%%")

    @abstractmethod
    def get_master_table_name(self, part_table: str) -> str | None:
        """
        Extract master table name from a part table name.

        Parameters
        ----------
        part_table : str
            Full table name (e.g., `schema`.`master__part` for MySQL,
            "schema"."master__part" for PostgreSQL).

        Returns
        -------
        str or None
            Master table name if part_table is a part table, None otherwise.
        """
        ...

    @property
    @abstractmethod
    def parameter_placeholder(self) -> str:
        """
        Parameter placeholder style for this backend.

        Returns
        -------
        str
            Placeholder string (e.g., '%s' for MySQL/psycopg2, '?' for SQLite).
        """
        ...

    def make_full_table_name(self, database: str, table_name: str) -> str:
        """
        Construct a fully-qualified table name for this backend.

        Default implementation produces a two-part name (``schema.table``).
        Backends that require additional namespace levels can override.

        Parameters
        ----------
        database : str
            Schema/database name.
        table_name : str
            Table name (including tier prefix).

        Returns
        -------
        str
            Fully-qualified, quoted table name.
        """
        return f"{self.quote_identifier(database)}.{self.quote_identifier(table_name)}"

    @property
    def max_table_name_length(self) -> int:
        """
        Maximum length of a table name for this backend.

        Returns
        -------
        int
            Maximum allowed characters in a table identifier.
        """
        return 64  # safe default (MySQL limit)

    # =========================================================================
    # Type Mapping
    # =========================================================================

    @abstractmethod
    def core_type_to_sql(self, core_type: str) -> str:
        """
        Convert a DataJoint core type to backend SQL type.

        Parameters
        ----------
        core_type : str
            DataJoint core type (e.g., 'int64', 'float32', 'uuid').

        Returns
        -------
        str
            Backend SQL type (e.g., 'bigint', 'float', 'binary(16)').

        Raises
        ------
        ValueError
            If core_type is not a valid DataJoint core type.
        """
        ...

    @abstractmethod
    def sql_type_to_core(self, sql_type: str) -> str | None:
        """
        Convert a backend SQL type to DataJoint core type (if mappable).

        Parameters
        ----------
        sql_type : str
            Backend SQL type.

        Returns
        -------
        str or None
            DataJoint core type if mappable, None otherwise.
        """
        ...

    # =========================================================================
    # DDL Generation
    # =========================================================================

    @abstractmethod
    def create_schema_sql(self, schema_name: str) -> str:
        """
        Generate CREATE SCHEMA/DATABASE statement.

        Parameters
        ----------
        schema_name : str
            Name of schema/database to create.

        Returns
        -------
        str
            CREATE SCHEMA/DATABASE SQL statement.
        """
        ...

    @abstractmethod
    def drop_schema_sql(self, schema_name: str, if_exists: bool = True) -> str:
        """
        Generate DROP SCHEMA/DATABASE statement.

        Parameters
        ----------
        schema_name : str
            Name of schema/database to drop.
        if_exists : bool, optional
            Include IF EXISTS clause. Default True.

        Returns
        -------
        str
            DROP SCHEMA/DATABASE SQL statement.
        """
        ...

    @abstractmethod
    def create_table_sql(
        self,
        table_name: str,
        columns: list[dict[str, Any]],
        primary_key: list[str],
        foreign_keys: list[dict[str, Any]],
        indexes: list[dict[str, Any]],
        comment: str | None = None,
    ) -> str:
        """
        Generate CREATE TABLE statement.

        Parameters
        ----------
        table_name : str
            Name of table to create.
        columns : list[dict]
            Column definitions with keys: name, type, nullable, default, comment.
        primary_key : list[str]
            List of primary key column names.
        foreign_keys : list[dict]
            Foreign key definitions with keys: columns, ref_table, ref_columns.
        indexes : list[dict]
            Index definitions with keys: columns, unique.
        comment : str, optional
            Table comment.

        Returns
        -------
        str
            CREATE TABLE SQL statement.
        """
        ...

    @abstractmethod
    def drop_table_sql(self, table_name: str, if_exists: bool = True) -> str:
        """
        Generate DROP TABLE statement.

        Parameters
        ----------
        table_name : str
            Name of table to drop.
        if_exists : bool, optional
            Include IF EXISTS clause. Default True.

        Returns
        -------
        str
            DROP TABLE SQL statement.
        """
        ...

    @abstractmethod
    def alter_table_sql(
        self,
        table_name: str,
        add_columns: list[dict[str, Any]] | None = None,
        drop_columns: list[str] | None = None,
        modify_columns: list[dict[str, Any]] | None = None,
    ) -> str:
        """
        Generate ALTER TABLE statement.

        Parameters
        ----------
        table_name : str
            Name of table to alter.
        add_columns : list[dict], optional
            Columns to add with keys: name, type, nullable, default, comment.
        drop_columns : list[str], optional
            Column names to drop.
        modify_columns : list[dict], optional
            Columns to modify with keys: name, type, nullable, default, comment.

        Returns
        -------
        str
            ALTER TABLE SQL statement.
        """
        ...

    @abstractmethod
    def alter_table_ddl(
        self,
        full_table_name: str,
        drop: list[str],
        changes: list[dict[str, Any]],
        table_comment: str | None = None,
    ) -> list[str]:
        """
        Generate the statements that apply ``Table.alter()`` changes.

        Parameters
        ----------
        full_table_name : str
            Quoted name of the table.
        drop : list[str]
            Names of the attributes to drop.
        changes : list[dict]
            Attributes to add or change, in declaration order. Each has keys
            ``new`` and ``old`` (the parts of the column after and before the
            change, ``old`` None for an added column), ``renamed_from`` (the
            name in a rename marker, or None) and ``after`` (the attribute to
            place it after, or None). The parts are dicts with keys ``name``,
            ``type``, ``nullable``, ``default`` (an SQL expression or None),
            ``comment`` and ``sql`` (the compiled column declaration).
        table_comment : str, optional
            The new table comment, or None when it is unchanged.

        Returns
        -------
        list[str]
            Statements to run in order; empty when there is nothing to change.

        Raises
        ------
        DataJointError
            If the backend cannot convert an attribute to its new type.
        """
        ...

    def add_column_clause(self, column_sql: str) -> str:
        """
        The ALTER TABLE clause that adds a column.

        Parameters
        ----------
        column_sql : str
            The compiled column declaration (``format_column_definition``).

        Returns
        -------
        str
            ``ADD COLUMN`` followed by the declaration.
        """
        return f"ADD COLUMN {column_sql}"

    @abstractmethod
    def add_comment_sql(
        self,
        object_type: str,
        object_name: str,
        comment: str,
    ) -> str | None:
        """
        Generate comment statement (may be None if embedded in CREATE).

        Parameters
        ----------
        object_type : str
            Type of object ('table', 'column').
        object_name : str
            Fully qualified object name.
        comment : str
            Comment text.

        Returns
        -------
        str or None
            COMMENT statement, or None if comments are inline in CREATE.
        """
        ...

    # =========================================================================
    # DML Generation
    # =========================================================================

    @abstractmethod
    def insert_sql(
        self,
        table_name: str,
        columns: list[str],
        on_duplicate: str | None = None,
    ) -> str:
        """
        Generate INSERT statement.

        Parameters
        ----------
        table_name : str
            Name of table to insert into.
        columns : list[str]
            Column names to insert.
        on_duplicate : str, optional
            Duplicate handling: 'ignore', 'update', or None.

        Returns
        -------
        str
            INSERT SQL statement with parameter placeholders.
        """
        ...

    @abstractmethod
    def update_sql(
        self,
        table_name: str,
        set_columns: list[str],
        where_columns: list[str],
    ) -> str:
        """
        Generate UPDATE statement.

        Parameters
        ----------
        table_name : str
            Name of table to update.
        set_columns : list[str]
            Column names to set.
        where_columns : list[str]
            Column names for WHERE clause.

        Returns
        -------
        str
            UPDATE SQL statement with parameter placeholders.
        """
        ...

    @abstractmethod
    def delete_sql(self, table_name: str) -> str:
        """
        Generate DELETE statement (WHERE clause added separately).

        Parameters
        ----------
        table_name : str
            Name of table to delete from.

        Returns
        -------
        str
            DELETE SQL statement without WHERE clause.
        """
        ...

    @abstractmethod
    def upsert_on_duplicate_sql(
        self,
        table_name: str,
        columns: list[str],
        primary_key: list[str],
        num_rows: int,
    ) -> str:
        """
        Generate INSERT ... ON DUPLICATE KEY UPDATE (MySQL) or
        INSERT ... ON CONFLICT ... DO UPDATE (PostgreSQL) statement.

        Parameters
        ----------
        table_name : str
            Fully qualified table name (with quotes).
        columns : list[str]
            Column names to insert (unquoted).
        primary_key : list[str]
            Primary key column names (unquoted) for conflict detection.
        num_rows : int
            Number of rows to insert (for generating placeholders).

        Returns
        -------
        str
            Upsert SQL statement with placeholders.

        Examples
        --------
        MySQL:
            INSERT INTO `table` (a, b, c) VALUES (%s, %s, %s), (%s, %s, %s)
            ON DUPLICATE KEY UPDATE a = VALUES(a), b = VALUES(b), c = VALUES(c)

        PostgreSQL:
            INSERT INTO "table" (a, b, c) VALUES (%s, %s, %s), (%s, %s, %s)
            ON CONFLICT (a) DO UPDATE SET b = EXCLUDED.b, c = EXCLUDED.c
        """
        ...

    @abstractmethod
    def skip_duplicates_clause(
        self,
        full_table_name: str,
        primary_key: list[str],
    ) -> str:
        """
        Generate clause to skip duplicate key insertions.

        For MySQL: ON DUPLICATE KEY UPDATE pk=table.pk (no-op update)
        For PostgreSQL: ON CONFLICT (pk_cols) DO NOTHING

        Parameters
        ----------
        full_table_name : str
            Fully qualified table name (with quotes).
        primary_key : list[str]
            Primary key column names (unquoted).

        Returns
        -------
        str
            SQL clause to append to INSERT statement.
        """
        ...

    @property
    def supports_inline_indexes(self) -> bool:
        """
        Whether this backend supports inline INDEX in CREATE TABLE.

        MySQL supports inline index definitions in CREATE TABLE.
        PostgreSQL requires separate CREATE INDEX statements.

        Returns
        -------
        bool
            True for MySQL, False for PostgreSQL.
        """
        return True  # Default for MySQL, override in PostgreSQL

    def get_pending_enum_ddl(self, schema_name: str) -> list[str]:
        """
        DDL for backend types that must exist before the columns using them,
        clearing the pending list as it reads.

        Backends that spell column types inline (MySQL) have none. PostgreSQL
        overrides this to emit CREATE TYPE for enums registered while parsing,
        and DuckDB to emit CREATE SEQUENCE for ``auto_increment`` columns: the
        name is historical, and the hook covers any object a column needs.

        Parameters
        ----------
        schema_name : str
            Schema used to qualify the type names.

        Returns
        -------
        list[str]
            Empty for MySQL; CREATE TYPE statements for PostgreSQL.
        """
        return []

    @property
    def supports_column_position(self) -> bool:
        """
        Whether ALTER TABLE can place a column at a position (``AFTER x``).

        MySQL supports it. PostgreSQL has no such clause and always appends,
        so the position is dropped rather than emitted.

        Returns
        -------
        bool
            True for MySQL, False for PostgreSQL.
        """
        return True  # Default for MySQL, override in PostgreSQL

    #: Whether ``Table.alter()`` can change a declared table. The in-memory
    #: backend refuses it: its schemas are revised by declaring them again.
    supports_alter = True

    @property
    def supports_transactional_ddl(self) -> bool:
        """
        Whether DDL statements can run inside a transaction and roll back.

        MySQL commits implicitly before and after each DDL statement.
        PostgreSQL runs DDL inside transactions, so a change made of several
        statements can be applied completely or not at all.

        Returns
        -------
        bool
            False for MySQL, True for PostgreSQL.
        """
        return False  # Default for MySQL, override in PostgreSQL

    @property
    def auto_indexes_foreign_keys(self) -> bool:
        """
        Whether this backend implicitly indexes a foreign key's referencing
        (child) columns as part of enforcing the constraint.

        MySQL/InnoDB does; PostgreSQL does not (and offers no server setting to
        make it), so DataJoint must emit an explicit index on that backend.

        Returns
        -------
        bool
            True for MySQL, False for PostgreSQL.
        """
        return True  # Default for MySQL, override in PostgreSQL

    def create_index_ddl(
        self,
        full_table_name: str,
        columns: list[str],
        unique: bool = False,
        index_name: str | None = None,
    ) -> str:
        """
        Generate CREATE INDEX statement.

        Parameters
        ----------
        full_table_name : str
            Fully qualified table name (with quotes).
        columns : list[str]
            Column names to index (unquoted), or parenthesized expressions
            such as a JSON path, which are emitted as they are.
        unique : bool, optional
            If True, create a unique index.
        index_name : str, optional
            Custom index name. If None, auto-generate from table/columns.

        Returns
        -------
        str
            CREATE INDEX SQL statement.
        """
        quoted_cols = ", ".join(col if col.startswith("(") else self.quote_identifier(col) for col in columns)
        # Generate index name from table and columns if not provided
        if index_name is None:
            # Extract table name from full_table_name for index naming
            _, table_part = self.split_full_table_name(full_table_name)
            if any(col.startswith("(") for col in columns):
                # Expressions are not valid in an identifier: keep the word
                # characters and add a hash so distinct expressions get distinct names.
                # Cut before adding the hash, so it survives the 63-character limit.
                digest = hashlib.md5("_".join(columns).encode()).hexdigest()[:8]
                col_part = re.sub(r"\W+", "_", "_".join(columns)[:30]).strip("_")
                index_name = f"idx_{table_part}_{col_part}"[:54] + "_" + digest
            else:
                index_name = self._column_index_name(table_part, columns)
        unique_clause = "UNIQUE " if unique else ""
        return f"CREATE {unique_clause}INDEX {self.quote_identifier(index_name)} ON {full_table_name} ({quoted_cols})"

    @staticmethod
    def _column_index_name(table_name: str, columns: list[str]) -> str:
        """
        Name an index on plain columns.

        The name is ``idx_<table>_<columns>`` when it fits in 63 characters,
        PostgreSQL's limit. A longer name is cut to 54 characters and ends in
        ``_`` and a hash of the table name and the full column list. Cutting
        alone gave two indexes the same name when their column lists differed
        only after the cut (#1825).

        Names used to keep only the first 30 characters of the column list,
        which also made such pairs collide. Names with at most 30 characters
        of columns that fit in 63 are as before.

        The name is not guaranteed unique within the schema. Joining names
        with ``_`` can make different indexes read the same: ``(a, b_c)`` and
        ``(a_b, c)`` on one table, or ``c`` on table ``a_b`` and ``(b, c)`` on
        table ``a``. Such a pair still fails on PostgreSQL. Names that fit are
        left without a hash so that existing names do not change.
        """
        index_name = f"idx_{table_name}_{'_'.join(columns)}"
        if len(index_name) <= 63:
            return index_name
        digest = hashlib.md5(f"{table_name}.{','.join(columns)}".encode()).hexdigest()[:8]
        return index_name[:54] + "_" + digest

    # =========================================================================
    # Introspection
    # =========================================================================

    @abstractmethod
    def list_schemas_sql(self) -> str:
        """
        Generate query to list all schemas/databases.

        Returns
        -------
        str
            SQL query to list schemas.
        """
        ...

    @abstractmethod
    def schema_exists_sql(self, schema_name: str) -> str:
        """
        Generate query to check if a schema exists.

        Parameters
        ----------
        schema_name : str
            Name of schema to check.

        Returns
        -------
        str
            SQL query that returns a row if the schema exists.
        """
        ...

    @abstractmethod
    def list_tables_sql(self, schema_name: str, pattern: str | None = None) -> str:
        """
        Generate query to list tables in a schema.

        Parameters
        ----------
        schema_name : str
            Name of schema to list tables from.
        pattern : str, optional
            LIKE pattern to filter table names. Use %% for % in SQL.

        Returns
        -------
        str
            SQL query to list tables.
        """
        ...

    @abstractmethod
    def get_table_info_sql(self, schema_name: str, table_name: str) -> str:
        """
        Generate query to get table metadata (comment, engine, etc.).

        Parameters
        ----------
        schema_name : str
            Schema name.
        table_name : str
            Table name.

        Returns
        -------
        str
            SQL query to get table info.
        """
        ...

    @abstractmethod
    def get_columns_sql(self, schema_name: str, table_name: str) -> str:
        """
        Generate query to get column definitions.

        Parameters
        ----------
        schema_name : str
            Schema name.
        table_name : str
            Table name.

        Returns
        -------
        str
            SQL query to get column definitions.
        """
        ...

    @abstractmethod
    def get_primary_key_sql(self, schema_name: str, table_name: str) -> str:
        """
        Generate query to get primary key columns.

        Parameters
        ----------
        schema_name : str
            Schema name.
        table_name : str
            Table name.

        Returns
        -------
        str
            SQL query to get primary key columns.
        """
        ...

    @abstractmethod
    def get_foreign_keys_sql(self, schema_name: str, table_name: str) -> str:
        """
        Generate query to get foreign key constraints.

        Parameters
        ----------
        schema_name : str
            Schema name.
        table_name : str
            Table name.

        Returns
        -------
        str
            SQL query to get foreign key constraints.
        """
        ...

    @abstractmethod
    def load_primary_keys_sql(self, schemas_list: str, like_pattern: str) -> str:
        """
        Generate query to load primary key columns for all tables across schemas.

        Used by the dependency graph to build the schema graph.

        Parameters
        ----------
        schemas_list : str
            Comma-separated, quoted schema names for an IN clause.
        like_pattern : str
            SQL LIKE pattern to exclude (e.g., "'~%%'" for internal tables).

        Returns
        -------
        str
            SQL query returning rows with columns:
            - tab: fully qualified table name (quoted)
            - column_name: primary key column name
        """
        ...

    def load_nullable_columns_sql(self, schemas_list: str, like_pattern: str) -> str:
        """
        Generate query to load the nullable columns of all tables across schemas.

        Used by the dependency graph to tell nullable foreign keys from required ones.

        Parameters
        ----------
        schemas_list : str
            Comma-separated, quoted schema names for an IN clause.
        like_pattern : str
            SQL LIKE pattern to exclude (e.g., "'~%%'" for internal tables).

        Returns
        -------
        str
            SQL query returning rows with columns:
            - tab: fully qualified table name (quoted)
            - column_name: nullable column name
        """
        q = self.quote_identifier("x")[0]
        return (
            f"SELECT concat('{q}', table_schema, '{q}.{q}', table_name, '{q}') as tab, column_name "
            f"FROM information_schema.columns "
            f"WHERE table_name NOT LIKE {like_pattern} "
            f"AND table_schema in ({schemas_list}) "
            f"AND is_nullable = 'YES'"
        )

    @abstractmethod
    def load_foreign_keys_sql(self, schemas_list: str, like_pattern: str) -> str:
        """
        Generate query to load foreign key relationships across schemas.

        Used by the dependency graph to build the schema graph.

        Parameters
        ----------
        schemas_list : str
            Comma-separated, quoted schema names for an IN clause.
        like_pattern : str
            SQL LIKE pattern to exclude (e.g., "'~%%'" for internal tables).

        Returns
        -------
        str
            SQL query returning rows (as dicts) with columns:
            - constraint_name: FK constraint name
            - referencing_table: fully qualified child table name (quoted)
            - referenced_table: fully qualified parent table name (quoted)
            - column_name: FK column in child table
            - referenced_column_name: referenced column in parent table
        """
        ...

    def find_downstream_schemas_sql(self, schemas_list: str) -> str:
        """
        Generate query to find schemas with FK references to the given schemas.

        Used to discover unloaded schemas that depend on loaded ones.

        Parameters
        ----------
        schemas_list : str
            Comma-separated, quoted schema names for an IN clause.

        Returns
        -------
        str
            SQL query returning rows with a single column ``schema_name``
            containing distinct schema names that reference the given schemas.
        """
        raise NotImplementedError
        ...

    def find_upstream_schemas_sql(self, schemas_list: str) -> str:
        """
        Generate query to find schemas that the given schemas reference via FK.

        Used to discover unloaded schemas that the loaded ones depend on
        (the upstream / ancestor direction). Symmetric to
        :meth:`find_downstream_schemas_sql`.

        Parameters
        ----------
        schemas_list : str
            Comma-separated, quoted schema names for an IN clause.

        Returns
        -------
        str
            SQL query returning rows with a single column ``schema_name``
            containing distinct schema names that are referenced by the
            given schemas.
        """
        raise NotImplementedError
        ...

    @abstractmethod
    def get_constraint_info_sql(self, constraint_name: str, schema_name: str, table_name: str) -> str:
        """
        Generate query to get foreign key constraint details from information_schema.

        Used during cascade delete to determine FK columns when error message
        doesn't provide full details.

        Parameters
        ----------
        constraint_name : str
            Name of the foreign key constraint.
        schema_name : str
            Schema/database name of the child table.
        table_name : str
            Name of the child table.

        Returns
        -------
        str
            SQL query that returns rows with columns:
            - fk_attrs: foreign key column name in child table
            - parent: parent table name (quoted, with schema)
            - pk_attrs: referenced column name in parent table
        """
        ...

    @abstractmethod
    def parse_foreign_key_error(self, error_message: str) -> dict[str, str | list[str] | None] | None:
        """
        Parse a foreign key violation error message to extract constraint details.

        Used during cascade delete to identify which child table is preventing
        deletion and what columns are involved.

        Parameters
        ----------
        error_message : str
            The error message from a foreign key constraint violation.

        Returns
        -------
        dict or None
            Dictionary with keys if successfully parsed:
            - child: child table name (quoted with schema if available)
            - name: constraint name (quoted)
            - fk_attrs: list of foreign key column names (may be None if not in message)
            - parent: parent table name (quoted, may be None if not in message)
            - pk_attrs: list of parent key column names (may be None if not in message)

            Returns None if error message doesn't match FK violation pattern.

        Examples
        --------
        MySQL error:
            "Cannot delete or update a parent row: a foreign key constraint fails
            (`schema`.`child`, CONSTRAINT `fk_name` FOREIGN KEY (`child_col`)
            REFERENCES `parent` (`parent_col`))"

        PostgreSQL error:
            "update or delete on table \"parent\" violates foreign key constraint
            \"child_parent_id_fkey\" on table \"child\"
            DETAIL:  Key (parent_id)=(1) is still referenced from table \"child\"."
        """
        ...

    @abstractmethod
    def get_indexes_sql(self, schema_name: str, table_name: str) -> str:
        """
        Generate query to get index definitions.

        Parameters
        ----------
        schema_name : str
            Schema name.
        table_name : str
            Table name.

        Returns
        -------
        str
            SQL query that returns one row per column of each secondary index
            (the primary key left out), with the columns ``index_name``,
            ``column_name`` (NULL for an expression), ``non_unique`` (0 or 1)
            and ``seq_in_index`` (1-based). ``Heading`` reads these names.
        """
        ...

    @abstractmethod
    def parse_column_info(self, row: dict[str, Any]) -> dict[str, Any]:
        """
        Parse a column info row into standardized format.

        Parameters
        ----------
        row : dict
            Raw column info row from database introspection query.

        Returns
        -------
        dict
            Standardized column info with keys: name, type, nullable,
            default, comment, etc.
        """
        ...

    # =========================================================================
    # Transactions
    # =========================================================================

    @abstractmethod
    def start_transaction_sql(self, isolation_level: str | None = None) -> str:
        """
        Generate START TRANSACTION statement.

        Parameters
        ----------
        isolation_level : str, optional
            Transaction isolation level.

        Returns
        -------
        str
            START TRANSACTION SQL statement.
        """
        ...

    @abstractmethod
    def commit_sql(self) -> str:
        """
        Generate COMMIT statement.

        Returns
        -------
        str
            COMMIT SQL statement.
        """
        ...

    @abstractmethod
    def rollback_sql(self) -> str:
        """
        Generate ROLLBACK statement.

        Returns
        -------
        str
            ROLLBACK SQL statement.
        """
        ...

    # =========================================================================
    # Key lists
    # =========================================================================

    def exact_key_column(self, column: str, sql_type: str) -> str:
        """
        The expression that reads a key column so that its value compares equal when sent back.

        A delete reads keys into client memory and sends them back as query
        parameters. A single-precision float is read as double precision: the
        server prints it with the fewest digits of its own precision, which read
        back as a double would not equal the stored value.

        Parameters
        ----------
        column : str
            The quoted column name.
        sql_type : str
            The column's database type.
        """
        if _SINGLE_PRECISION.match(sql_type):
            return f"CAST({column} AS {self.double_precision_cast})"
        return column

    @property
    def double_precision_cast(self) -> str:
        """The type name that casts to a double-precision float."""
        return "double precision"

    def count_distinct_sql(self, table: str, columns: str, where: str) -> str:
        """
        Count the distinct values of ``columns`` among the rows of ``table`` that ``where`` selects.

        Parameters
        ----------
        table : str
            The full table name.
        columns : str
            Comma-separated, quoted column names.
        where : str
            A WHERE clause, or an empty string for all rows.
        """
        return f"SELECT COUNT(*) FROM (SELECT DISTINCT {columns} FROM {table}{where}) AS _distinct"

    # =========================================================================
    # Functions and Expressions
    # =========================================================================

    @abstractmethod
    def current_timestamp_expr(self, precision: int | None = None) -> str:
        """
        Expression for current timestamp.

        Parameters
        ----------
        precision : int, optional
            Fractional seconds precision (0-6).

        Returns
        -------
        str
            SQL expression for current timestamp.
        """
        ...

    @abstractmethod
    def statement_timestamp_expr(self, precision: int | None = None) -> str:
        """
        Expression for the time at which the current statement began.

        Unlike ``CURRENT_TIMESTAMP`` on PostgreSQL, which is the start of the
        enclosing transaction, this is the start of the statement itself, so it
        advances between statements within one transaction.

        Parameters
        ----------
        precision : int, optional
            Fractional seconds precision (0-6).

        Returns
        -------
        str
            SQL expression for the statement's start time (e.g., 'NOW(3)' for
            MySQL, 'statement_timestamp()' for PostgreSQL).
        """
        ...

    @abstractmethod
    def interval_expr(self, value: int, unit: str) -> str:
        """
        Expression for time interval.

        Parameters
        ----------
        value : int
            Interval value.
        unit : str
            Time unit ('second', 'minute', 'hour', 'day', etc.).

        Returns
        -------
        str
            SQL expression for interval (e.g., 'INTERVAL 5 SECOND' for MySQL,
            "INTERVAL '5 seconds'" for PostgreSQL).
        """
        ...

    @abstractmethod
    def current_user_expr(self) -> str:
        """
        SQL expression to get the current user.

        Returns
        -------
        str
            SQL expression for current user (e.g., 'user()' for MySQL,
            'current_user' for PostgreSQL).
        """
        ...

    @abstractmethod
    def json_path_expr(self, column: str, path: str, return_type: str | None = None) -> str:
        """
        Generate JSON path extraction expression.

        Parameters
        ----------
        column : str
            Column name containing JSON data.
        path : str
            JSON path (e.g., 'field' or 'nested.field').
        return_type : str, optional
            Type to cast the extracted value to: a MySQL ``JSON_VALUE ... RETURNING``
            spelling (``signed``, ``unsigned``, ``decimal(p,s)``, ``char(n)``,
            ``double``, ``datetime``, ...) or a PostgreSQL spelling (``int``,
            ``integer``, ``bigint``, ``numeric(p,s)``, ``varchar(n)``, ``text``,
            ``boolean``, ``timestamp``, ...). Each backend maps the name onto its
            own type (see ``parse_json_type`` for the accepted names).

        Returns
        -------
        str
            Database-specific JSON extraction SQL expression.

        Raises
        ------
        DataJointError
            If the backend has no equivalent of the type (e.g. ``uuid`` on MySQL).

        Examples
        --------
        MySQL: json_value(`column`, _utf8mb4'$.path' returning type)
        PostgreSQL: jsonb_extract_path_text("column", 'path_part1', 'path_part2')
        """
        ...

    @abstractmethod
    def json_path_equals(self, column: str, path: str, value: str) -> str:
        """
        Generate a condition comparing the JSON value at a path with a JSON literal.

        The comparison is between JSON values, not text: numbers compare
        numerically (``64`` equals ``64.0``), booleans match only JSON booleans,
        and a value of another JSON type (e.g. a string) is simply unequal.
        PostgreSQL compares numbers exactly. MySQL holds a JSON integer outside
        the range -2**63 to 2**64 - 1, and any number with a fraction or an
        exponent, as a 64-bit float, and compares the rounded values.

        Parameters
        ----------
        column : str
            Column name containing JSON data.
        path : str
            JSON path (e.g., 'field' or 'nested.field').
        value : str
            JSON literal (e.g., '64', '2.5', 'true').

        Returns
        -------
        str
            Database-specific SQL condition.

        Examples
        --------
        MySQL: json_extract(`column`, _utf8mb4'$.path') = cast('64' as json)
        PostgreSQL: jsonb_extract_path("column", 'path') = '64'::jsonb
        """
        ...

    def translate_expression(self, expr: str) -> str:
        """
        Translate SQL expression for backend compatibility.

        Converts database-specific function calls to the equivalent syntax
        for the current backend. This enables portable DataJoint code that
        uses common aggregate functions.

        Translations performed:
        - GROUP_CONCAT(col) ↔ STRING_AGG(col, ',')

        Parameters
        ----------
        expr : str
            SQL expression that may contain function calls.

        Returns
        -------
        str
            Translated expression for the current backend.

        Notes
        -----
        The base implementation returns the expression unchanged.
        Subclasses override to provide backend-specific translations.
        """
        return expr

    # =========================================================================
    # DDL Generation
    # =========================================================================

    @abstractmethod
    def format_column_definition(
        self,
        name: str,
        sql_type: str,
        nullable: bool = False,
        default: str | None = None,
        comment: str | None = None,
    ) -> str:
        """
        Format a column definition for DDL.

        Parameters
        ----------
        name : str
            Column name.
        sql_type : str
            SQL type (already backend-specific, e.g., 'bigint', 'varchar(255)').
        nullable : bool, optional
            Whether column is nullable. Default False.
        default : str | None, optional
            Default value expression (e.g., 'NULL', '"value"', 'CURRENT_TIMESTAMP').
        comment : str | None, optional
            Column comment as declared; quoted with ``quote_comment``.

        Returns
        -------
        str
            Formatted column definition (without trailing comma).

        Examples
        --------
        MySQL: `name` bigint NOT NULL COMMENT "user ID"
        PostgreSQL: "name" bigint NOT NULL
        """
        ...

    @abstractmethod
    def table_options_clause(self, comment: str | None = None) -> str:
        """
        Generate table options clause (ENGINE, etc.) for CREATE TABLE.

        Parameters
        ----------
        comment : str | None, optional
            Table-level comment as declared; quoted with ``quote_comment``.

        Returns
        -------
        str
            Table options clause (e.g., 'ENGINE=InnoDB, COMMENT "..."' for MySQL).

        Examples
        --------
        MySQL: ENGINE=InnoDB, COMMENT "experiment sessions"
        PostgreSQL: (empty string, comments handled separately)
        """
        ...

    @abstractmethod
    def table_comment_ddl(self, full_table_name: str, comment: str) -> str | None:
        """
        Generate DDL for table-level comment (if separate from CREATE TABLE).

        Parameters
        ----------
        full_table_name : str
            Fully qualified table name (quoted).
        comment : str
            Table comment as declared; quoted with ``quote_comment``.

        Returns
        -------
        str or None
            DDL statement for table comment, or None if handled inline.

        Examples
        --------
        MySQL: None (inline)
        PostgreSQL: COMMENT ON TABLE "schema"."table" IS 'comment text'
        """
        ...

    @abstractmethod
    def column_comment_ddl(self, full_table_name: str, column_name: str, comment: str) -> str | None:
        """
        Generate DDL for column-level comment (if separate from CREATE TABLE).

        Parameters
        ----------
        full_table_name : str
            Fully qualified table name (quoted).
        column_name : str
            Column name (unquoted).
        comment : str
            Column comment as declared; quoted with ``quote_comment``.

        Returns
        -------
        str or None
            DDL statement for column comment, or None if handled inline.

        Examples
        --------
        MySQL: None (inline)
        PostgreSQL: COMMENT ON COLUMN "schema"."table"."column" IS 'comment text'
        """
        ...

    @abstractmethod
    def enum_type_ddl(self, type_name: str, values: list[str]) -> str | None:
        """
        Generate DDL for enum type definition (if needed before CREATE TABLE).

        Parameters
        ----------
        type_name : str
            Enum type name.
        values : list[str]
            Enum values.

        Returns
        -------
        str or None
            DDL statement for enum type, or None if handled inline.

        Examples
        --------
        MySQL: None (inline enum('val1', 'val2'))
        PostgreSQL: CREATE TYPE "type_name" AS ENUM ('val1', 'val2')
        """
        ...

    # =========================================================================
    # Error Translation
    # =========================================================================

    @abstractmethod
    def translate_error(self, error: Exception, query: str = "") -> Exception:
        """
        Translate backend-specific error to DataJoint error.

        Parameters
        ----------
        error : Exception
            Backend-specific exception.

        Returns
        -------
        Exception
            DataJoint exception or original error if no mapping exists.
        """
        ...

    # =========================================================================
    # Native Type Validation
    # =========================================================================

    @abstractmethod
    def validate_native_type(self, type_str: str) -> bool:
        """
        Check if a native type string is valid for this backend.

        Parameters
        ----------
        type_str : str
            Native type string to validate.

        Returns
        -------
        bool
            True if valid for this backend, False otherwise.
        """
        ...
