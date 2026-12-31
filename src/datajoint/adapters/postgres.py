"""
PostgreSQL database adapter for DataJoint.

This module provides PostgreSQL-specific implementations for SQL generation,
type mapping, error translation, and connection management.
"""

from __future__ import annotations

import logging
import re
import socket
import struct
from time import monotonic
from typing import Any

try:
    import psycopg2 as client
    from psycopg2 import sql
except ImportError:
    client = None  # type: ignore
    sql = None  # type: ignore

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
    check_tls_keys,
    parse_json_type,
)

logger = logging.getLogger(__name__.split(".")[0])

# date, time, timetz, timestamp and timestamptz, with or without a precision or time zone
_DATE_OR_TIME = re.compile(r"\s*(date|time)", re.IGNORECASE)

# use_tls dict keys (PyMySQL ssl names, as for MySQL) → libpq connection parameters
_LIBPQ_TLS_KEYS = {"ca": "sslrootcert", "cert": "sslcert", "key": "sslkey", "password": "sslpassword"}


def _tls_rejected(error: Exception) -> bool:
    """
    Whether a connection attempt with sslmode=require was refused before authentication
    because of SSL: the server does not support SSL, or pg_hba.conf has no entry
    for SSL connections from this client.

    psycopg2 does not report a SQLSTATE for connection failures, so the libpq and
    server messages are matched. Authentication failures do not match.
    """
    message = str(error)
    if "server does not support SSL" in message:
        return True
    # SQLSTATE 28000 from pg_hba.conf; "SSL encryption" (PostgreSQL 14+) or "SSL on" (earlier)
    return "pg_hba.conf" in message and ("SSL encryption" in message or "SSL on" in message)


# Seconds; also the time budget of the SSLRequest check when connect_timeout is 0 (no limit)
_DEFAULT_CONNECT_TIMEOUT = 10

# SSLRequest message of the PostgreSQL protocol: length 8, request code 80877103
_SSL_REQUEST = struct.pack("!ii", 8, 80877103)


def _server_refuses_ssl(host: str, port: int | None, timeout: float) -> bool:
    """
    Ask the server whether it supports SSL, as libpq does before it connects.

    Sends an SSLRequest and reads the one-byte answer: ``N`` means the server
    does not support SSL. Unlike the error message, the answer does not depend
    on the language of the client or the server. Nothing else is sent, so no
    credentials leave the client. Any other answer, a failure to connect within
    ``timeout`` seconds, or a host that is not a single TCP host (a Unix socket
    directory or a list of hosts) gives False. With no time left
    (``timeout <= 0``), nothing is sent and the answer is False.
    """
    if not host or host.startswith("/") or "," in host or timeout <= 0:
        return False
    try:
        with socket.create_connection((host, port or 5432), timeout=timeout) as sock:
            sock.sendall(_SSL_REQUEST)
            return sock.recv(1) == b"N"
    except OSError:
        return False


def _libpq_tls_params(use_tls: dict) -> dict[str, Any]:
    """
    Map a ``use_tls`` dict to libpq SSL connection parameters.

    With ``ca``, the server certificate is verified against it: sslmode
    ``verify-full`` (certificate and host name), or ``verify-ca`` when
    ``check_hostname`` is False. Without ``ca``, sslmode is ``require``.
    """
    check_tls_keys(use_tls)
    params = {_LIBPQ_TLS_KEYS[k]: v for k, v in use_tls.items() if k in _LIBPQ_TLS_KEYS and v is not None}
    supported = set(_LIBPQ_TLS_KEYS)
    if "sslrootcert" in params:
        params["sslmode"] = "verify-full" if use_tls.get("check_hostname", True) else "verify-ca"
        supported.add("check_hostname")
    else:
        params["sslmode"] = "require"
    # Keys set to None or False request nothing; other unused keys are reported
    ignored = sorted(k for k in set(use_tls) - supported if use_tls[k] not in (None, False))
    if ignored:
        logger.warning(
            "use_tls keys ignored for PostgreSQL: %s. Supported: ca, cert, key, password, and check_hostname with ca.",
            ", ".join(ignored),
        )
    return params


# Core type mapping: DataJoint core types → PostgreSQL types
CORE_TYPE_MAP = {
    "int64": "bigint",
    "int32": "integer",
    "int16": "smallint",
    "int8": "smallint",  # PostgreSQL lacks tinyint; semantically equivalent
    "float32": "real",
    "float64": "double precision",
    "bool": "boolean",
    "uuid": "uuid",  # Native UUID support
    "bytes": "bytea",
    "json": "jsonb",  # Using jsonb for better performance
    "date": "date",
    # datetime, char, varchar, decimal, enum require parameters - handled in method
}

# Reverse mapping: PostgreSQL types → DataJoint core types (for introspection)
SQL_TO_CORE_MAP = {
    "bigint": "int64",
    "integer": "int32",
    "smallint": "int16",
    "real": "float32",
    "double precision": "float64",
    "boolean": "bool",
    "uuid": "uuid",
    "bytea": "bytes",
    "jsonb": "json",
    "json": "json",
    "date": "date",
}

# Groups of PostgreSQL types, for choosing how ALTER COLUMN ... TYPE converts
# values. Patterns are matched against the whole type, ignoring case.
TYPE_FAMILIES = {
    "numeric": r"(smallint|integer|int[248]?|bigint|real|float[48]?|double precision|numeric|decimal)(\s*\([\d\s,]*\))?",
    "boolean": r"bool(ean)?",
    "string": r"(varchar|character varying|char|character|bpchar|text)(\s*\(\d+\))?",
    "datetime": r"date|timestamp(\s*\(\d+\))?(\s+without time zone)?",
    "uuid": r"uuid",
    "bytes": r"bytea",
    "json": r"jsonb?",
    "enum": r'.*"enum_\w+"',  # schema-qualified type created for an enum attribute
}


def _type_family(sql_type: str) -> str | None:
    """Family of a PostgreSQL type in TYPE_FAMILIES, or None if it is in none."""
    return next(
        (family for family, pattern in TYPE_FAMILIES.items() if re.fullmatch(pattern, sql_type.strip(), re.I)),
        None,
    )


class PostgreSQLAdapter(DatabaseAdapter):
    """PostgreSQL database adapter implementation."""

    def __init__(self) -> None:
        """Initialize PostgreSQL adapter."""
        if client is None:
            raise ImportError(
                "psycopg2 is required for PostgreSQL support. " "Install it with: pip install 'datajoint[postgres]'"
            )

    # =========================================================================
    # Connection Management
    # =========================================================================

    def connect(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        **kwargs: Any,
    ) -> Any:
        """
        Establish PostgreSQL connection.

        Parameters
        ----------
        host : str
            PostgreSQL server hostname.
        port : int
            PostgreSQL server port.
        user : str
            Username for authentication.
        password : str
            Password for authentication.
        **kwargs : Any
            Additional PostgreSQL-specific parameters:
            - dbname: Database name
            - sslmode: SSL mode ('disable', 'allow', 'prefer', 'require',
              'verify-ca', 'verify-full')
            - use_tls: bool or dict - DataJoint's SSL parameter (converted to sslmode).
              True: 'require'. False: 'disable'.
              None: 'require', then 'disable' only if the server does not support
              SSL or pg_hba.conf does not accept SSL connections from this client.
              Whether the server supports SSL is asked in the protocol, so it is
              recognized in any language; the pg_hba.conf refusal is recognized
              from its English message only. The question gets only what is left
              of connect_timeout after the first attempt, and none when that
              attempt timed out.
              dict: ``ca``, ``cert``, ``key``, ``password`` map to sslrootcert,
              sslcert, sslkey, sslpassword; sslmode is 'verify-full' with ``ca``
              ('verify-ca' if ``check_hostname`` is False), otherwise 'require'.
              Keys that apply to MySQL only are ignored with a warning; an
              unknown key raises DataJointError.
            - connect_timeout: Connection timeout in seconds (default 10)

        Returns
        -------
        psycopg2.connection
            PostgreSQL connection object.
        """
        dbname = kwargs.get("dbname", "postgres")  # Default to postgres database
        connect_timeout = kwargs.get("connect_timeout", _DEFAULT_CONNECT_TIMEOUT)

        # Handle use_tls parameter (from DataJoint Connection)
        # Convert to PostgreSQL's sslmode
        use_tls = kwargs.get("use_tls")
        tls_params = {}
        if "sslmode" in kwargs:
            # Explicit sslmode takes precedence
            sslmode = kwargs["sslmode"]
        elif use_tls is False:
            # use_tls=False → disable SSL
            sslmode = "disable"
        elif isinstance(use_tls, dict):
            # use_tls=dict → require SSL, verified when a CA is given
            tls_params = _libpq_tls_params(use_tls)
            sslmode = tls_params.pop("sslmode")
        elif use_tls is True:
            # use_tls=True → require SSL
            sslmode = "require"
        else:
            # use_tls=None (default) → require SSL, then fall back below. libpq's
            # sslmode=prefer also retries without SSL after an authentication failure.
            sslmode = "require"

        params = dict(
            host=host,
            port=port,
            user=user,
            password=password,
            dbname=dbname,
            connect_timeout=connect_timeout,
            **tls_params,
        )
        started = monotonic()
        try:
            conn = client.connect(sslmode=sslmode, **params)
        except client.OperationalError as error:
            if "sslmode" in kwargs or use_tls is not None:
                raise
            # The SSLRequest check gets only what is left of connect_timeout, so
            # it ends by connect_timeout after the first attempt started. A first
            # attempt that used it all did not reach the server: the check is
            # skipped, and a host that cannot be reached fails as fast as with
            # an explicit use_tls.
            remaining = float(connect_timeout or _DEFAULT_CONNECT_TIMEOUT) - (monotonic() - started)
            if not (_tls_rejected(error) or _server_refuses_ssl(host, port, remaining)):
                raise
            logger.debug("Connecting without SSL: %s", str(error).strip())
            conn = client.connect(sslmode="disable", **params)
        # DataJoint manages transactions explicitly via start_transaction()
        # Set autocommit=True to avoid implicit transactions
        conn.autocommit = True

        # Register numpy type adapters so numpy types can be used directly in queries
        self._register_numpy_adapters()

        return conn

    def _register_numpy_adapters(self) -> None:
        """
        Register psycopg2 adapters for numpy types.

        This allows numpy scalar types (bool_, int64, float64, etc.) to be used
        directly in queries without explicit conversion to Python native types.
        """
        try:
            import numpy as np
            from psycopg2.extensions import register_adapter, AsIs

            # Numpy bool type
            register_adapter(np.bool_, lambda x: AsIs(str(bool(x)).upper()))

            # Numpy integer types
            for np_type in (np.int8, np.int16, np.int32, np.int64, np.uint8, np.uint16, np.uint32, np.uint64):
                register_adapter(np_type, lambda x: AsIs(int(x)))

            # Numpy float types
            for np_ftype in (np.float16, np.float32, np.float64):
                register_adapter(np_ftype, lambda x: AsIs(repr(float(x))))

        except ImportError:
            pass  # numpy not available

    def close(self, connection: Any) -> None:
        """Close the PostgreSQL connection."""
        connection.close()

    def ping(self, connection: Any) -> bool:
        """
        Check if PostgreSQL connection is alive.

        Returns
        -------
        bool
            True if connection is alive.
        """
        if connection.closed:
            return False
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT 1")
            cursor.close()
            return True
        except Exception as error:
            # In a failed transaction the server answers every statement with
            # in_failed_sql_transaction (25P02), which shows the connection is alive.
            return getattr(error, "pgcode", None) == "25P02"

    def get_connection_id(self, connection: Any) -> int:
        """
        Get PostgreSQL backend process ID.

        Returns
        -------
        int
            PostgreSQL pg_backend_pid().
        """
        cursor = connection.cursor()
        cursor.execute("SELECT pg_backend_pid()")
        return cursor.fetchone()[0]

    @property
    def default_port(self) -> int:
        """PostgreSQL default port 5432."""
        return 5432

    @property
    def backend(self) -> str:
        """Backend identifier: 'postgresql'."""
        return "postgresql"

    def get_cursor(self, connection: Any, as_dict: bool = False) -> Any:
        """
        Get a cursor from PostgreSQL connection.

        Parameters
        ----------
        connection : Any
            psycopg2 connection object.
        as_dict : bool, optional
            If True, return Real DictCursor that yields rows as dictionaries.
            If False, return standard cursor that yields rows as tuples.
            Default False.

        Returns
        -------
        Any
            psycopg2 cursor object.
        """
        import psycopg2.extras

        if connection.closed:
            # psycopg2 refuses to open a cursor on a closed connection
            raise errors.LostConnectionError("The connection is closed.")
        if as_dict:
            return connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        return connection.cursor()

    # =========================================================================
    # SQL Syntax
    # =========================================================================

    def quote_identifier(self, name: str) -> str:
        """
        Quote identifier with double quotes for PostgreSQL.

        Parameters
        ----------
        name : str
            Identifier to quote.

        Returns
        -------
        str
            Double-quoted identifier: "name"
        """
        return f'"{name}"'

    @property
    def max_table_name_length(self) -> int:
        """PostgreSQL NAMEDATALEN-1 = 63."""
        return 63

    def split_full_table_name(self, full_table_name: str) -> tuple[str, str]:
        """Split ``"schema"."table"`` into ``('schema', 'table')``."""
        schema, table = full_table_name.replace('"', "").split(".")
        return schema, table

    def quote_string(self, value: str) -> str:
        """
        Quote string literal for PostgreSQL with escaping.

        Parameters
        ----------
        value : str
            String value to quote.

        Returns
        -------
        str
            Quoted and escaped string literal.
        """
        # Escape single quotes by doubling them (PostgreSQL standard)
        escaped = value.replace("'", "''")
        return f"'{escaped}'"

    def quote_comment(self, comment: str) -> str:
        """
        Quote a table or column comment as a PostgreSQL string literal.

        A comment without a backslash is quoted with ``quote_string``. A comment
        with a backslash is written as an ``E'...'`` literal with each backslash
        doubled. That form reads the same whether or not
        ``standard_conforming_strings`` is on, so the stored comment is the
        declared text under either setting. A percent sign is doubled, because
        ``Connection.query`` always formats the statement with its arguments and
        would read a lone ``%`` as a placeholder.

        Parameters
        ----------
        comment : str
            Comment text as declared.

        Returns
        -------
        str
            Quoted and escaped string literal.

        Examples
        --------
        >>> adapter.quote_comment("it's")
        "'it''s'"
        >>> adapter.quote_comment("a\\\\b")
        "E'a\\\\\\\\b'"
        """
        if "\\" not in comment:
            return self.quote_string(comment).replace("%", "%%")
        escaped = comment.replace("\\", "\\\\").replace("'", "''").replace("%", "%%")
        return f"E'{escaped}'"

    def get_master_table_name(self, part_table: str) -> str | None:
        """Extract master table name from part table (PostgreSQL double-quote format)."""
        from ..dependencies import extract_master

        return extract_master(part_table)

    @property
    def parameter_placeholder(self) -> str:
        """PostgreSQL/psycopg2 uses %s placeholders."""
        return "%s"

    # =========================================================================
    # Type Mapping
    # =========================================================================

    def core_type_to_sql(self, core_type: str) -> str:
        """
        Convert DataJoint core type to PostgreSQL type.

        Parameters
        ----------
        core_type : str
            DataJoint core type, possibly with parameters:
            - int64, float32, bool, uuid, bytes, json, date
            - datetime or datetime(n) → timestamp(n)
            - char(n), varchar(n)
            - decimal(p,s) → numeric(p,s)
            - enum('a','b','c') → requires CREATE TYPE

        Returns
        -------
        str
            PostgreSQL SQL type.

        Raises
        ------
        ValueError
            If core_type is not recognized.
        """
        # Handle simple types without parameters
        if core_type in CORE_TYPE_MAP:
            return CORE_TYPE_MAP[core_type]

        # Handle parametrized types
        if core_type.startswith("datetime"):
            # datetime or datetime(precision) → timestamp or timestamp(precision)
            if "(" in core_type:
                # Extract precision: datetime(3) → timestamp(3)
                precision = core_type[core_type.index("(") : core_type.index(")") + 1]
                return f"timestamp{precision}"
            return "timestamp"

        if core_type.startswith("char("):
            # char(n)
            return core_type

        if core_type.startswith("varchar("):
            # varchar(n)
            return core_type

        if core_type.startswith("decimal("):
            # decimal(precision, scale) → numeric(precision, scale)
            params = core_type[7:]  # Remove "decimal"
            return f"numeric{params}"

        if core_type.startswith("enum("):
            # PostgreSQL requires CREATE TYPE for enums
            # Extract enum values and generate a deterministic type name
            enum_match = re.match(r"enum\s*\((.+)\)", core_type, re.I)
            if enum_match:
                # Parse enum values: enum('M','F') -> ['M', 'F']
                values_str = enum_match.group(1)
                # Split by comma, handling quoted values
                values = [v.strip().strip("'\"") for v in values_str.split(",")]
                # Name the type from the values in declared order. PostgreSQL
                # orders enum labels by that order, so the same values in a
                # different order must not share a type. JSON keeps the
                # boundaries between values, so enum('a_b', 'c') and
                # enum('a', 'b_c') do not collide either.
                import hashlib
                import json

                value_hash = hashlib.md5(json.dumps(values, ensure_ascii=True, separators=(",", ":")).encode()).hexdigest()[:8]
                type_name = f"enum_{value_hash}"
                # Track this enum type for CREATE TYPE DDL
                if not hasattr(self, "_pending_enum_types"):
                    self._pending_enum_types = {}
                self._pending_enum_types[type_name] = values
                # Return schema-qualified type reference using placeholder
                # {database} will be replaced with actual schema name in table.py
                return '"{database}".' + self.quote_identifier(type_name)
            return "text"  # Fallback if parsing fails

        raise ValueError(f"Unknown core type: {core_type}")

    def sql_type_to_core(self, sql_type: str) -> str | None:
        """
        Convert PostgreSQL type to DataJoint core type (if mappable).

        Parameters
        ----------
        sql_type : str
            PostgreSQL SQL type.

        Returns
        -------
        str or None
            DataJoint core type if mappable, None otherwise.
        """
        # Normalize type string (lowercase, strip spaces)
        sql_type_lower = sql_type.lower().strip()

        # Direct mapping
        if sql_type_lower in SQL_TO_CORE_MAP:
            return SQL_TO_CORE_MAP[sql_type_lower]

        # Handle parametrized types
        if sql_type_lower.startswith("timestamp"):
            # timestamp(n) → datetime(n)
            if "(" in sql_type_lower:
                precision = sql_type_lower[sql_type_lower.index("(") : sql_type_lower.index(")") + 1]
                return f"datetime{precision}"
            return "datetime"

        if sql_type_lower.startswith("char("):
            return sql_type  # Keep size

        if sql_type_lower.startswith("varchar("):
            return sql_type  # Keep size

        if sql_type_lower.startswith("numeric("):
            # numeric(p,s) → decimal(p,s)
            params = sql_type_lower[7:]  # Remove "numeric"
            return f"decimal{params}"

        # Not a mappable core type
        return None

    # =========================================================================
    # DDL Generation
    # =========================================================================

    def create_schema_sql(self, schema_name: str) -> str:
        """
        Generate CREATE SCHEMA statement for PostgreSQL.

        Parameters
        ----------
        schema_name : str
            Schema name.

        Returns
        -------
        str
            CREATE SCHEMA SQL.
        """
        return f"CREATE SCHEMA {self.quote_identifier(schema_name)}"

    def drop_schema_sql(self, schema_name: str, if_exists: bool = True) -> str:
        """
        Generate DROP SCHEMA statement for PostgreSQL.

        Parameters
        ----------
        schema_name : str
            Schema name.
        if_exists : bool
            Include IF EXISTS clause.

        Returns
        -------
        str
            DROP SCHEMA SQL.
        """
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
        """
        Generate CREATE TABLE statement for PostgreSQL.

        Parameters
        ----------
        table_name : str
            Fully qualified table name (schema.table).
        columns : list[dict]
            Column defs: [{name, type, nullable, default, comment}, ...]
        primary_key : list[str]
            Primary key column names.
        foreign_keys : list[dict]
            FK defs: [{columns, ref_table, ref_columns}, ...]
        indexes : list[dict]
            Index defs: [{columns, unique}, ...]
        comment : str, optional
            Table comment (added via separate COMMENT ON statement).

        Returns
        -------
        str
            CREATE TABLE SQL statement (comments via separate COMMENT ON).
        """
        lines = []

        # Column definitions
        for col in columns:
            col_name = self.quote_identifier(col["name"])
            col_type = col["type"]
            nullable = "NULL" if col.get("nullable", False) else "NOT NULL"
            default = f" DEFAULT {col['default']}" if "default" in col else ""
            # PostgreSQL comments are via COMMENT ON, not inline
            lines.append(f"{col_name} {col_type} {nullable}{default}")

        # Primary key
        if primary_key:
            pk_cols = ", ".join(self.quote_identifier(col) for col in primary_key)
            lines.append(f"PRIMARY KEY ({pk_cols})")

        # Foreign keys
        for fk in foreign_keys:
            fk_cols = ", ".join(self.quote_identifier(col) for col in fk["columns"])
            ref_cols = ", ".join(self.quote_identifier(col) for col in fk["ref_columns"])
            lines.append(
                f"FOREIGN KEY ({fk_cols}) REFERENCES {fk['ref_table']} ({ref_cols}) " f"ON UPDATE CASCADE ON DELETE RESTRICT"
            )

        # Indexes - PostgreSQL creates indexes separately via CREATE INDEX
        # (handled by caller after table creation)

        # Assemble CREATE TABLE (no ENGINE in PostgreSQL)
        table_def = ",\n  ".join(lines)
        return f"CREATE TABLE IF NOT EXISTS {table_name} (\n  {table_def}\n)"

    def drop_table_sql(self, table_name: str, if_exists: bool = True) -> str:
        """Generate DROP TABLE statement for PostgreSQL."""
        if_exists_clause = "IF EXISTS " if if_exists else ""
        return f"DROP TABLE {if_exists_clause}{table_name} CASCADE"

    def alter_table_sql(
        self,
        table_name: str,
        add_columns: list[dict[str, Any]] | None = None,
        drop_columns: list[str] | None = None,
        modify_columns: list[dict[str, Any]] | None = None,
    ) -> str:
        """
        Generate ALTER TABLE statement for PostgreSQL.

        Parameters
        ----------
        table_name : str
            Table name.
        add_columns : list[dict], optional
            Columns to add.
        drop_columns : list[str], optional
            Column names to drop.
        modify_columns : list[dict], optional
            Columns to modify.

        Returns
        -------
        str
            ALTER TABLE SQL statement.
        """
        clauses = []

        if add_columns:
            for col in add_columns:
                col_name = self.quote_identifier(col["name"])
                col_type = col["type"]
                nullable = "NULL" if col.get("nullable", False) else "NOT NULL"
                clauses.append(f"ADD COLUMN {col_name} {col_type} {nullable}")

        if drop_columns:
            for col_name in drop_columns:
                clauses.append(f"DROP COLUMN {self.quote_identifier(col_name)}")

        if modify_columns:
            # PostgreSQL requires ALTER COLUMN ... TYPE ... for type changes
            for col in modify_columns:
                col_name = self.quote_identifier(col["name"])
                col_type = col["type"]
                nullable = col.get("nullable", False)
                clauses.append(f"ALTER COLUMN {col_name} TYPE {col_type}")
                if nullable:
                    clauses.append(f"ALTER COLUMN {col_name} DROP NOT NULL")
                else:
                    clauses.append(f"ALTER COLUMN {col_name} SET NOT NULL")

        return f"ALTER TABLE {table_name} {', '.join(clauses)}"

    def alter_table_ddl(
        self,
        full_table_name: str,
        drop: list[str],
        changes: list[dict[str, Any]],
        table_comment: str | None = None,
    ) -> list[str]:
        """
        Generate the statements that apply ``Table.alter()`` changes.

        PostgreSQL changes a column one property at a time (``ALTER COLUMN ...
        TYPE``, ``SET``/``DROP NOT NULL``, ``SET``/``DROP DEFAULT``), renames
        it in a statement of its own, and keeps comments, which carry the
        core-type marker, outside the table definition (``COMMENT ON``). The
        statements run in this order: drops, renames, then one ALTER TABLE for
        the added and changed columns, then comments. Dropping first frees a
        dropped name for a rename; renaming before the changes lets them name
        the column as it is now. Columns cannot be positioned, so ``after`` is
        ignored.

        Parameters
        ----------
        full_table_name : str
            Quoted name of the table.
        drop : list[str]
            Names of the attributes to drop.
        changes : list[dict]
            Attributes to add or change; see ``DatabaseAdapter.alter_table_ddl``.
        table_comment : str, optional
            The new table comment, or None when it is unchanged.

        Returns
        -------
        list[str]
            Statements to run in order, inside one transaction.

        Raises
        ------
        DataJointError
            If PostgreSQL cannot convert an attribute to its new type.
        """
        statements = []
        if drop:
            drops = [f"DROP COLUMN {self.quote_identifier(name)}" for name in drop]
            statements.append(f"ALTER TABLE {full_table_name}\n\t" + ",\n\t".join(drops))
        renames = {
            change["renamed_from"]: change["new"]["name"]
            for change in changes
            if change["renamed_from"] is not None and change["renamed_from"] != change["new"]["name"]
        }
        for source, name in self._order_renames(renames):
            source, name = self.quote_identifier(source), self.quote_identifier(name)
            statements.append(f"ALTER TABLE {full_table_name} RENAME COLUMN {source} TO {name}")
        clauses, comments = [], []
        for change in changes:
            new, old = change["new"], change["old"]
            if old is None:
                clauses.append(f"ADD COLUMN {new['sql']}")
            else:
                clauses.extend(self._alter_column_clauses(old, new))
            if new["comment"] != (old["comment"] if old else None):
                # An empty comment removes it
                comments.append(self.column_comment_ddl(full_table_name, new["name"], new["comment"] or ""))
        if clauses:
            statements.append(f"ALTER TABLE {full_table_name}\n\t" + ",\n\t".join(clauses))
        statements.extend(comments)
        if table_comment is not None:
            statements.append(self.table_comment_ddl(full_table_name, table_comment))
        return statements

    @staticmethod
    def _order_renames(renames: dict[str, str]) -> list[tuple[str, str]]:
        """
        Order renames so that each new name is free when its rename runs.

        PostgreSQL renames one column per statement, while MySQL applies all of
        an ALTER TABLE's renames at once. A rename whose new name another column
        still holds waits until that column has moved. Names that trade places
        form a cycle, which is broken by moving one column to a temporary name.
        A temporary name starts with ``~``, which no attribute name can hold.

        Parameters
        ----------
        renames : dict[str, str]
            ``old name -> new name`` for each renamed attribute.

        Returns
        -------
        list[tuple[str, str]]
            ``(from, to)`` pairs to rename in order.
        """
        pending = dict(renames)
        ordered: list[tuple[str, str]] = []
        while pending:
            ready = [source for source, name in pending.items() if name not in pending]
            if not ready:
                # Every remaining rename is part of a cycle: move one column aside.
                source = next(iter(pending))
                temporary = f"~rename{len(ordered)}"
                ordered.append((source, temporary))
                pending[temporary] = pending.pop(source)
                continue
            for source in ready:
                ordered.append((source, pending.pop(source)))
        return ordered

    def _alter_column_clauses(self, old: dict[str, Any], new: dict[str, Any]) -> list[str]:
        """
        ALTER COLUMN clauses that change a column from ``old`` to ``new``.

        Parameters
        ----------
        old, new : dict
            The parts of the column before and after; see ``DatabaseAdapter.alter_table_ddl``.
            The clauses name the column by its new name.

        Returns
        -------
        list[str]
            Clauses for one ALTER TABLE statement.
        """
        column = self.quote_identifier(new["name"])
        # PostgreSQL stores no default for DEFAULT NULL: it is the same as none
        old_default = None if old["default"] in (None, "NULL") else old["default"]
        new_default = None if new["default"] in (None, "NULL") else new["default"]
        retyped = old["type"] != new["type"]
        clauses = []
        if retyped:
            # A default is converted with the column, and may not convert, so it
            # is dropped and set again. Within one statement PostgreSQL drops
            # defaults before it changes types and sets defaults after.
            if old_default is not None:
                clauses.append(f"ALTER COLUMN {column} DROP DEFAULT")
            using = self._type_conversion(new["name"], old["type"], new["type"])
            clauses.append(f"ALTER COLUMN {column} TYPE {new['type']}" + ("" if using is None else f" USING {using}"))
        if old["nullable"] != new["nullable"]:
            clauses.append(f"ALTER COLUMN {column} {'DROP' if new['nullable'] else 'SET'} NOT NULL")
        if new_default is not None and (retyped or new_default != old_default):
            clauses.append(f"ALTER COLUMN {column} SET DEFAULT {new_default}")
        elif new_default is None and old_default is not None and not retyped:
            clauses.append(f"ALTER COLUMN {column} DROP DEFAULT")
        return clauses

    def _type_conversion(self, name: str, old_type: str, new_type: str) -> str | None:
        """
        The USING expression that converts a column to a new type, if one is needed.

        Without USING, PostgreSQL converts the way it does on assignment, which
        it can do between types of one family and from any type to a string
        type. Other conversions need an explicit expression: strings and enum
        labels are parsed as the new type, numbers become booleans by
        comparison with zero and booleans become 0 or 1, and values become JSON
        through ``to_jsonb``. When a conversion fails on a value, PostgreSQL
        reports it and nothing is changed.

        Parameters
        ----------
        name : str
            Column name.
        old_type, new_type : str
            PostgreSQL types before and after.

        Returns
        -------
        str or None
            The expression, or None where an assignment conversion exists or a
            type is not one this method knows (PostgreSQL then decides).

        Raises
        ------
        DataJointError
            If there is no conversion between the two types, e.g. between a date
            and a number.
        """
        old_family, new_family = _type_family(old_type), _type_family(new_type)
        column = self.quote_identifier(name)
        if new_family == "string" or (old_family == new_family and old_family != "enum"):
            return None
        if old_family is None or new_family is None:
            return None
        if "enum" in (old_family, new_family):
            return f"{column}::text::{new_type}"
        if old_family == "string" or (old_family == "json" and new_family in ("numeric", "boolean")):
            return f"{column}::{new_type}"
        if (old_family, new_family) == ("numeric", "boolean"):
            return f"{column} <> 0"
        if (old_family, new_family) == ("boolean", "numeric"):
            return f"{column}::integer"
        if new_family == "json":
            return f"to_jsonb({column})"
        raise errors.DataJointError(
            f"PostgreSQL cannot convert attribute `{name}` from {old_type} to {new_type}. "
            "Add an attribute of the new type, copy the values into it, and drop the old attribute instead."
        )

    def add_comment_sql(
        self,
        object_type: str,
        object_name: str,
        comment: str,
    ) -> str | None:
        """
        Generate COMMENT ON statement for PostgreSQL.

        Parameters
        ----------
        object_type : str
            'table' or 'column'.
        object_name : str
            Fully qualified object name.
        comment : str
            Comment text.

        Returns
        -------
        str
            COMMENT ON statement.
        """
        comment_type = object_type.upper()
        return f"COMMENT ON {comment_type} {object_name} IS {self.quote_comment(comment)}"

    # =========================================================================
    # DML Generation
    # =========================================================================

    def insert_sql(
        self,
        table_name: str,
        columns: list[str],
        on_duplicate: str | None = None,
    ) -> str:
        """
        Generate INSERT statement for PostgreSQL.

        Parameters
        ----------
        table_name : str
            Table name.
        columns : list[str]
            Column names.
        on_duplicate : str, optional
            'ignore' or 'update' (PostgreSQL uses ON CONFLICT).

        Returns
        -------
        str
            INSERT SQL with placeholders.
        """
        cols = ", ".join(self.quote_identifier(col) for col in columns)
        placeholders = ", ".join([self.parameter_placeholder] * len(columns))

        base_insert = f"INSERT INTO {table_name} ({cols}) VALUES ({placeholders})"

        if on_duplicate == "ignore":
            return f"{base_insert} ON CONFLICT DO NOTHING"
        elif on_duplicate == "update":
            # ON CONFLICT (pk_cols) DO UPDATE SET col=EXCLUDED.col
            # Caller must provide constraint name or columns
            updates = ", ".join(f"{self.quote_identifier(col)}=EXCLUDED.{self.quote_identifier(col)}" for col in columns)
            return f"{base_insert} ON CONFLICT DO UPDATE SET {updates}"
        else:
            return base_insert

    def update_sql(
        self,
        table_name: str,
        set_columns: list[str],
        where_columns: list[str],
    ) -> str:
        """Generate UPDATE statement for PostgreSQL."""
        set_clause = ", ".join(f"{self.quote_identifier(col)} = {self.parameter_placeholder}" for col in set_columns)
        where_clause = " AND ".join(f"{self.quote_identifier(col)} = {self.parameter_placeholder}" for col in where_columns)
        return f"UPDATE {table_name} SET {set_clause} WHERE {where_clause}"

    def delete_sql(self, table_name: str) -> str:
        """Generate DELETE statement for PostgreSQL (WHERE added separately)."""
        return f"DELETE FROM {table_name}"

    def upsert_on_duplicate_sql(
        self,
        table_name: str,
        columns: list[str],
        primary_key: list[str],
        num_rows: int,
    ) -> str:
        """Generate INSERT ... ON CONFLICT ... DO UPDATE statement for PostgreSQL."""
        # Build column list
        col_list = ", ".join(columns)

        # Build placeholders for VALUES
        placeholders = ", ".join(["(%s)" % ", ".join(["%s"] * len(columns))] * num_rows)

        # Build conflict target (primary key columns)
        conflict_cols = ", ".join(primary_key)

        # Build UPDATE clause (non-PK columns only)
        non_pk_columns = [col for col in columns if col not in primary_key]
        update_clauses = ", ".join(f"{col} = EXCLUDED.{col}" for col in non_pk_columns)

        return f"""
        INSERT INTO {table_name} ({col_list})
        VALUES {placeholders}
        ON CONFLICT ({conflict_cols}) DO UPDATE SET {update_clauses}
        """

    def skip_duplicates_clause(
        self,
        full_table_name: str,
        primary_key: list[str],
    ) -> str:
        """
        Generate clause to skip duplicate key insertions for PostgreSQL.

        Uses ON CONFLICT (pk_cols) DO NOTHING to skip duplicates without
        raising an error.

        Parameters
        ----------
        full_table_name : str
            Fully qualified table name (with quotes). Unused but kept for
            API compatibility with MySQL adapter.
        primary_key : list[str]
            Primary key column names (unquoted).

        Returns
        -------
        str
            PostgreSQL ON CONFLICT DO NOTHING clause.
        """
        pk_cols = ", ".join(self.quote_identifier(pk) for pk in primary_key)
        return f" ON CONFLICT ({pk_cols}) DO NOTHING"

    @property
    def supports_inline_indexes(self) -> bool:
        """
        PostgreSQL does not support inline INDEX in CREATE TABLE.

        Returns False to indicate indexes must be created separately
        with CREATE INDEX statements.
        """
        return False

    @property
    def supports_column_position(self) -> bool:
        """
        PostgreSQL has no ``AFTER`` clause in ALTER TABLE; added columns are
        always appended.
        """
        return False

    @property
    def supports_transactional_ddl(self) -> bool:
        """
        PostgreSQL runs DDL inside transactions, so the several statements of
        one alter apply together or not at all.
        """
        return True

    @property
    def auto_indexes_foreign_keys(self) -> bool:
        """
        PostgreSQL never indexes a foreign key's referencing columns
        automatically, so DataJoint emits an explicit (coverage-aware) index.
        """
        return False

    # =========================================================================
    # Introspection
    # =========================================================================

    def list_schemas_sql(self) -> str:
        """Query to list all schemas in PostgreSQL."""
        return (
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name NOT IN ('pg_catalog', 'information_schema')"
        )

    def schema_exists_sql(self, schema_name: str) -> str:
        """Query to check if a schema exists in PostgreSQL."""
        return f"SELECT schema_name FROM information_schema.schemata WHERE schema_name = {self.quote_string(schema_name)}"

    def list_tables_sql(self, schema_name: str, pattern: str | None = None) -> str:
        """Query to list tables in a schema."""
        sql = (
            f"SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema = {self.quote_string(schema_name)} "
            f"AND table_type = 'BASE TABLE'"
        )
        if pattern:
            sql += f" AND table_name LIKE '{pattern}'"
        return sql

    def get_table_info_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get table metadata including table comment."""
        schema_str = self.quote_string(schema_name)
        table_str = self.quote_string(table_name)
        regclass_expr = f"({schema_str} || '.' || {table_str})::regclass"
        return (
            f"SELECT t.*, obj_description({regclass_expr}, 'pg_class') as table_comment "
            f"FROM information_schema.tables t "
            f"WHERE t.table_schema = {schema_str} "
            f"AND t.table_name = {table_str}"
        )

    def get_columns_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get column definitions including comments."""
        # Use col_description() to retrieve column comments stored via COMMENT ON COLUMN
        # The regclass cast allows using schema.table notation to get the OID
        schema_str = self.quote_string(schema_name)
        table_str = self.quote_string(table_name)
        regclass_expr = f"({schema_str} || '.' || {table_str})::regclass"
        return (
            f"SELECT c.column_name, c.data_type, c.udt_name, c.is_nullable, c.column_default, "
            f"c.character_maximum_length, c.numeric_precision, c.numeric_scale, c.datetime_precision, "
            f"col_description({regclass_expr}, c.ordinal_position) as column_comment "
            f"FROM information_schema.columns c "
            f"WHERE c.table_schema = {schema_str} "
            f"AND c.table_name = {table_str} "
            f"ORDER BY c.ordinal_position"
        )

    # Key and constraint queries read the system catalogs (pg_constraint,
    # pg_attribute) rather than information_schema. information_schema hides
    # constraints on tables where the current user holds only SELECT, so a
    # read-only login would see no primary keys and no foreign keys. The
    # catalogs are readable by every login.

    def get_primary_key_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get primary key columns, in key order."""
        return (
            f"SELECT a.attname AS column_name "
            f"FROM pg_constraint c "
            f"JOIN pg_class cl ON c.conrelid = cl.oid "
            f"JOIN pg_namespace ns ON cl.relnamespace = ns.oid "
            f"CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS cols(conkey, ord) "
            f"JOIN pg_attribute a ON a.attrelid = cl.oid AND a.attnum = cols.conkey "
            f"WHERE c.contype = 'p' "
            f"AND ns.nspname = {self.quote_string(schema_name)} "
            f"AND cl.relname = {self.quote_string(table_name)} "
            f"ORDER BY cols.ord"
        )

    def get_foreign_keys_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get foreign key constraints."""
        return (
            f"SELECT c.conname AS constraint_name, a1.attname AS column_name, "
            f"cl2.relname AS foreign_table_name, a2.attname AS foreign_column_name "
            f"FROM pg_constraint c "
            f"JOIN pg_class cl1 ON c.conrelid = cl1.oid "
            f"JOIN pg_namespace ns1 ON cl1.relnamespace = ns1.oid "
            f"JOIN pg_class cl2 ON c.confrelid = cl2.oid "
            f"CROSS JOIN LATERAL unnest(c.conkey, c.confkey) WITH ORDINALITY AS cols(conkey, confkey, ord) "
            f"JOIN pg_attribute a1 ON a1.attrelid = cl1.oid AND a1.attnum = cols.conkey "
            f"JOIN pg_attribute a2 ON a2.attrelid = cl2.oid AND a2.attnum = cols.confkey "
            f"WHERE c.contype = 'f' "
            f"AND ns1.nspname = {self.quote_string(schema_name)} "
            f"AND cl1.relname = {self.quote_string(table_name)} "
            f"ORDER BY c.conname, cols.ord"
        )

    def load_primary_keys_sql(self, schemas_list: str, like_pattern: str) -> str:
        """Query to load all primary key columns across schemas."""
        tab_expr = "'\"' || ns.nspname || '\".\"' || cl.relname || '\"'"
        return (
            f"SELECT {tab_expr} as tab, a.attname as column_name "
            f"FROM pg_constraint c "
            f"JOIN pg_class cl ON c.conrelid = cl.oid "
            f"JOIN pg_namespace ns ON cl.relnamespace = ns.oid "
            f"CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS cols(conkey, ord) "
            f"JOIN pg_attribute a ON a.attrelid = cl.oid AND a.attnum = cols.conkey "
            f"WHERE c.contype = 'p' "
            f"AND cl.relname NOT LIKE {like_pattern} "
            f"AND ns.nspname in ({schemas_list}) "
            f"ORDER BY ns.nspname, cl.relname, cols.ord"
        )

    def load_foreign_keys_sql(self, schemas_list: str, like_pattern: str) -> str:
        """Query to load all foreign key relationships across schemas."""
        return (
            f"SELECT "
            f"c.conname as constraint_name, "
            f"'\"' || ns1.nspname || '\".\"' || cl1.relname || '\"' as referencing_table, "
            f"'\"' || ns2.nspname || '\".\"' || cl2.relname || '\"' as referenced_table, "
            f"a1.attname as column_name, "
            f"a2.attname as referenced_column_name "
            f"FROM pg_constraint c "
            f"JOIN pg_class cl1 ON c.conrelid = cl1.oid "
            f"JOIN pg_namespace ns1 ON cl1.relnamespace = ns1.oid "
            f"JOIN pg_class cl2 ON c.confrelid = cl2.oid "
            f"JOIN pg_namespace ns2 ON cl2.relnamespace = ns2.oid "
            f"CROSS JOIN LATERAL unnest(c.conkey, c.confkey) WITH ORDINALITY AS cols(conkey, confkey, ord) "
            f"JOIN pg_attribute a1 ON a1.attrelid = cl1.oid AND a1.attnum = cols.conkey "
            f"JOIN pg_attribute a2 ON a2.attrelid = cl2.oid AND a2.attnum = cols.confkey "
            f"WHERE c.contype = 'f' "
            f"AND cl1.relname NOT LIKE {like_pattern} "
            f"AND (ns2.nspname in ({schemas_list}) "
            f"OR ns1.nspname in ({schemas_list})) "
            f"ORDER BY c.conname, cols.ord"
        )

    def find_downstream_schemas_sql(self, schemas_list: str) -> str:
        """Find schemas with FK references to the given schemas."""
        return (
            f"SELECT DISTINCT ns1.nspname as schema_name "
            f"FROM pg_constraint c "
            f"JOIN pg_class cl1 ON c.conrelid = cl1.oid "
            f"JOIN pg_namespace ns1 ON cl1.relnamespace = ns1.oid "
            f"JOIN pg_class cl2 ON c.confrelid = cl2.oid "
            f"JOIN pg_namespace ns2 ON cl2.relnamespace = ns2.oid "
            f"WHERE c.contype = 'f' "
            f"AND ns2.nspname IN ({schemas_list}) "
            f"AND ns1.nspname NOT IN ({schemas_list})"
        )

    def find_upstream_schemas_sql(self, schemas_list: str) -> str:
        """Find schemas that the given schemas reference via FK."""
        return (
            f"SELECT DISTINCT ns2.nspname as schema_name "
            f"FROM pg_constraint c "
            f"JOIN pg_class cl1 ON c.conrelid = cl1.oid "
            f"JOIN pg_namespace ns1 ON cl1.relnamespace = ns1.oid "
            f"JOIN pg_class cl2 ON c.confrelid = cl2.oid "
            f"JOIN pg_namespace ns2 ON cl2.relnamespace = ns2.oid "
            f"WHERE c.contype = 'f' "
            f"AND ns1.nspname IN ({schemas_list}) "
            f"AND ns2.nspname NOT IN ({schemas_list})"
        )

    def get_constraint_info_sql(self, constraint_name: str, schema_name: str, table_name: str) -> str:
        """
        Query to get FK constraint details from information_schema.

        Returns matched pairs of (fk_column, parent_table, pk_column) for each
        column in the foreign key constraint, ordered by position.
        """
        return (
            "SELECT "
            "  kcu.column_name as fk_attrs, "
            "  '\"' || ccu.table_schema || '\".\"' || ccu.table_name || '\"' as parent, "
            "  ccu.column_name as pk_attrs "
            "FROM information_schema.key_column_usage AS kcu "
            "JOIN information_schema.referential_constraints AS rc "
            "  ON kcu.constraint_name = rc.constraint_name "
            "  AND kcu.constraint_schema = rc.constraint_schema "
            "JOIN information_schema.key_column_usage AS ccu "
            "  ON rc.unique_constraint_name = ccu.constraint_name "
            "  AND rc.unique_constraint_schema = ccu.constraint_schema "
            "  AND kcu.ordinal_position = ccu.ordinal_position "
            "WHERE kcu.constraint_name = %s "
            "  AND kcu.table_schema = %s "
            "  AND kcu.table_name = %s "
            "ORDER BY kcu.ordinal_position"
        )

    def parse_foreign_key_error(self, error_message: str) -> dict[str, str | list[str] | None] | None:
        """
        Parse PostgreSQL foreign key violation error message.

        PostgreSQL FK error format:
        'update or delete on table "X" violates foreign key constraint "Y" on table "Z"'
        Where:
        - "X" is the referenced table (being deleted/updated)
        - "Z" is the referencing table (has the FK, needs cascade delete)
        """
        import re

        pattern = re.compile(
            r'.*table "(?P<referenced_table>[^"]+)" violates foreign key constraint '
            r'"(?P<name>[^"]+)" on table "(?P<referencing_table>[^"]+)"'
        )

        match = pattern.match(error_message)
        if not match:
            return None

        result = match.groupdict()

        # The child is the referencing table (the one with the FK that needs cascade delete)
        # The parent is the referenced table (the one being deleted)
        # The error doesn't include schema, so we return unqualified names
        child = f'"{result["referencing_table"]}"'
        parent = f'"{result["referenced_table"]}"'

        return {
            "child": child,
            "name": f'"{result["name"]}"',
            "fk_attrs": None,  # Not in error message, will need constraint query
            "parent": parent,
            "pk_attrs": None,  # Not in error message, will need constraint query
        }

    def get_indexes_sql(self, schema_name: str, table_name: str) -> str:
        """
        Query to get secondary indexes, one row per key column.

        Returns the same columns as the MySQL query: ``index_name``,
        ``column_name``, ``non_unique`` and ``seq_in_index``, ordered by index
        name and column position. The primary-key index is left out.

        An expression in an index has no column in ``pg_attribute`` (its
        ``indkey`` entry is 0), so the left join gives it a NULL
        ``column_name``. Heading skips such entries, as it does for MySQL's
        functional key parts. Columns added with ``INCLUDE`` are not key
        columns and are left out.
        """
        return (
            f"SELECT ic.relname AS index_name, a.attname AS column_name, "
            f"CASE WHEN i.indisunique THEN 0 ELSE 1 END AS non_unique, "
            f"k.ord AS seq_in_index "
            f"FROM pg_index i "
            f"JOIN pg_class ic ON ic.oid = i.indexrelid "
            f"JOIN pg_class tc ON tc.oid = i.indrelid "
            f"JOIN pg_namespace ns ON ns.oid = tc.relnamespace "
            f"CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) "
            f"LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
            f"WHERE ns.nspname = {self.quote_string(schema_name)} "
            f"AND tc.relname = {self.quote_string(table_name)} "
            f"AND NOT i.indisprimary "
            f"AND k.ord <= i.indnkeyatts "
            f"ORDER BY ic.relname, k.ord"
        )

    def parse_column_info(self, row: dict[str, Any]) -> dict[str, Any]:
        """
        Parse PostgreSQL column info into standardized format.

        Parameters
        ----------
        row : dict
            Row from information_schema.columns query with col_description() join.

        Returns
        -------
        dict
            Standardized column info with keys:
            name, type, nullable, default, comment, key, extra
        """
        # For user-defined types (enums), use udt_name instead of data_type
        # PostgreSQL reports enums as "USER-DEFINED" in data_type
        data_type = row["data_type"]
        if data_type == "USER-DEFINED":
            data_type = row["udt_name"]

        # Reconstruct parametrized types that PostgreSQL splits into separate fields
        char_max_len = row.get("character_maximum_length")
        num_precision = row.get("numeric_precision")
        num_scale = row.get("numeric_scale")

        if data_type == "character" and char_max_len is not None:
            # char(n) - PostgreSQL reports as "character" with length in separate field
            data_type = f"char({char_max_len})"
        elif data_type == "character varying" and char_max_len is not None:
            # varchar(n)
            data_type = f"varchar({char_max_len})"
        elif data_type == "numeric" and num_precision is not None:
            # numeric(p,s) - reconstruct decimal type
            if num_scale is not None and num_scale > 0:
                data_type = f"decimal({num_precision},{num_scale})"
            else:
                data_type = f"decimal({num_precision})"
        elif data_type in ("time without time zone", "timestamp without time zone"):
            # time(p), timestamp(p): PostgreSQL reports the precision separately and
            # spells out the zone. Report the type as it is declared, so a heading's
            # type can be declared again, as in a jobs table's primary key.
            data_type = data_type.split()[0]
            precision = row.get("datetime_precision")
            if precision is not None and precision != 6:  # 6 is the default precision
                data_type = f"{data_type}({precision})"

        # PostgreSQL reports a literal default cast to the column type, e.g.
        # 'abc'::character varying. Report the value alone, as MySQL does, so
        # that describe() writes the default the definition declared.
        default = row["column_default"]
        literal = re.fullmatch(r"'((?:[^']|'')*)'::[\w\s\".\[\]()]+", default or "")
        if literal:
            default = literal[1].replace("''", "'")

        return {
            "name": row["column_name"],
            "type": data_type,
            "nullable": row["is_nullable"] == "YES",
            "default": default,
            "comment": row.get("column_comment"),  # Retrieved via col_description()
            "key": "",  # PostgreSQL key info retrieved separately
            "extra": "",  # PostgreSQL doesn't have auto_increment in same way
        }

    # =========================================================================
    # Transactions
    # =========================================================================

    def start_transaction_sql(self, isolation_level: str | None = None) -> str:
        """Generate BEGIN statement for PostgreSQL."""
        if isolation_level:
            return f"BEGIN ISOLATION LEVEL {isolation_level}"
        return "BEGIN"

    def commit_sql(self) -> str:
        """Generate COMMIT statement."""
        return "COMMIT"

    def rollback_sql(self) -> str:
        """Generate ROLLBACK statement."""
        return "ROLLBACK"

    # =========================================================================
    # Key lists
    # =========================================================================

    def exact_key_column(self, column: str, sql_type: str) -> str:
        """
        The expression that reads a key column so that its value compares equal when sent back.

        Besides single-precision floats (see the base class), a date or time
        column is read as text. psycopg2 reads some of their values as other
        values: ``'infinity'`` and ``'-infinity'`` as the largest and smallest
        Python datetime or date, ``'24:00:00'`` as midnight, and it cannot read a
        year before 1 or after 9999. The text form is the server's own and is
        sent back as an untyped literal, which the server reads as the column's
        type.

        Parameters
        ----------
        column : str
            The quoted column name.
        sql_type : str
            The column's database type.
        """
        if _DATE_OR_TIME.match(sql_type):
            return f"CAST({column} AS text)"
        return super().exact_key_column(column, sql_type)

    # =========================================================================
    # Functions and Expressions
    # =========================================================================

    def current_timestamp_expr(self, precision: int | None = None) -> str:
        """
        CURRENT_TIMESTAMP expression for PostgreSQL.

        Parameters
        ----------
        precision : int, optional
            Fractional seconds precision (0-6).

        Returns
        -------
        str
            CURRENT_TIMESTAMP or CURRENT_TIMESTAMP(n).
        """
        if precision is not None:
            return f"CURRENT_TIMESTAMP({precision})"
        return "CURRENT_TIMESTAMP"

    def statement_timestamp_expr(self, precision: int | None = None) -> str:
        """
        Statement start time for PostgreSQL.

        PostgreSQL's ``CURRENT_TIMESTAMP`` is the start of the transaction;
        ``statement_timestamp()`` is the start of the current statement.

        Parameters
        ----------
        precision : int, optional
            Fractional seconds precision (0-6).

        Returns
        -------
        str
            statement_timestamp(), cast to timestamptz(n) when a precision is given.
        """
        if precision is not None:
            return f"CAST(statement_timestamp() AS timestamptz({precision}))"
        return "statement_timestamp()"

    def interval_expr(self, value: int, unit: str) -> str:
        """
        INTERVAL expression for PostgreSQL.

        Parameters
        ----------
        value : int
            Interval value.
        unit : str
            Time unit (singular: 'second', 'minute', 'hour', 'day').

        Returns
        -------
        str
            INTERVAL 'n units' (e.g., "INTERVAL '5 seconds'").
        """
        # PostgreSQL uses plural unit names and quotes
        unit_plural = unit.lower() + "s" if not unit.endswith("s") else unit.lower()
        return f"INTERVAL '{value} {unit_plural}'"

    def current_user_expr(self) -> str:
        """PostgreSQL current user expression."""
        return "current_user"

    def json_path_expr(self, column: str, path: str, return_type: str | None = None) -> str:
        """
        Generate PostgreSQL jsonb_extract_path_text() expression.

        Parameters
        ----------
        column : str
            Column name containing JSON data.
        path : str
            JSON path (e.g., 'field' or 'nested.field').
        return_type : str, optional
            Type annotation to cast to (e.g., 'float', 'decimal(10,2)'). MySQL
            RETURNING spellings such as 'signed', 'double' or 'datetime' are
            mapped onto PostgreSQL types.

        Returns
        -------
        str
            PostgreSQL jsonb_extract_path_text() expression, with optional cast.

        Examples
        --------
        >>> adapter.json_path_expr('data', 'field')
        'jsonb_extract_path_text("data", \\'field\\')'
        >>> adapter.json_path_expr('data', 'nested.field')
        'jsonb_extract_path_text("data", \\'nested\\', \\'field\\')'
        >>> adapter.json_path_expr('data', 'value', 'float')
        '(jsonb_extract_path_text("data", \\'value\\'))::double precision'
        """
        quoted_col = self.quote_identifier(column)
        path_args = self._json_path_args(path)
        if not return_type:
            return f"jsonb_extract_path_text({quoted_col}, {path_args})"
        json_type = parse_json_type(return_type)
        if json_type.name in JSON_JSON_TYPES:
            # Cast the JSON value itself: the text of a JSON string is not valid JSON
            return f"(jsonb_extract_path({quoted_col}, {path_args}))::{json_type.name}"
        expr = f"(jsonb_extract_path_text({quoted_col}, {path_args}))::{self._json_cast_type(json_type)}"
        return expr + (f" collate {json_type.collate}" if json_type.collate else "")

    @staticmethod
    def _json_cast_type(json_type: JsonType) -> str:
        """Map a parsed JSON path type annotation onto a PostgreSQL type to cast to."""
        name, args = json_type.name, json_type.args
        if name in JSON_INTEGER_TYPES:
            # 64-bit, like MySQL's RETURNING SIGNED, which takes no size: a narrower type
            # would fail the whole query on a value out of its range. Display widths
            # such as int(11) are dropped.
            return "bigint"
        if name in JSON_FLOAT_TYPES:
            return "real" if json_type.single_precision else "double precision"
        if name in JSON_DECIMAL_TYPES:
            return name + args
        if name in JSON_STRING_TYPES:
            # char(n) would pad with blanks and char alone means char(1), which
            # truncates; varchar(n) and text return the string as MySQL does.
            # A MySQL character set has no PostgreSQL equivalent and is dropped.
            if args:
                return "varchar" + args
            return name if "varying" in name or name == "varchar" else "text"
        if name in JSON_BINARY_TYPES:
            return "bytea"
        if name in ("bool", "boolean", "date", "uuid"):
            return name
        if name == "bit":
            # bit alone means bit(1), which keeps only the first bit of the string
            return "bit" + args if args else "bit varying"
        # time, timetz, datetime, timestamp, timestamptz, interval
        zone = f" {json_type.zone} time zone" if json_type.zone else ""
        return {"datetime": "timestamp"}.get(name, name) + args + zone

    def _json_path_args(self, path: str) -> str:
        """Split a JSON path into quoted jsonb_extract_path() arguments."""
        # Split path by '.' for nested access, handling array notation
        path_parts = []
        for part in path.split("."):
            # Handle array access like field[0]
            if "[" in part:
                base, rest = part.split("[", 1)
                path_parts.append(base)
                # Extract array indices
                indices = rest.rstrip("]").split("][")
                path_parts.extend(indices)
            else:
                path_parts.append(part)
        return ", ".join(self.quote_string(part) for part in path_parts)

    def json_path_equals(self, column: str, path: str, value: str) -> str:
        """
        Generate a condition comparing the JSON value at a path with a JSON literal.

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
            PostgreSQL condition comparing two jsonb values.

        Examples
        --------
        >>> adapter.json_path_equals('data', 'n', '64')
        'jsonb_extract_path("data", \\'n\\') = \\'64\\'::jsonb'
        """
        quoted_col = self.quote_identifier(column)
        return f"jsonb_extract_path({quoted_col}, {self._json_path_args(path)}) = {self.quote_string(value)}::jsonb"

    def translate_expression(self, expr: str) -> str:
        """
        Translate SQL expression for PostgreSQL compatibility.

        Converts MySQL-specific functions to PostgreSQL equivalents:
        - GROUP_CONCAT(col) → STRING_AGG(col::text, ',')
        - GROUP_CONCAT(col SEPARATOR 'sep') → STRING_AGG(col::text, 'sep')

        Parameters
        ----------
        expr : str
            SQL expression that may contain function calls.

        Returns
        -------
        str
            Translated expression for PostgreSQL.
        """
        import re

        # GROUP_CONCAT(col) → STRING_AGG(col::text, ',')
        # GROUP_CONCAT(col SEPARATOR 'sep') → STRING_AGG(col::text, 'sep')
        def replace_group_concat(match):
            inner = match.group(1).strip()
            # Check for SEPARATOR clause
            sep_match = re.match(r"(.+?)\s+SEPARATOR\s+(['\"])(.+?)\2", inner, re.IGNORECASE)
            if sep_match:
                col = sep_match.group(1).strip()
                sep = sep_match.group(3)
                return f"STRING_AGG({col}::text, '{sep}')"
            else:
                return f"STRING_AGG({inner}::text, ',')"

        expr = re.sub(r"GROUP_CONCAT\s*\((.+?)\)", replace_group_concat, expr, flags=re.IGNORECASE)

        # Replace simple functions FIRST before complex patterns
        # CURDATE() → CURRENT_DATE
        expr = re.sub(r"CURDATE\s*\(\s*\)", "CURRENT_DATE", expr, flags=re.IGNORECASE)

        # NOW() → CURRENT_TIMESTAMP
        expr = re.sub(r"\bNOW\s*\(\s*\)", "CURRENT_TIMESTAMP", expr, flags=re.IGNORECASE)

        # YEAR(date) → EXTRACT(YEAR FROM date)::int
        expr = re.sub(r"\bYEAR\s*\(\s*([^)]+)\s*\)", r"EXTRACT(YEAR FROM \1)::int", expr, flags=re.IGNORECASE)

        # MONTH(date) → EXTRACT(MONTH FROM date)::int
        expr = re.sub(r"\bMONTH\s*\(\s*([^)]+)\s*\)", r"EXTRACT(MONTH FROM \1)::int", expr, flags=re.IGNORECASE)

        # DAY(date) → EXTRACT(DAY FROM date)::int
        expr = re.sub(r"\bDAY\s*\(\s*([^)]+)\s*\)", r"EXTRACT(DAY FROM \1)::int", expr, flags=re.IGNORECASE)

        # TIMESTAMPDIFF(YEAR, d1, d2) → EXTRACT(YEAR FROM AGE(d2, d1))::int
        # Use a more robust regex that handles the comma-separated arguments
        def replace_timestampdiff(match):
            unit = match.group(1).upper()
            date1 = match.group(2).strip()
            date2 = match.group(3).strip()
            if unit == "YEAR":
                return f"EXTRACT(YEAR FROM AGE({date2}, {date1}))::int"
            elif unit == "MONTH":
                return f"(EXTRACT(YEAR FROM AGE({date2}, {date1})) * 12 + EXTRACT(MONTH FROM AGE({date2}, {date1})))::int"
            elif unit == "DAY":
                return f"({date2}::date - {date1}::date)"
            else:
                return f"EXTRACT({unit} FROM AGE({date2}, {date1}))::int"

        # Match TIMESTAMPDIFF with proper argument parsing
        # The arguments are: unit, date1, date2 - we need to handle identifiers and CURRENT_DATE
        expr = re.sub(
            r"TIMESTAMPDIFF\s*\(\s*(\w+)\s*,\s*([^,]+)\s*,\s*([^)]+)\s*\)",
            replace_timestampdiff,
            expr,
            flags=re.IGNORECASE,
        )

        # SUM(expr='value') → SUM((expr='value')::int) for PostgreSQL boolean handling
        # This handles patterns like SUM(sex='F') which produce boolean in PostgreSQL
        def replace_sum_comparison(match):
            inner = match.group(1).strip()
            # Check if inner contains a comparison operator
            if re.search(r"[=<>!]", inner) and not inner.startswith("("):
                return f"SUM(({inner})::int)"
            return match.group(0)  # Return unchanged if no comparison

        expr = re.sub(r"\bSUM\s*\(\s*([^)]+)\s*\)", replace_sum_comparison, expr, flags=re.IGNORECASE)

        return expr

    # =========================================================================
    # DDL Generation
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
        Format a column definition for PostgreSQL DDL.

        Examples
        --------
        >>> adapter.format_column_definition('user_id', 'bigint', nullable=False, comment='user ID')
        '"user_id" bigint NOT NULL'
        """
        parts = [self.quote_identifier(name), sql_type]
        if default:
            parts.append(default)
        elif not nullable:
            parts.append("NOT NULL")
        # Note: PostgreSQL comments handled separately via COMMENT ON
        return " ".join(parts)

    def table_options_clause(self, comment: str | None = None) -> str:
        """
        Generate PostgreSQL table options clause (empty - no ENGINE in PostgreSQL).

        Examples
        --------
        >>> adapter.table_options_clause('test table')
        ''
        >>> adapter.table_options_clause()
        ''
        """
        return ""  # PostgreSQL uses COMMENT ON TABLE separately

    def table_comment_ddl(self, full_table_name: str, comment: str) -> str:
        """
        Generate COMMENT ON TABLE statement for PostgreSQL.

        Examples
        --------
        >>> adapter.table_comment_ddl('"schema"."table"', 'test comment')
        'COMMENT ON TABLE "schema"."table" IS \\'test comment\\''
        """
        return f"COMMENT ON TABLE {full_table_name} IS {self.quote_comment(comment)}"

    def column_comment_ddl(self, full_table_name: str, column_name: str, comment: str) -> str:
        """
        Generate COMMENT ON COLUMN statement for PostgreSQL.

        Examples
        --------
        >>> adapter.column_comment_ddl('"schema"."table"', 'column', 'test comment')
        'COMMENT ON COLUMN "schema"."table"."column" IS \\'test comment\\''
        """
        quoted_col = self.quote_identifier(column_name)
        return f"COMMENT ON COLUMN {full_table_name}.{quoted_col} IS {self.quote_comment(comment)}"

    def enum_type_ddl(self, type_name: str, values: list[str]) -> str | None:
        """
        Generate CREATE TYPE statement for PostgreSQL enum.

        Examples
        --------
        >>> adapter.enum_type_ddl('status_type', ['active', 'inactive'])
        'CREATE TYPE "status_type" AS ENUM (\\'active\\', \\'inactive\\')'
        """
        quoted_values = ", ".join(f"'{v}'" for v in values)
        return f"CREATE TYPE {self.quote_identifier(type_name)} AS ENUM ({quoted_values})"

    def replica_identity_ddl(self, full_table_name: str, mode: str) -> str:
        """
        Generate ALTER TABLE ... REPLICA IDENTITY statement.

        Controls how much of the old row PostgreSQL writes to WAL on UPDATE/DELETE.
        ``"default"`` logs only primary-key columns; ``"full"`` logs the entire row.
        Required by some CDC tools (e.g. Databricks Lakehouse Sync) that need the
        full pre-image to drive Slowly-Changing-Dimension history.

        The ALTER is metadata-only, instant, and idempotent — re-applying the same
        mode is a no-op at the storage layer.

        Examples
        --------
        >>> adapter.replica_identity_ddl('"schema"."table"', 'full')
        'ALTER TABLE "schema"."table" REPLICA IDENTITY FULL'
        >>> adapter.replica_identity_ddl('"schema"."table"', 'default')
        'ALTER TABLE "schema"."table" REPLICA IDENTITY DEFAULT'
        """
        if mode not in ("default", "full"):
            from ..errors import DataJointError

            raise DataJointError(f"Unsupported replica_identity mode: {mode!r}. Expected 'default' or 'full'.")
        return f"ALTER TABLE {full_table_name} REPLICA IDENTITY {mode.upper()}"

    def get_pending_enum_ddl(self, schema_name: str) -> list[str]:
        """
        Get DDL statements for pending enum types and clear the pending list.

        PostgreSQL requires CREATE TYPE statements before using enum types in
        column definitions. This method returns DDL for enum types accumulated
        during type conversion and clears the pending list.

        Parameters
        ----------
        schema_name : str
            Schema name to qualify enum type names.

        Returns
        -------
        list[str]
            List of CREATE TYPE statements (if any pending).
        """
        ddl_statements = []
        if hasattr(self, "_pending_enum_types") and self._pending_enum_types:
            for type_name, values in self._pending_enum_types.items():
                # Generate CREATE TYPE with schema qualification
                quoted_type = f"{self.quote_identifier(schema_name)}.{self.quote_identifier(type_name)}"
                quoted_values = ", ".join(f"'{v}'" for v in values)
                ddl_statements.append(f"CREATE TYPE {quoted_type} AS ENUM ({quoted_values})")
            self._pending_enum_types = {}
        return ddl_statements

    # =========================================================================
    # Error Translation
    # =========================================================================

    def translate_error(self, error: Exception, query: str = "") -> Exception:
        """
        Translate PostgreSQL error to DataJoint exception.

        Parameters
        ----------
        error : Exception
            PostgreSQL exception (typically psycopg2 error).
        query : str, optional
            SQL query that caused the error (for context).

        Returns
        -------
        Exception
            DataJoint exception or original error.
        """
        # The client reports a lost connection without a SQLSTATE: the server closed it
        # (OperationalError) or it is already closed on this side (InterfaceError).
        if client is not None and isinstance(error, (client.OperationalError, client.InterfaceError)) and error.pgcode is None:
            return errors.LostConnectionError(str(error))

        if not hasattr(error, "pgcode"):
            return error

        pgcode = error.pgcode

        # PostgreSQL error code mapping
        # Reference: https://www.postgresql.org/docs/current/errcodes-appendix.html
        match pgcode:
            # Integrity constraint violations
            case "23505":  # unique_violation
                return errors.DuplicateError(str(error))
            case "23503" | "23001":
                # foreign_key_violation; PostgreSQL 19 reports a row kept by an
                # ON DELETE/UPDATE RESTRICT reference as restrict_violation
                return errors.IntegrityError(str(error))
            case "23502":  # not_null_violation
                return errors.MissingAttributeError(str(error))

            # Syntax errors
            case "42601":  # syntax_error
                return errors.QuerySyntaxError(str(error), "")

            # Undefined errors
            case "42P01":  # undefined_table
                return errors.MissingTableError(str(error), "")
            case "42703":  # undefined_column
                return errors.UnknownAttributeError(str(error))

            # Connection errors
            case "08006" | "08003" | "08000":  # connection_failure
                return errors.LostConnectionError(str(error))
            case "57P01" | "57P02" | "57P05" | "25P03":
                # The server ended the session: admin_shutdown, crash_shutdown,
                # idle_session_timeout, idle_in_transaction_session_timeout
                return errors.LostConnectionError(str(error))

            # Access errors
            case "42501":  # insufficient_privilege
                return errors.AccessError("Insufficient privileges.", str(error), "")

            # All other errors pass through unchanged
            case _:
                return error

    # =========================================================================
    # Native Type Validation
    # =========================================================================

    def validate_native_type(self, type_str: str) -> bool:
        """
        Check if a native PostgreSQL type string is valid.

        Parameters
        ----------
        type_str : str
            Type string to validate.

        Returns
        -------
        bool
            True if valid PostgreSQL type.
        """
        type_lower = type_str.lower().strip()

        # PostgreSQL native types (simplified validation)
        valid_types = {
            # Integer types
            "smallint",
            "integer",
            "int",
            "bigint",
            "smallserial",
            "serial",
            "bigserial",
            # Floating point
            "real",
            "double precision",
            "numeric",
            "decimal",
            # String types
            "char",
            "varchar",
            "text",
            # Binary
            "bytea",
            # Boolean
            "boolean",
            "bool",
            # Temporal types
            "date",
            "time",
            "timetz",
            "timestamp",
            "timestamptz",
            "interval",
            # UUID
            "uuid",
            # JSON
            "json",
            "jsonb",
            # Network types
            "inet",
            "cidr",
            "macaddr",
            # Geometric types
            "point",
            "line",
            "lseg",
            "box",
            "path",
            "polygon",
            "circle",
            # Other
            "money",
            "xml",
        }

        # Extract base type (before parentheses or brackets)
        base_type = type_lower.split("(")[0].split("[")[0].strip()

        return base_type in valid_types

    # =========================================================================
    # PostgreSQL-Specific Enum Handling
    # =========================================================================

    def create_enum_type_sql(
        self,
        schema: str,
        table: str,
        column: str,
        values: list[str],
    ) -> str:
        """
        Generate CREATE TYPE statement for PostgreSQL enum.

        Parameters
        ----------
        schema : str
            Schema name.
        table : str
            Table name.
        column : str
            Column name.
        values : list[str]
            Enum values.

        Returns
        -------
        str
            CREATE TYPE ... AS ENUM statement.
        """
        type_name = f"{schema}_{table}_{column}_enum"
        quoted_values = ", ".join(self.quote_string(v) for v in values)
        return f"CREATE TYPE {self.quote_identifier(type_name)} AS ENUM ({quoted_values})"

    def drop_enum_type_sql(self, schema: str, table: str, column: str) -> str:
        """
        Generate DROP TYPE statement for PostgreSQL enum.

        Parameters
        ----------
        schema : str
            Schema name.
        table : str
            Table name.
        column : str
            Column name.

        Returns
        -------
        str
            DROP TYPE statement.
        """
        type_name = f"{schema}_{table}_{column}_enum"
        return f"DROP TYPE IF EXISTS {self.quote_identifier(type_name)} CASCADE"

    def get_table_enum_types_sql(self, schema_name: str, table_name: str) -> str:
        """
        Query to get enum types used by a table's columns.

        Parameters
        ----------
        schema_name : str
            Schema name.
        table_name : str
            Table name.

        Returns
        -------
        str
            SQL query that returns enum type names (schema-qualified).
        """
        return f"""
            SELECT DISTINCT
                n.nspname || '.' || t.typname as enum_type
            FROM pg_catalog.pg_type t
            JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
            JOIN pg_catalog.pg_attribute a ON a.atttypid = t.oid
            JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
            JOIN pg_catalog.pg_namespace cn ON cn.oid = c.relnamespace
            WHERE t.typtype = 'e'
            AND cn.nspname = {self.quote_string(schema_name)}
            AND c.relname = {self.quote_string(table_name)}
        """

    def drop_enum_types_for_table(self, schema_name: str, table_name: str) -> list[str]:
        """
        Generate DROP TYPE statements for all enum types used by a table.

        Parameters
        ----------
        schema_name : str
            Schema name.
        table_name : str
            Table name.

        Returns
        -------
        list[str]
            List of DROP TYPE IF EXISTS statements.
        """
        # Returns list of DDL statements - caller should execute query first
        # to get actual enum types, then call this with results
        return []  # Placeholder - actual implementation requires query execution

    def _quote_enum_type_name(self, enum_type_name: str) -> str:
        """Quote a ``schema.typename`` enum type name, each part separately."""
        parts = enum_type_name.split(".")
        if len(parts) == 2:
            return f"{self.quote_identifier(parts[0])}.{self.quote_identifier(parts[1])}"
        return self.quote_identifier(enum_type_name)

    def drop_enum_type_ddl(self, enum_type_name: str) -> str:
        """
        Generate DROP TYPE IF EXISTS statement for a PostgreSQL enum.

        The statement has no CASCADE: enum types are named by their values and
        shared by every column in the schema with the same values, and CASCADE
        would drop those columns too. A type still in use is not dropped.

        Parameters
        ----------
        enum_type_name : str
            Fully qualified enum type name (schema.typename).

        Returns
        -------
        str
            DROP TYPE IF EXISTS statement.
        """
        return f"DROP TYPE IF EXISTS {self._quote_enum_type_name(enum_type_name)}"

    def enum_type_in_use_sql(self, enum_type_name: str) -> str:
        """
        Query that returns a row if any table column uses a PostgreSQL enum type.

        Parameters
        ----------
        enum_type_name : str
            Fully qualified enum type name (schema.typename).

        Returns
        -------
        str
            SQL query returning at most one row.
        """
        return (
            "SELECT 1 FROM pg_catalog.pg_attribute "
            f"WHERE atttypid = {self.quote_string(self._quote_enum_type_name(enum_type_name))}::regtype "
            "AND attnum > 0 AND NOT attisdropped LIMIT 1"
        )
