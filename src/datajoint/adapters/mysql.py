"""
MySQL database adapter for DataJoint.

This module provides MySQL-specific implementations for SQL generation,
type mapping, error translation, and connection management.
"""

from __future__ import annotations

import re
import ssl
from typing import Any

from .. import errors
from .base import (
    JSON_BINARY_TYPES,
    JSON_BOOLEAN_TYPES,
    JSON_DECIMAL_TYPES,
    JSON_FLOAT_TYPES,
    JSON_INTEGER_TYPES,
    JSON_JSON_TYPES,
    JSON_PORTABLE_TYPES,
    JSON_STRING_TYPES,
    DatabaseAdapter,
    JsonType,
    check_tls_keys,
    import_driver,
    parse_json_type,
)

# The pymysql driver (the ``datajoint[mysql]`` extra), imported when the first
# MySQLAdapter is created so that ``import datajoint`` loads no database driver.
client: Any = None

# PyMySQL subclasses that enforce use_tls, defined by _define_tls_classes()
# once the driver is imported.
_CLIENT_SSL: int = 0
_TLSUnavailableError: Any = None
_TLSRequiredConnection: Any = None
_TLSPreferredConnection: Any = None

# Core type mapping: DataJoint core types → MySQL types
CORE_TYPE_MAP = {
    "int64": "bigint",
    "int32": "int",
    "int16": "smallint",
    "int8": "tinyint",
    "float32": "float",
    "float64": "double",
    "bool": "tinyint",
    "uuid": "binary(16)",
    "bytes": "longblob",
    "json": "json",
    "date": "date",
    # datetime, char, varchar, decimal, enum require parameters - handled in method
}

# Reverse mapping: MySQL types → DataJoint core types (for introspection)
SQL_TO_CORE_MAP = {
    "bigint": "int64",
    "int": "int32",
    "smallint": "int16",
    "tinyint": "int8",  # Could be bool, need context
    "float": "float32",
    "double": "float64",
    "binary(16)": "uuid",
    "longblob": "bytes",
    "json": "json",
    "date": "date",
}


def _define_tls_classes() -> None:
    """Define the PyMySQL subclasses that enforce use_tls; called after pymysql is imported."""
    global _CLIENT_SSL, _TLSUnavailableError, _TLSRequiredConnection, _TLSPreferredConnection
    if _TLSUnavailableError is not None:
        return
    import pymysql
    from pymysql.constants import CLIENT, CR

    class TLSUnavailableError(pymysql.err.OperationalError):
        """TLS is required but the server does not offer it."""

        def __init__(self):
            super().__init__(
                CR.CR_SSL_CONNECTION_ERROR,
                "TLS is required (use_tls) but the server does not support it",
            )

    class TLSRequiredConnection(pymysql.connections.Connection):
        """
        PyMySQL connection that does not authenticate without TLS.

        Depending on its version, PyMySQL continues without TLS or fails with a
        handshake error when TLS is configured and the server does not offer it.
        This check runs after the server greeting, before the credentials are sent.
        """

        tls_required = True

        # server_capabilities and _request_authentication are PyMySQL internals
        # that types-PyMySQL does not declare.
        def _request_authentication(self):
            if not self.server_capabilities & CLIENT.SSL:  # type: ignore[attr-defined]
                if self.tls_required:
                    raise TLSUnavailableError()
                # Continue without TLS: do not announce TLS in the handshake response
                self.ssl = False
                self.client_flag &= ~CLIENT.SSL
            super()._request_authentication()  # type: ignore[misc]

    class TLSPreferredConnection(TLSRequiredConnection):
        """PyMySQL connection that uses TLS when the server offers it and continues without TLS otherwise."""

        tls_required = False

    _CLIENT_SSL = CLIENT.SSL
    _TLSUnavailableError = TLSUnavailableError
    _TLSRequiredConnection = TLSRequiredConnection
    _TLSPreferredConnection = TLSPreferredConnection


def _unverified_tls_context() -> ssl.SSLContext:
    """TLS context that encrypts without verifying the server certificate."""
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context


_VERIFY_MODES = {
    "none": ssl.CERT_NONE,
    "0": ssl.CERT_NONE,
    "false": ssl.CERT_NONE,
    "no": ssl.CERT_NONE,
    "optional": ssl.CERT_OPTIONAL,
    "required": ssl.CERT_REQUIRED,
    "1": ssl.CERT_REQUIRED,
    "true": ssl.CERT_REQUIRED,
    "yes": ssl.CERT_REQUIRED,
}


def _tls_context(use_tls: dict) -> ssl.SSLContext:
    """
    Build the TLS context for a ``use_tls`` dict.

    The keys and their meaning are PyMySQL's ``ssl`` dict keys. Building the
    context here, instead of passing the dict to PyMySQL, keeps the behavior
    the same across PyMySQL versions and rejects keys and values that would
    otherwise be ignored.

    With ``ca`` or ``capath``, the server certificate is verified, and so is
    the host name unless ``check_hostname`` is False. Without them, the
    connection is encrypted but the server certificate is not verified.
    ``verify_mode`` overrides whether the certificate is verified: True,
    'required' and ``ssl.CERT_REQUIRED`` verify it (against the system's
    trusted CAs when there is no ``ca`` or ``capath``); False, 'none' and
    ``ssl.CERT_NONE`` do not. PyMySQL ignores an ``ssl.VerifyMode`` value;
    here it has the meaning of its name.

    Raises
    ------
    DataJointError
        If ``use_tls`` has an unknown key or an unknown ``verify_mode``.
    """
    check_tls_keys(use_tls)
    ca, capath = use_tls.get("ca"), use_tls.get("capath")
    has_ca = ca is not None or capath is not None
    context = ssl.create_default_context(cafile=ca, capath=capath)
    # Python 3.13 sets VERIFY_X509_STRICT by default, which rejects the
    # self-signed certificates that MySQL generates. PyMySQL clears it from
    # 1.1.2 on (https://github.com/PyMySQL/PyMySQL/pull/1198), and so does
    # DataJoint, whatever the PyMySQL version; PyMySQL 1.1.1 does not.
    context.verify_flags &= ~ssl.VERIFY_X509_STRICT
    context.check_hostname = has_ca and bool(use_tls.get("check_hostname", True))
    verify_mode = use_tls.get("verify_mode")
    if verify_mode is None:
        context.verify_mode = ssl.CERT_REQUIRED if has_ca else ssl.CERT_NONE
    elif isinstance(verify_mode, bool):
        context.verify_mode = ssl.CERT_REQUIRED if verify_mode else ssl.CERT_NONE
    elif isinstance(verify_mode, ssl.VerifyMode):
        context.verify_mode = verify_mode
    elif isinstance(verify_mode, str) and verify_mode.lower() in _VERIFY_MODES:
        context.verify_mode = _VERIFY_MODES[verify_mode.lower()]
    else:
        raise errors.DataJointError(
            f"Unknown use_tls verify_mode {verify_mode!r}. Use True, False, 'none', 'optional', or 'required'."
        )
    if use_tls.get("cert") is not None:
        context.load_cert_chain(use_tls["cert"], keyfile=use_tls.get("key"), password=use_tls.get("password"))
    if use_tls.get("cipher") is not None:
        context.set_ciphers(use_tls["cipher"])
    return context


class MySQLAdapter(DatabaseAdapter):
    """MySQL database adapter implementation."""

    def __init__(self) -> None:
        """
        Initialize MySQL adapter.

        Raises
        ------
        DataJointError
            If pymysql is not installed (``pip install "datajoint[mysql]"``).
        """
        global client
        client = import_driver("pymysql", backend="MySQL", extra="mysql")
        _define_tls_classes()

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
        Establish MySQL connection.

        Parameters
        ----------
        host : str
            MySQL server hostname.
        port : int
            MySQL server port.
        user : str
            Username for authentication.
        password : str
            Password for authentication.
        **kwargs : Any
            Additional MySQL-specific parameters:
            - ssl: TLS/SSL configuration dict (deprecated, use use_tls)
            - use_tls: bool or dict - DataJoint's SSL parameter (preferred).
              None: TLS if the server offers it, otherwise no TLS; server
              certificate not verified.
              True: TLS required, server certificate not verified.
              dict: TLS required, configured with PyMySQL ``ssl`` keys
              (``ca``, ``capath``, ``cert``, ``key``, ``password``, ``cipher``,
              ``check_hostname``, ``verify_mode``); with ``ca`` or ``capath``,
              the server certificate is verified unless ``verify_mode`` turns
              verification off. Another key raises DataJointError.
              False: TLS disabled.
            - charset: Character set (default from kwargs)

        Returns
        -------
        pymysql.Connection
            MySQL connection object.
        """
        # Handle both ssl (old) and use_tls (new) parameter names
        ssl_config = kwargs.get("use_tls", kwargs.get("ssl"))
        tls_required = ssl_config is not None
        # None, True, and {} use TLS without verifying the server certificate.
        # A dict is turned into a TLS context here rather than passed to PyMySQL,
        # which ignores keys it does not know.
        if ssl_config is None or ssl_config is True or (isinstance(ssl_config, dict) and not ssl_config):
            ssl_config = _unverified_tls_context()
        elif isinstance(ssl_config, dict):
            ssl_config = _tls_context(ssl_config)
        charset = kwargs.get("charset", "")

        # Prepare connection parameters
        conn_params = {
            "host": host,
            "port": port,
            "user": user,
            "passwd": password,
            "sql_mode": "NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO,"
            "STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION,ONLY_FULL_GROUP_BY",
            "charset": charset,
            "autocommit": True,  # DataJoint manages transactions explicitly
        }

        # Handle SSL configuration
        if ssl_config is False:
            # Explicitly disable SSL
            conn_params["ssl_disabled"] = True
            return client.connect(**conn_params)

        conn_params["ssl"] = ssl_config
        # Explicitly enable SSL by setting ssl_disabled=False
        conn_params["ssl_disabled"] = False
        if not tls_required:
            # use_tls=None: one connection, with TLS if the server offers it
            return _TLSPreferredConnection(**conn_params)

        # Require SSL, configured by the TLS context
        connection = _TLSRequiredConnection(**conn_params)
        # Checked again in case a PyMySQL version bypasses the hook above
        if not connection.server_capabilities & _CLIENT_SSL:  # PyMySQL internal
            connection.close()
            raise _TLSUnavailableError()
        return connection

    def close(self, connection: Any) -> None:
        """Close the MySQL connection."""
        connection.close()

    def ping(self, connection: Any) -> bool:
        """
        Check if MySQL connection is alive.

        Returns
        -------
        bool
            True if connection is alive.
        """
        try:
            connection.ping(reconnect=False)
            return True
        except Exception:
            return False

    def get_connection_id(self, connection: Any) -> int:
        """
        Get MySQL connection ID.

        Returns
        -------
        int
            MySQL connection_id().
        """
        cursor = connection.cursor()
        cursor.execute("SELECT connection_id()")
        return cursor.fetchone()[0]

    @property
    def default_port(self) -> int:
        """MySQL default port 3306."""
        return 3306

    @property
    def backend(self) -> str:
        """Backend identifier: 'mysql'."""
        return "mysql"

    def get_cursor(self, connection: Any, as_dict: bool = False) -> Any:
        """
        Get a cursor from MySQL connection.

        Parameters
        ----------
        connection : Any
            pymysql connection object.
        as_dict : bool, optional
            If True, return DictCursor that yields rows as dictionaries.
            If False, return standard Cursor that yields rows as tuples.
            Default False.

        Returns
        -------
        Any
            pymysql cursor object.
        """
        cursor_class = client.cursors.DictCursor if as_dict else client.cursors.Cursor
        return connection.cursor(cursor=cursor_class)

    # =========================================================================
    # SQL Syntax
    # =========================================================================

    @staticmethod
    def quote_identifier(name: str) -> str:
        """
        Quote identifier with backticks for MySQL.

        A static method: it needs no adapter instance, so no driver.

        Parameters
        ----------
        name : str
            Identifier to quote.

        Returns
        -------
        str
            Backtick-quoted identifier: `name`
        """
        return f"`{name}`"

    def split_full_table_name(self, full_table_name: str) -> tuple[str, str]:
        """Split ```\\`schema\\`.\\`table\\` ``` into ``('schema', 'table')``."""
        schema, table = full_table_name.replace("`", "").split(".")
        return schema, table

    def quote_string(self, value: str) -> str:
        """
        Quote string literal for MySQL with escaping.

        Parameters
        ----------
        value : str
            String value to quote.

        Returns
        -------
        str
            Quoted and escaped string literal.
        """
        # Use pymysql's escape_string, but double quotes so the literal stays closed even under NO_BACKSLASH_ESCAPES
        escaped = client.converters.escape_string(value).replace("\\'", "''")
        return f"'{escaped}'"

    @staticmethod
    def quote_comment(comment: str) -> str:
        """
        Quote a table or column comment as a double-quoted MySQL string literal.

        Comments are written in double quotes, as DataJoint has always written
        them. A backslash is doubled, and a double quote is doubled (``""``)
        rather than escaped with a backslash, so the comment is stored as written.
        Under NO_BACKSLASH_ESCAPES, MySQL reads a backslash literally, so a
        comment with a backslash is stored with each backslash doubled; every
        other character is still stored as written. Single quotes, which the
        ``:type:`` marker of an enum attribute contains, are left as they are.
        A percent sign is doubled, because ``Connection.query`` always formats
        the statement with its arguments and would read a lone ``%`` as a
        placeholder.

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
        >>> adapter.quote_comment('a "b" c')
        '"a ""b"" c"'
        """
        escaped = comment.replace("\\", "\\\\").replace('"', '""').replace("%", "%%")
        return f'"{escaped}"'

    def get_master_table_name(self, part_table: str) -> str | None:
        """Extract master table name from part table (MySQL backtick format)."""
        from ..dependencies import extract_master

        return extract_master(part_table)

    @property
    def parameter_placeholder(self) -> str:
        """MySQL/pymysql uses %s placeholders."""
        return "%s"

    # =========================================================================
    # Type Mapping
    # =========================================================================

    def core_type_to_sql(self, core_type: str) -> str:
        """
        Convert DataJoint core type to MySQL type.

        Parameters
        ----------
        core_type : str
            DataJoint core type, possibly with parameters:
            - int64, float32, bool, uuid, bytes, json, date
            - datetime or datetime(n)
            - char(n), varchar(n)
            - decimal(p,s)
            - enum('a','b','c')

        Returns
        -------
        str
            MySQL SQL type.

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
            # datetime or datetime(precision)
            return core_type  # MySQL supports datetime(n) directly

        if core_type.startswith("char("):
            # char(n)
            return core_type

        if core_type.startswith("varchar("):
            # varchar(n)
            return core_type

        if core_type.startswith("decimal("):
            # decimal(precision, scale)
            return core_type

        if core_type.startswith("enum("):
            # enum('value1', 'value2', ...)
            return core_type

        raise ValueError(f"Unknown core type: {core_type}")

    def sql_type_to_core(self, sql_type: str) -> str | None:
        """
        Convert MySQL type to DataJoint core type (if mappable).

        Parameters
        ----------
        sql_type : str
            MySQL SQL type.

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
        if sql_type_lower.startswith("datetime"):
            return sql_type  # Keep precision

        if sql_type_lower.startswith("char("):
            return sql_type  # Keep size

        if sql_type_lower.startswith("varchar("):
            return sql_type  # Keep size

        if sql_type_lower.startswith("decimal("):
            return sql_type  # Keep precision/scale

        if sql_type_lower.startswith("enum("):
            return sql_type  # Keep values

        # Not a mappable core type
        return None

    # =========================================================================
    # DDL Generation
    # =========================================================================

    def create_schema_sql(self, schema_name: str) -> str:
        """
        Generate CREATE DATABASE statement for MySQL.

        Parameters
        ----------
        schema_name : str
            Database name.

        Returns
        -------
        str
            CREATE DATABASE SQL.
        """
        return f"CREATE DATABASE {self.quote_identifier(schema_name)}"

    def drop_schema_sql(self, schema_name: str, if_exists: bool = True) -> str:
        """
        Generate DROP DATABASE statement for MySQL.

        Parameters
        ----------
        schema_name : str
            Database name.
        if_exists : bool
            Include IF EXISTS clause.

        Returns
        -------
        str
            DROP DATABASE SQL.
        """
        if_exists_clause = "IF EXISTS " if if_exists else ""
        return f"DROP DATABASE {if_exists_clause}{self.quote_identifier(schema_name)}"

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
        Generate CREATE TABLE statement for MySQL.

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
            Table comment.

        Returns
        -------
        str
            CREATE TABLE SQL statement.
        """
        lines = []

        # Column definitions
        for col in columns:
            col_name = self.quote_identifier(col["name"])
            col_type = col["type"]
            nullable = "NULL" if col.get("nullable", False) else "NOT NULL"
            default = f" DEFAULT {col['default']}" if "default" in col else ""
            col_comment = f" COMMENT {self.quote_comment(col['comment'])}" if "comment" in col else ""
            lines.append(f"{col_name} {col_type} {nullable}{default}{col_comment}")

        # Primary key
        if primary_key:
            pk_cols = ", ".join(self.quote_identifier(col) for col in primary_key)
            lines.append(f"PRIMARY KEY ({pk_cols})")

        # Foreign keys
        for fk in foreign_keys:
            fk_cols = ", ".join(self.quote_identifier(col) for col in fk["columns"])
            ref_cols = ", ".join(self.quote_identifier(col) for col in fk["ref_columns"])
            lines.append(
                f"FOREIGN KEY ({fk_cols}) REFERENCES {fk['ref_table']} ({ref_cols}) ON UPDATE CASCADE ON DELETE RESTRICT"
            )

        # Indexes
        for idx in indexes:
            unique = "UNIQUE " if idx.get("unique", False) else ""
            idx_cols = ", ".join(self.quote_identifier(col) for col in idx["columns"])
            lines.append(f"{unique}INDEX ({idx_cols})")

        # Assemble CREATE TABLE
        table_def = ",\n  ".join(lines)
        comment_clause = f" COMMENT={self.quote_comment(comment)}" if comment else ""
        return f"CREATE TABLE IF NOT EXISTS {table_name} (\n  {table_def}\n) ENGINE=InnoDB{comment_clause}"

    def drop_table_sql(self, table_name: str, if_exists: bool = True) -> str:
        """Generate DROP TABLE statement for MySQL."""
        if_exists_clause = "IF EXISTS " if if_exists else ""
        return f"DROP TABLE {if_exists_clause}{table_name}"

    def alter_table_sql(
        self,
        table_name: str,
        add_columns: list[dict[str, Any]] | None = None,
        drop_columns: list[str] | None = None,
        modify_columns: list[dict[str, Any]] | None = None,
    ) -> str:
        """
        Generate ALTER TABLE statement for MySQL.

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
                clauses.append(f"ADD {col_name} {col_type} {nullable}")

        if drop_columns:
            for col_name in drop_columns:
                clauses.append(f"DROP {self.quote_identifier(col_name)}")

        if modify_columns:
            for col in modify_columns:
                col_name = self.quote_identifier(col["name"])
                col_type = col["type"]
                nullable = "NULL" if col.get("nullable", False) else "NOT NULL"
                clauses.append(f"MODIFY {col_name} {col_type} {nullable}")

        return f"ALTER TABLE {table_name} {', '.join(clauses)}"

    def alter_table_ddl(
        self,
        full_table_name: str,
        drop: list[str],
        changes: list[dict[str, Any]],
        table_comment: str | None = None,
    ) -> list[str]:
        """
        Generate the ALTER TABLE statement that applies ``Table.alter()`` changes.

        MySQL makes every change in one statement: ``MODIFY`` restates a
        column's whole declaration, comment included, and ``CHANGE`` also
        renames it.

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
            One ALTER TABLE statement, or none when there is nothing to change.
        """
        clauses = [f"DROP {self.quote_identifier(name)}" for name in drop]
        for change in changes:
            if change["old"] is None:
                command = "ADD"
            elif change["renamed_from"] is None:
                command = "MODIFY"
            else:
                command = f"CHANGE {self.quote_identifier(change['renamed_from'])}"
            after = "" if change["after"] is None else f"AFTER {self.quote_identifier(change['after'])}"
            clauses.append(f"{command} {change['new']['sql']} {after}")
        if table_comment is not None:
            clauses.append(f"COMMENT={self.quote_comment(table_comment)}")
        return [f"ALTER TABLE {full_table_name}\n\t" + ",\n\t".join(clauses)] if clauses else []

    def add_comment_sql(
        self,
        object_type: str,
        object_name: str,
        comment: str,
    ) -> str | None:
        """
        MySQL embeds comments in CREATE/ALTER, not separate statements.

        Returns None since comments are inline.
        """
        return None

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
        Generate INSERT statement for MySQL.

        Parameters
        ----------
        table_name : str
            Table name.
        columns : list[str]
            Column names.
        on_duplicate : str, optional
            'ignore', 'replace', or 'update'.

        Returns
        -------
        str
            INSERT SQL with placeholders.
        """
        cols = ", ".join(self.quote_identifier(col) for col in columns)
        placeholders = ", ".join([self.parameter_placeholder] * len(columns))

        if on_duplicate == "ignore":
            return f"INSERT IGNORE INTO {table_name} ({cols}) VALUES ({placeholders})"
        elif on_duplicate == "replace":
            return f"REPLACE INTO {table_name} ({cols}) VALUES ({placeholders})"
        elif on_duplicate == "update":
            # ON DUPLICATE KEY UPDATE col=VALUES(col)
            updates = ", ".join(f"{self.quote_identifier(col)}=VALUES({self.quote_identifier(col)})" for col in columns)
            return f"INSERT INTO {table_name} ({cols}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {updates}"
        else:
            return f"INSERT INTO {table_name} ({cols}) VALUES ({placeholders})"

    def update_sql(
        self,
        table_name: str,
        set_columns: list[str],
        where_columns: list[str],
    ) -> str:
        """Generate UPDATE statement for MySQL."""
        set_clause = ", ".join(f"{self.quote_identifier(col)} = {self.parameter_placeholder}" for col in set_columns)
        where_clause = " AND ".join(f"{self.quote_identifier(col)} = {self.parameter_placeholder}" for col in where_columns)
        return f"UPDATE {table_name} SET {set_clause} WHERE {where_clause}"

    def delete_sql(self, table_name: str) -> str:
        """Generate DELETE statement for MySQL (WHERE added separately)."""
        return f"DELETE FROM {table_name}"

    def upsert_on_duplicate_sql(
        self,
        table_name: str,
        columns: list[str],
        primary_key: list[str],
        num_rows: int,
    ) -> str:
        """Generate INSERT ... ON DUPLICATE KEY UPDATE statement for MySQL."""
        # Build column list
        col_list = ", ".join(columns)

        # Build placeholders for VALUES
        placeholders = ", ".join(["(%s)" % ", ".join(["%s"] * len(columns))] * num_rows)

        # Build UPDATE clause (all columns)
        update_clauses = ", ".join(f"{col} = VALUES({col})" for col in columns)

        return f"""
        INSERT INTO {table_name} ({col_list})
        VALUES {placeholders}
        ON DUPLICATE KEY UPDATE {update_clauses}
        """

    def skip_duplicates_clause(
        self,
        full_table_name: str,
        primary_key: list[str],
    ) -> str:
        """
        Generate clause to skip duplicate key insertions for MySQL.

        Uses ON DUPLICATE KEY UPDATE with a no-op update (pk=pk) to effectively
        skip duplicates without raising an error.

        Parameters
        ----------
        full_table_name : str
            Fully qualified table name (with quotes).
        primary_key : list[str]
            Primary key column names (unquoted).

        Returns
        -------
        str
            MySQL ON DUPLICATE KEY UPDATE clause.
        """
        quoted_pk = self.quote_identifier(primary_key[0])
        return f" ON DUPLICATE KEY UPDATE {quoted_pk}={full_table_name}.{quoted_pk}"

    # =========================================================================
    # Introspection
    # =========================================================================

    def list_schemas_sql(self) -> str:
        """Query to list all databases in MySQL."""
        return "SELECT schema_name FROM information_schema.schemata"

    def schema_exists_sql(self, schema_name: str) -> str:
        """Query to check if a database exists in MySQL."""
        return f"SELECT schema_name FROM information_schema.schemata WHERE schema_name = {self.quote_string(schema_name)}"

    def list_tables_sql(self, schema_name: str, pattern: str | None = None) -> str:
        """Query to list tables in a database."""
        sql = f"SHOW TABLES IN {self.quote_identifier(schema_name)}"
        if pattern:
            sql += f" LIKE '{pattern}'"
        return sql

    def get_table_info_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get table metadata (comment, engine, etc.)."""
        return (
            f"SELECT * FROM information_schema.tables "
            f"WHERE table_schema = {self.quote_string(schema_name)} "
            f"AND table_name = {self.quote_string(table_name)}"
        )

    def get_columns_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get column definitions."""
        return f"SHOW FULL COLUMNS FROM {self.quote_identifier(table_name)} IN {self.quote_identifier(schema_name)}"

    def get_primary_key_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get primary key columns."""
        return (
            f"SELECT COLUMN_NAME as column_name FROM information_schema.key_column_usage "
            f"WHERE table_schema = {self.quote_string(schema_name)} "
            f"AND table_name = {self.quote_string(table_name)} "
            f"AND constraint_name = 'PRIMARY' "
            f"ORDER BY ordinal_position"
        )

    def get_foreign_keys_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get foreign key constraints."""
        return (
            f"SELECT CONSTRAINT_NAME as constraint_name, COLUMN_NAME as column_name, "
            f"REFERENCED_TABLE_NAME as referenced_table_name, REFERENCED_COLUMN_NAME as referenced_column_name "
            f"FROM information_schema.key_column_usage "
            f"WHERE table_schema = {self.quote_string(schema_name)} "
            f"AND table_name = {self.quote_string(table_name)} "
            f"AND referenced_table_name IS NOT NULL "
            f"ORDER BY constraint_name, ordinal_position"
        )

    def load_primary_keys_sql(self, schemas_list: str, like_pattern: str) -> str:
        """Query to load all primary key columns across schemas."""
        tab_expr = "concat('`', table_schema, '`.`', table_name, '`')"
        return (
            f"SELECT {tab_expr} as tab, column_name "
            f"FROM information_schema.key_column_usage "
            f"WHERE table_name NOT LIKE {like_pattern} "
            f"AND table_schema in ({schemas_list}) "
            f"AND constraint_name='PRIMARY'"
        )

    def load_foreign_keys_sql(self, schemas_list: str, like_pattern: str) -> str:
        """Query to load all foreign key relationships across schemas."""
        tab_expr = "concat('`', table_schema, '`.`', table_name, '`')"
        ref_tab_expr = "concat('`', referenced_table_schema, '`.`', referenced_table_name, '`')"
        return (
            f"SELECT constraint_name, "
            f"{tab_expr} as referencing_table, "
            f"{ref_tab_expr} as referenced_table, "
            f"column_name, referenced_column_name "
            f"FROM information_schema.key_column_usage "
            f"WHERE referenced_table_name NOT LIKE {like_pattern} "
            f"AND (referenced_table_schema in ({schemas_list}) "
            f"OR referenced_table_schema is not NULL AND table_schema in ({schemas_list}))"
        )

    def find_downstream_schemas_sql(self, schemas_list: str) -> str:
        """Find schemas with FK references to the given schemas."""
        return (
            f"SELECT DISTINCT table_schema as schema_name "
            f"FROM information_schema.key_column_usage "
            f"WHERE referenced_table_schema IN ({schemas_list}) "
            f"AND table_schema NOT IN ({schemas_list})"
        )

    def find_upstream_schemas_sql(self, schemas_list: str) -> str:
        """Find schemas that the given schemas reference via FK."""
        return (
            f"SELECT DISTINCT referenced_table_schema as schema_name "
            f"FROM information_schema.key_column_usage "
            f"WHERE table_schema IN ({schemas_list}) "
            f"AND referenced_table_schema IS NOT NULL "
            f"AND referenced_table_schema NOT IN ({schemas_list})"
        )

    def get_constraint_info_sql(self, constraint_name: str, schema_name: str, table_name: str) -> str:
        """Query to get FK constraint details from information_schema."""
        return (
            "SELECT "
            "  COLUMN_NAME as fk_attrs, "
            "  CONCAT('`', REFERENCED_TABLE_SCHEMA, '`.`', REFERENCED_TABLE_NAME, '`') as parent, "
            "  REFERENCED_COLUMN_NAME as pk_attrs "
            "FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE "
            "WHERE CONSTRAINT_NAME = %s AND TABLE_SCHEMA = %s AND TABLE_NAME = %s"
        )

    def parse_foreign_key_error(self, error_message: str) -> dict[str, str | list[str] | None] | None:
        """Parse MySQL foreign key violation error message."""

        # MySQL FK error pattern with backticks
        pattern = re.compile(
            r"[\w\s:]*\((?P<child>`[^`]+`.`[^`]+`), "
            r"CONSTRAINT (?P<name>`[^`]+`) "
            r"(FOREIGN KEY \((?P<fk_attrs>[^)]+)\) "
            r"REFERENCES (?P<parent>`[^`]+`(\.`[^`]+`)?) \((?P<pk_attrs>[^)]+)\)[\s\w]+\))?"
        )

        match = pattern.match(error_message)
        if not match:
            return None

        result = match.groupdict()

        # Parse comma-separated FK attrs if present
        if result.get("fk_attrs"):
            result["fk_attrs"] = [col.strip("`") for col in result["fk_attrs"].split(",")]
        # Parse comma-separated PK attrs if present
        if result.get("pk_attrs"):
            result["pk_attrs"] = [col.strip("`") for col in result["pk_attrs"].split(",")]

        return result

    def get_indexes_sql(self, schema_name: str, table_name: str) -> str:
        """Query to get index definitions. Functional indexes (NULL COLUMN_NAME) are skipped downstream."""
        return (
            f"SELECT INDEX_NAME as index_name, "
            f"COLUMN_NAME as column_name, "
            f"NON_UNIQUE as non_unique, SEQ_IN_INDEX as seq_in_index "
            f"FROM information_schema.statistics "
            f"WHERE table_schema = {self.quote_string(schema_name)} "
            f"AND table_name = {self.quote_string(table_name)} "
            f"AND index_name != 'PRIMARY' "
            f"ORDER BY index_name, seq_in_index"
        )

    def parse_column_info(self, row: dict[str, Any]) -> dict[str, Any]:
        """
        Parse MySQL SHOW FULL COLUMNS output into standardized format.

        Parameters
        ----------
        row : dict
            Row from SHOW FULL COLUMNS query.

        Returns
        -------
        dict
            Standardized column info with keys:
            name, type, nullable, default, comment, key, extra
        """
        return {
            "name": row["Field"],
            "type": row["Type"],
            "nullable": row["Null"] == "YES",
            "default": row["Default"],
            "comment": row["Comment"],
            "key": row["Key"],  # PRI, UNI, MUL
            "extra": row["Extra"],  # auto_increment, etc.
        }

    # =========================================================================
    # Transactions
    # =========================================================================

    def start_transaction_sql(self, isolation_level: str | None = None) -> str:
        """Generate START TRANSACTION statement."""
        if isolation_level:
            return f"START TRANSACTION WITH CONSISTENT SNAPSHOT, {isolation_level}"
        return "START TRANSACTION WITH CONSISTENT SNAPSHOT"

    @property
    def double_precision_cast(self) -> str:
        """The type name that casts to a double-precision float."""
        return "DOUBLE"

    def count_distinct_sql(self, table: str, columns: str, where: str) -> str:
        """
        Count distinct values over the selected rows held apart first.

        Read straight from the table, ``SELECT DISTINCT`` with a condition that
        holds a ``NOT EXISTS`` can be planned on MySQL 8.4 as a skip scan for
        deduplication that runs before the NOT EXISTS test: it keeps one row
        per value before the condition is tested, and so drops values the
        condition selects. Selecting the rows in a derived table that is not merged into
        the query avoids that plan.
        """
        return (
            f"SELECT COUNT(*) FROM (SELECT /*+ NO_MERGE(_rows) */ DISTINCT {columns} "
            f"FROM (SELECT {columns} FROM {table}{where}) AS _rows) AS _distinct"
        )

    def commit_sql(self) -> str:
        """Generate COMMIT statement."""
        return "COMMIT"

    def rollback_sql(self) -> str:
        """Generate ROLLBACK statement."""
        return "ROLLBACK"

    # =========================================================================
    # Functions and Expressions
    # =========================================================================

    def current_timestamp_expr(self, precision: int | None = None) -> str:
        """
        CURRENT_TIMESTAMP expression for MySQL.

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
        Statement start time for MySQL.

        MySQL's ``NOW()`` is the time at which the statement began executing.

        Parameters
        ----------
        precision : int, optional
            Fractional seconds precision (0-6).

        Returns
        -------
        str
            NOW() or NOW(n).
        """
        if precision is not None:
            return f"NOW({precision})"
        return "NOW()"

    def interval_expr(self, value: int, unit: str) -> str:
        """
        INTERVAL expression for MySQL.

        Parameters
        ----------
        value : int
            Interval value.
        unit : str
            Time unit (singular: 'second', 'minute', 'hour', 'day').

        Returns
        -------
        str
            INTERVAL n UNIT (e.g., 'INTERVAL 5 SECOND').
        """
        # MySQL uses singular unit names
        return f"INTERVAL {value} {unit.upper()}"

    def current_user_expr(self) -> str:
        """MySQL current user expression."""
        return "user()"

    def json_path_expr(self, column: str, path: str, return_type: str | None = None) -> str:
        """
        Generate MySQL json_value() expression.

        Parameters
        ----------
        column : str
            Column name containing JSON data.
        path : str
            JSON path (e.g., 'field' or 'nested.field').
        return_type : str, optional
            Type annotation (e.g., 'decimal(10,2)'). PostgreSQL spellings such as
            'int', 'numeric(10,2)' or 'text' are mapped onto the RETURNING types.

        Returns
        -------
        str
            MySQL json_value() expression.

        Raises
        ------
        DataJointError
            If the annotation names a type that MySQL cannot return (e.g. 'uuid').

        Examples
        --------
        >>> adapter.json_path_expr('data', 'field')
        "json_value(`data`, _utf8mb4'$.field')"
        >>> adapter.json_path_expr('data', 'value', 'decimal(10,2)')
        "json_value(`data`, _utf8mb4'$.value' returning decimal(10,2))"
        >>> adapter.json_path_expr('data', 'n', 'int')
        "json_value(`data`, _utf8mb4'$.n' returning signed)"
        """
        quoted_col = self.quote_identifier(column)
        expr = f"json_value({quoted_col}, _utf8mb4{self.quote_string('$.' + path)}"
        if not return_type:
            return expr + ")"
        json_type = parse_json_type(return_type)
        expr += f" returning {self._json_returning_type(json_type, return_type)})"
        # RETURNING takes no COLLATE clause; collate the returned string instead
        return expr + (f" collate {json_type.collate}" if json_type.collate else "")

    @staticmethod
    def _json_returning_type(json_type: JsonType, annotation: str) -> str:
        """Map a parsed JSON path type annotation onto a ``JSON_VALUE ... RETURNING`` type."""
        name, args = json_type.name, json_type.args
        if name in JSON_INTEGER_TYPES:
            # Integer display widths such as int(11) have no RETURNING equivalent
            return "unsigned" if name.startswith("unsigned") else "signed"
        if name in JSON_BOOLEAN_TYPES:
            return "signed"
        if name in JSON_FLOAT_TYPES:
            # Precision as on PostgreSQL. MySQL's REAL is DOUBLE, and RETURNING FLOAT
            # is single precision with or without a precision, so neither is passed on.
            return "float" if json_type.single_precision else "double"
        if name in JSON_DECIMAL_TYPES:
            # A bare DECIMAL is DECIMAL(10,0) on MySQL and would round the value.
            # DECIMAL(65,30) is the widest MySQL decimal, closest to PostgreSQL's
            # unconstrained numeric: exact, and returned as a Python Decimal.
            return "decimal" + (args or "(65,30)")
        if name in JSON_STRING_TYPES:
            # CHAR without a length is unlimited in RETURNING, like PostgreSQL text
            charset = f" character set {json_type.charset}" if json_type.charset else ""
            return "char" + args + charset
        if name in JSON_BINARY_TYPES:
            return "binary" + (args if name == "binary" else "")
        if name in JSON_JSON_TYPES:
            return "json"
        if name in ("date", "time", "datetime", "timestamp") and json_type.zone != "with":
            return {"timestamp": "datetime"}.get(name, name) + (args if name != "date" else "")
        raise errors.DataJointError(
            f"JSON path type `{annotation}` has no MySQL equivalent. Types that work on both "
            f"MySQL and PostgreSQL: {JSON_PORTABLE_TYPES}."
        )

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
            MySQL condition comparing two JSON values.

        Examples
        --------
        >>> adapter.json_path_equals('data', 'n', '64')
        "json_extract(`data`, _utf8mb4'$.n') = cast('64' as json)"
        """
        quoted_col = self.quote_identifier(column)
        quoted_path = self.quote_string("$." + path)
        return f"json_extract({quoted_col}, _utf8mb4{quoted_path}) = cast({self.quote_string(value)} as json)"

    def translate_expression(self, expr: str) -> str:
        """
        Translate SQL expression for MySQL compatibility.

        Converts PostgreSQL-specific functions to MySQL equivalents:
        - STRING_AGG(col, 'sep') → GROUP_CONCAT(col SEPARATOR 'sep')
        - STRING_AGG(col, ',') → GROUP_CONCAT(col)

        Parameters
        ----------
        expr : str
            SQL expression that may contain function calls.

        Returns
        -------
        str
            Translated expression for MySQL.
        """

        # STRING_AGG(col, 'sep') → GROUP_CONCAT(col SEPARATOR 'sep')
        def replace_string_agg(match):
            inner = match.group(1).strip()
            # Parse arguments: col, 'separator'
            # Handle both single and double quoted separators
            arg_match = re.match(r"(.+?)\s*,\s*(['\"])(.+?)\2", inner)
            if arg_match:
                col = arg_match.group(1).strip()
                sep = arg_match.group(3)
                # Remove ::text cast if present (PostgreSQL-specific)
                col = re.sub(r"::text$", "", col)
                if sep == ",":
                    return f"GROUP_CONCAT({col})"
                else:
                    return f"GROUP_CONCAT({col} SEPARATOR '{sep}')"
            else:
                # No separator found, just use the expression
                col = re.sub(r"::text$", "", inner)
                return f"GROUP_CONCAT({col})"

        expr = re.sub(r"STRING_AGG\s*\((.+?)\)", replace_string_agg, expr, flags=re.IGNORECASE)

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
        Format a column definition for MySQL DDL.

        Examples
        --------
        >>> adapter.format_column_definition('user_id', 'bigint', nullable=False, comment='user ID')
        "`user_id` bigint NOT NULL COMMENT \\"user ID\\""
        """
        parts = [self.quote_identifier(name), sql_type]
        if default:
            parts.append(default)  # e.g., "DEFAULT NULL" or "NOT NULL DEFAULT 5"
        elif not nullable:
            parts.append("NOT NULL")
        if comment:
            parts.append(f"COMMENT {self.quote_comment(comment)}")
        return " ".join(parts)

    def table_options_clause(self, comment: str | None = None) -> str:
        """
        Generate MySQL table options clause.

        Examples
        --------
        >>> adapter.table_options_clause('test table')
        'ENGINE=InnoDB, COMMENT "test table"'
        >>> adapter.table_options_clause()
        'ENGINE=InnoDB'
        """
        clause = "ENGINE=InnoDB"
        if comment:
            clause += f", COMMENT {self.quote_comment(comment)}"
        return clause

    def table_comment_ddl(self, full_table_name: str, comment: str) -> str | None:
        """
        MySQL uses inline COMMENT in CREATE TABLE, so no separate DDL needed.

        Examples
        --------
        >>> adapter.table_comment_ddl('`schema`.`table`', 'test comment')
        None
        """
        return None  # MySQL uses inline COMMENT

    def column_comment_ddl(self, full_table_name: str, column_name: str, comment: str) -> str | None:
        """
        MySQL uses inline COMMENT in column definitions, so no separate DDL needed.

        Examples
        --------
        >>> adapter.column_comment_ddl('`schema`.`table`', 'column', 'test comment')
        None
        """
        return None  # MySQL uses inline COMMENT

    def enum_type_ddl(self, type_name: str, values: list[str]) -> str | None:
        """
        MySQL uses inline enum type in column definition, so no separate DDL needed.

        Examples
        --------
        >>> adapter.enum_type_ddl('status_type', ['active', 'inactive'])
        None
        """
        return None  # MySQL uses inline enum

    # =========================================================================
    # Error Translation
    # =========================================================================

    def translate_error(self, error: Exception, query: str = "") -> Exception:
        """
        Translate MySQL error to DataJoint exception.

        Parameters
        ----------
        error : Exception
            MySQL exception (typically pymysql error).

        Returns
        -------
        Exception
            DataJoint exception or original error.
        """
        if not hasattr(error, "args") or len(error.args) == 0:
            return error

        err, *args = error.args

        match err:
            # Loss of connection errors
            case 0 | "(0, '')":
                return errors.LostConnectionError("Server connection lost due to an interface error.", *args)
            case 2006:
                return errors.LostConnectionError("Connection timed out", *args)
            case 2013:
                return errors.LostConnectionError("Server connection lost", *args)

            # Access errors
            case 1044 | 1142 | 1143:
                query = args[0] if args else ""
                return errors.AccessError("Insufficient privileges.", args[0] if args else "", query)

            # Integrity errors
            case 1062:
                return errors.DuplicateError(*args)
            case 1217 | 1451 | 1452 | 3730:
                return errors.IntegrityError(*args)

            # Syntax errors
            case 1064:
                query = args[0] if args else ""
                return errors.QuerySyntaxError(args[0] if args else "", query)

            # Existence errors
            case 1146:
                query = args[0] if args else ""
                return errors.MissingTableError(args[0] if args else "", query)
            case 1364:
                return errors.MissingAttributeError(*args)
            case 1054:
                return errors.UnknownAttributeError(*args)

            # All other errors pass through unchanged
            case _:
                return error

    # =========================================================================
    # Native Type Validation
    # =========================================================================

    def validate_native_type(self, type_str: str) -> bool:
        """
        Check if a native MySQL type string is valid.

        Parameters
        ----------
        type_str : str
            Type string to validate.

        Returns
        -------
        bool
            True if valid MySQL type.
        """
        type_lower = type_str.lower().strip()

        # MySQL native types (simplified validation)
        valid_types = {
            # Integer types
            "tinyint",
            "smallint",
            "mediumint",
            "int",
            "integer",
            "bigint",
            # Floating point
            "float",
            "double",
            "real",
            "decimal",
            "numeric",
            # String types
            "char",
            "varchar",
            "binary",
            "varbinary",
            "tinyblob",
            "blob",
            "mediumblob",
            "longblob",
            "tinytext",
            "text",
            "mediumtext",
            "longtext",
            # Temporal types
            "date",
            "time",
            "datetime",
            "timestamp",
            "year",
            # Other
            "enum",
            "set",
            "json",
            "geometry",
        }

        # Extract base type (before parentheses)
        base_type = type_lower.split("(")[0].strip()

        return base_type in valid_types
