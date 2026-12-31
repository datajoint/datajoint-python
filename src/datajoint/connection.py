"""
This module contains the Connection class that manages the connection to the database, and
the ``conn`` function that provides access to a persistent connection in datajoint.
"""

from __future__ import annotations

import hashlib
import logging
import pathlib
import re
import warnings
from contextlib import contextmanager
from typing import TYPE_CHECKING

from . import errors
from .adapters import get_adapter
from .blob import pack, unpack
from .dependencies import Dependencies
from .settings import DEFAULT_PORTS, config

if TYPE_CHECKING:
    from .settings import Config
from .version import __version__

logger = logging.getLogger(__name__.split(".")[0])
query_log_max_length = 300


cache_key = "query_cache"  # the key to lookup the query_cache folder in dj.config

# Added to a failed connection whose backend came from the default rather than from the
# configuration, since a MySQL server reached with the default backend fails this way.
DEFAULT_BACKEND_HINT = (
    "The default backend is postgresql since DataJoint 2.4; "
    "set database.backend='mysql' (DJ_BACKEND=mysql) for a MySQL server."
)

MYSQL_DEFAULT_PORT = DEFAULT_PORTS["mysql"]


def _check_mysql_port_without_backend(host: str, port, backend_is_default: bool, uses_global_config: bool = True) -> None:
    """
    Refuse MySQL's default port when the backend was left at its default.

    The backend is never inferred from the port. Port 3306 with no backend set
    is most likely a MySQL server reached with the PostgreSQL default, so the
    connection stops before any network access and says how to set the backend.
    A backend set explicitly, including ``"postgresql"``, allows any port.

    Parameters
    ----------
    host : str
        Hostname, for the message.
    port : int or str
        The resolved port. A value that is not an integer is left to the adapter.
    backend_is_default : bool
        True when neither the ``backend`` argument nor the config set the backend.
    uses_global_config : bool, optional
        True when the connection reads the global ``dj.config`` (``dj.conn``,
        ``dj.Connection``). False for a ``dj.Instance``, whose own config
        ``dj.config`` does not reach, so the message names the ways an
        Instance takes the backend instead.

    Raises
    ------
    DataJointError
        If ``backend_is_default`` and the port is 3306.
    """
    if not backend_is_default:
        return
    try:
        is_mysql_port = int(port) == MYSQL_DEFAULT_PORT
    except (TypeError, ValueError):
        return
    if not is_mysql_port:
        return
    if uses_global_config:
        how_to_set = (
            "For a MySQL server, set the backend to 'mysql' in one of these ways:\n"
            "  - environment: DJ_BACKEND=mysql\n"
            '  - datajoint.json: {"database": {"backend": "mysql"}}\n'
            "  - in Python: dj.config['database.backend'] = 'mysql'\n"
            "  - keyword: dj.Connection(..., backend='mysql')\n"
        )
    else:
        how_to_set = (
            "This connection belongs to a dj.Instance, which reads its settings only from the "
            "environment, datajoint.json, and its keyword arguments; dj.config does not reach it.\n"
            "For a MySQL server, set the backend to 'mysql' in one of these ways:\n"
            "  - keyword: dj.Instance(..., backend='mysql') or dj.Instance(..., database__backend='mysql')\n"
            "  - environment: DJ_BACKEND=mysql\n"
            '  - datajoint.json: {"database": {"backend": "mysql"}}\n'
        )
    raise errors.DataJointError(
        f"Connecting to {host}:{port} with the database backend not set. "
        f"Port {MYSQL_DEFAULT_PORT} is MySQL's default port, but the backend defaults to PostgreSQL "
        "since DataJoint 2.4, and DataJoint does not infer the backend from the port.\n"
        f"{how_to_set}"
        f"PostgreSQL's default port is 5432. To reach a PostgreSQL server on port {MYSQL_DEFAULT_PORT}, "
        "set the backend to 'postgresql' explicitly."
    )


def translate_query_error(client_error: Exception, query: str, adapter) -> Exception:
    """
    Translate client error to the corresponding DataJoint exception.

    Parameters
    ----------
    client_error : Exception
        The exception raised by the client interface.
    query : str
        SQL query with placeholders.
    adapter : DatabaseAdapter
        The database adapter instance.

    Returns
    -------
    Exception
        An instance of the corresponding DataJoint error subclass,
        or the original error if no mapping exists.
    """
    logger.debug("type: {}, args: {}".format(type(client_error), client_error.args))
    return adapter.translate_error(client_error, query)


def conn(
    host: str | None = None,
    user: str | None = None,
    password: str | None = None,
    *,
    reset: bool = False,
    use_tls: bool | dict | None = None,
) -> Connection:
    """
    Return a persistent connection object shared by multiple modules.

    If the connection is not yet established or reset=True, a new connection is set up.
    If connection information is not provided, it is taken from config.

    Parameters
    ----------
    host : str, optional
        Database hostname, may include the port as ``hostname:port``.
    user : str, optional
        Database username. Required if not set in config.
    password : str, optional
        Database password. Required if not set in config.
    reset : bool, optional
        If True, reset existing connection. Default False.
    use_tls : bool or dict, optional
        TLS encryption option. None (default): ``database.use_tls`` from
        config; when that is unset too, TLS when the server offers it, without
        verifying the server certificate, and no TLS otherwise. True: TLS
        required, without verifying the server certificate. False: no TLS.
        A dict: TLS required, configured with the keys ``ca``, ``capath``,
        ``cert``, ``key``, ``password``, ``cipher``, ``check_hostname`` and
        ``verify_mode``; with ``ca``, the server certificate is verified
        (on MySQL, unless ``verify_mode`` turns verification off).
        Another key raises DataJointError. The existing connection is
        reconnected with these unless it already satisfies them.

    Returns
    -------
    Connection
        Persistent database connection.

    Raises
    ------
    DataJointError
        If user or password is not provided and not set in config.
    DataJointError
        If the port is 3306, MySQL's default port, and the backend is not set.
        See :class:`Connection`.
    """
    if not hasattr(conn, "connection") or reset:
        host = host if host is not None else config["database.host"]
        user = user if user is not None else config["database.user"]
        password = password if password is not None else config["database.password"]
        if user is None:
            raise errors.DataJointError(
                "Database user not configured. Set datajoint.config['database.user'] or pass user= argument."
            )
        if password is None:
            raise errors.DataJointError(
                "Database password not configured. Set datajoint.config['database.password'] or pass password= argument."
            )
        use_tls = use_tls if use_tls is not None else config["database.use_tls"]
        conn.connection = Connection(host, user, password, None, use_tls)
    else:
        conn.connection._ensure_tls(use_tls)
    return conn.connection


def _refuse_server_arguments(**arguments) -> None:
    """
    Raise if a server argument is passed for the in-memory backend.

    Server settings from the configuration are ignored, but an argument passed
    explicitly has no effect and is a mistake.
    """
    given = [name for name, value in arguments.items() if value is not None]
    if given:
        raise errors.DataJointError(
            f"The in-memory backend (database.backend = 'duckdb') does not take the argument"
            f"{'s' if len(given) > 1 else ''} {', '.join(given)}: "
            "its database lives in this process and needs no server or credentials."
        )


def _warn_if_mariadb(version_str: str) -> None:
    """Emit a UserWarning if `version_str` looks like MariaDB. No-op for MySQL."""
    if "MariaDB" in version_str:
        warnings.warn(
            f"MariaDB is not officially supported by DataJoint 2.x "
            f"(server reports {version_str}). Compatibility is best-effort "
            f"and may break in future releases.",
            UserWarning,
            stacklevel=3,
        )


MIN_MYSQL_VERSION = (8, 0, 18)


def _warn_if_old_mysql(version_str: str) -> None:
    """
    Emit a UserWarning if `version_str` is a MySQL release older than MIN_MYSQL_VERSION.

    DataJoint warns rather than refuses: older servers return correct results, but
    cannot decorrelate the NOT EXISTS subquery that DataJoint emits for the complement
    of a restriction (A - B) in some positions.  MariaDB and unparsable version strings
    are ignored.
    """
    match = re.match(r"(\d+)\.(\d+)\.(\d+)", version_str)
    if "MariaDB" in version_str or match is None:
        return
    if tuple(int(v) for v in match.groups()) < MIN_MYSQL_VERSION:
        minimum = ".".join(str(v) for v in MIN_MYSQL_VERSION)
        warnings.warn(
            f"DataJoint requires MySQL {minimum} or later (server reports {version_str}). "
            f"Older servers return correct results, but the complement of a restriction "
            f"(A - B) inside a DELETE, a HAVING clause or an OR condition can be orders of "
            f"magnitude slower. This affects deletes restricted by A - B, jobs refresh and "
            f"populate(reserve_jobs=True). Upgrade the server to MySQL {minimum} or later.",
            UserWarning,
            stacklevel=3,
        )


MIN_POSTGRES_VERSION = (16,)


def _warn_if_old_postgres(version_str: str) -> None:
    """
    Emit a UserWarning if `version_str` is a PostgreSQL release older than MIN_POSTGRES_VERSION.

    DataJoint warns rather than refuses: on older servers, most queries run, but an
    aggregation that keeps attributes of its grouping operand fails, because the generated
    SELECT wraps them in ANY_VALUE(), which PostgreSQL added in version 16. Unparsable
    version strings are ignored.
    """
    match = re.match(r"(\d+)(?:\.(\d+))?", version_str)
    if match is None:
        return
    if tuple(int(v) for v in match.groups() if v is not None) < MIN_POSTGRES_VERSION:
        minimum = ".".join(str(v) for v in MIN_POSTGRES_VERSION)
        warnings.warn(
            f"DataJoint requires PostgreSQL {minimum} or later (server reports {version_str}). "
            f"Generated queries use ANY_VALUE(), which PostgreSQL added in version {minimum}: "
            f"an aggregation (aggr) that keeps attributes of the grouped expression fails on "
            f"older servers. Upgrade the server to PostgreSQL {minimum} or later.",
            UserWarning,
            stacklevel=3,
        )


class EmulatedCursor:
    """acts like a cursor"""

    def __init__(self, data):
        self._data = data
        self._iter = iter(self._data)

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._iter)

    def fetchall(self):
        return self._data

    def fetchone(self):
        return next(self._iter)

    @property
    def rowcount(self):
        return len(self._data)


class Connection:
    """
    Manages a connection to a database server.

    Catalogues schemas, tables, and their dependencies (foreign keys).
    Most parameters should be set in the configuration file.

    With the in-memory backend (``backend="duckdb"``), the connection opens a new,
    empty database in memory and takes no ``host``, ``user``, ``password``,
    ``port``, or ``use_tls``; passing one raises. Closing the connection discards
    the database, and it cannot be reopened.

    Parameters
    ----------
    host : str, optional
        Hostname, may include port as ``hostname:port``. Required for a server backend.
    user : str, optional
        Database username. Required for a server backend.
    password : str, optional
        Database password. Required for a server backend.
    port : int, optional
        Port number. Overridden if specified in host. Default: ``database.port``
        when it is set in config; otherwise the default port of the backend in
        use, including one passed as ``backend``: 5432 for PostgreSQL, 3306 for
        MySQL. Port 3306 requires the backend to be set (see Raises).
    use_tls : bool or dict, optional
        TLS encryption option. None (default): ``database.use_tls`` from
        config; when that is unset too, TLS when the server offers it, without
        verifying the server certificate, and no TLS otherwise. True: TLS
        required, without verifying the server certificate. False: no TLS.
        A dict: TLS required, configured with the keys ``ca``, ``capath``,
        ``cert``, ``key``, ``password``, ``cipher``, ``check_hostname`` and
        ``verify_mode``; with ``ca``, the server certificate is verified
        (on MySQL, unless ``verify_mode`` turns verification off).
        Another key raises DataJointError.
    backend : str, optional
        Database backend: ``"postgresql"``, ``"mysql"``, or ``"duckdb"``. Default
        from ``database.backend`` in config, which is ``"postgresql"`` unless set.

    Raises
    ------
    DataJointError
        If the port is 3306, MySQL's default port, while the backend is the
        default rather than one set by the ``backend`` argument or in config.
        The backend is never inferred from the port; set it to ``"mysql"`` for
        a MySQL server. Raised before any connection attempt.
    DataJointError
        If the connection fails while the backend is the default. The message
        adds how to select the MySQL backend.

    Attributes
    ----------
    schemas : dict
        Registered schema objects.
    dependencies : Dependencies
        Foreign key dependency graph.
    """

    def __init__(
        self,
        host: str | None = None,
        user: str | None = None,
        password: str | None = None,
        port: int | None = None,
        use_tls: bool | dict | None = None,
        *,
        database_name: str | None = None,
        backend: str | None = None,
        config_override: "Config | None" = None,
    ) -> None:
        # Config reference — use override if provided, else global config
        self._config = config_override if config_override is not None else config

        # Select adapter: explicit backend > config backend. When neither names one,
        # the backend is the default and a failure to connect says how to change it.
        backend_is_default = backend is None and "backend" not in self._config.database.model_fields_set
        backend_is_argument = backend is not None
        if backend is None:
            backend = self._config["database.backend"]
        if not backend_is_default:
            self.adapter = get_adapter(backend)
        self._conn = None
        self._gc_session_handle = None
        # Schemas whose ~gc_mark table is known to exist (absence is never cached).
        self._gc_mark_tables: set[str] = set()
        self._query_cache = None
        self._is_closed = True  # Mark as closed until connect() succeeds
        self._in_transaction = False

        # The default backend is a server, so an in-memory backend is always one that was set.
        if not backend_is_default and not self.adapter.connects_to_server:
            # An in-memory database takes no server
            # arguments, and ignores the server settings in the configuration.
            _refuse_server_arguments(host=host, user=user, password=password, port=port, use_tls=use_tls)
            # The object identifies the database, so two in-memory connections never compare equal
            self.conn_info = dict(host=None, port=None, user=None, passwd=None, database_name=None, in_memory=id(self))
            self._set_use_tls(False)
            self.connect()
            logger.info(f"DataJoint {__version__} opened an in-memory database ({self.adapter.backend})")
            self.connection_id = self.adapter.get_connection_id(self._conn)
            self.schemas = dict()
            self.dependencies = Dependencies(self)
            return

        missing = [name for name, value in (("host", host), ("user", user), ("password", password)) if value is None]
        if missing:
            raise errors.DataJointError(f"Connecting to a {backend} server requires {', '.join(missing)}.")

        if ":" in host:
            # the port in the hostname overrides the port argument
            host, port = host.split(":")
            port = int(port)
        elif port is None:
            port = self._config["database.port"]
            # A backend passed here takes its own default port, since the config's
            # derived port follows the config's backend. A port set in config
            # (DJ_PORT, datajoint.json, assignment) is kept.
            if backend_is_argument and "port" not in self._config.database.model_fields_set:
                port = DEFAULT_PORTS[self.adapter.backend]
        if database_name is None:
            database_name = self._config.get("database.name")
        self.conn_info = dict(host=host, port=port, user=user, passwd=password, database_name=database_name)
        if use_tls is None:
            use_tls = self._config["database.use_tls"]
        self._set_use_tls(use_tls)
        # Only the global config is reached by dj.config; any other config here is a dj.Instance's.
        _check_mysql_port_without_backend(host, port, backend_is_default, uses_global_config=self._config is config)
        try:
            if backend_is_default:
                self.adapter = get_adapter(backend)

            if database_name and self.adapter.backend == "mysql":
                warnings.warn(
                    "database.name is set but has no effect on MySQL; it selects a database only on PostgreSQL. "
                    "On MySQL, keep a project's schemas separate by giving the project its own server.",
                    UserWarning,
                    stacklevel=2,
                )

            self.connect()
        except Exception as error:
            if backend_is_default:
                raise errors.DataJointError(f"{str(error).rstrip()}\n{DEFAULT_BACKEND_HINT}") from error
            raise
        if self.is_connected:
            db = self.conn_info.get("database_name")
            db_str = f"/{db}" if db else ""
            logger.info(
                f"DataJoint {__version__} connected to "
                f"{self.conn_info['user']}@{self.conn_info['host']}:{self.conn_info['port']}{db_str}"
            )
            self.connection_id = self.adapter.get_connection_id(self._conn)
            if self.adapter.backend == "mysql":
                version = self.query("SELECT @@version").fetchone()[0]
                _warn_if_mariadb(version)
                _warn_if_old_mysql(version)
            elif self.adapter.backend == "postgresql":
                _warn_if_old_postgres(self.query("SHOW server_version").fetchone()[0])
        else:
            raise errors.LostConnectionError(
                f"Connection failed {self.conn_info['user']}@{self.conn_info['host']}:{self.conn_info['port']}"
            )
        self._in_transaction = False
        self.schemas = dict()
        self.dependencies = Dependencies(self)

    def __eq__(self, other):
        return self.conn_info == other.conn_info

    def __repr__(self):
        connected = "connected" if self.is_connected else "disconnected"
        if not self.adapter.connects_to_server:
            return f"DataJoint in-memory database ({'open' if connected == 'connected' else 'closed'})"
        user = self.conn_info["user"]
        host = self.conn_info["host"]
        port = self.conn_info["port"]
        db = self.conn_info.get("database_name")
        db_str = f"/{db}" if db else ""
        return f"DataJoint connection ({connected}) {user}@{host}:{port}{db_str}"

    def _set_use_tls(self, use_tls: bool | dict | None) -> None:
        """Record the use_tls option in conn_info."""
        # use_tls can be: None (TLS if the server supports it), True (required), False (disabled),
        # or dict (required, custom config)
        self.conn_info.pop("ssl", None)
        if use_tls is not False:
            self.conn_info["ssl"] = use_tls if isinstance(use_tls, dict) else True
        self.conn_info["ssl_input"] = use_tls

    def _ensure_tls(self, use_tls: bool | dict | None) -> None:
        """
        Reconnect with ``use_tls`` unless the existing connection already satisfies it.

        ``use_tls=True`` is met by a connection made with True or a dict;
        a dict is met only by a connection made with the same dict.
        None and False request nothing beyond the existing connection.
        """
        current = self.conn_info.get("ssl_input")
        if use_tls is None or use_tls is False or current == use_tls:
            return
        if use_tls is True and isinstance(current, dict):
            return
        # The recorded flag, not in_transaction: a transaction lost with a connection
        # found dead must still block the reconnect, which would continue it in autocommit.
        if self._in_transaction:
            raise errors.DataJointError("Cannot change use_tls of a connection during a transaction.")
        logger.info("Reconnecting with use_tls=%r (connection was made with use_tls=%r).", use_tls, current)
        self.close()
        self._set_use_tls(use_tls)
        self.connect()

    def _build_connect_kwargs(self):
        """Build kwargs dict for adapter.connect()."""
        kwargs = dict(
            host=self.conn_info["host"],
            port=self.conn_info["port"],
            user=self.conn_info["user"],
            password=self.conn_info["passwd"],
            charset=self._config["connection.charset"],
            use_tls=self.conn_info["ssl_input"],
        )
        if self.conn_info.get("database_name"):
            kwargs["dbname"] = self.conn_info["database_name"]
        if not self.adapter.connects_to_server:
            # Resource settings of an in-memory database, applied once when it opens
            for name in ("memory_limit", "threads", "temp_directory"):
                kwargs[name] = self._config[f"database.duckdb.{name}"]
        return kwargs

    def connect(self) -> None:
        """Establish or re-establish connection to the database server."""
        if not self.adapter.connects_to_server and self._conn is not None:
            # Reconnecting would open a new, empty database
            raise errors.DataJointError("An in-memory database cannot be reopened; its contents are gone once closed.")
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", ".*deprecated.*")
            # With use_tls=None, the adapter uses TLS if the server supports it and
            # continues without TLS otherwise; it does not retry after other errors.
            self._conn = self.adapter.connect(**self._build_connect_kwargs())
        self._is_closed = False  # Mark as connected after successful connection

    def set_query_cache(self, query_cache: str | None = None) -> None:
        """
        Enable query caching mode.

        When enabled:
        1. Only SELECT queries are allowed
        2. Results are cached under ``dj.config['query_cache']``
        3. Cache key differentiates cache states

        Parameters
        ----------
        query_cache : str, optional
            String to initialize the hash for query results.
            None disables caching.
        """
        self._query_cache = query_cache

    def purge_query_cache(self) -> None:
        """Delete all cached query results."""
        if isinstance(self._config.get(cache_key), str) and pathlib.Path(self._config[cache_key]).is_dir():
            for path in pathlib.Path(self._config[cache_key]).iterdir():
                if not path.is_dir():
                    path.unlink()

    def close(self) -> None:
        """Close the database connection."""
        if self._gc_session_handle is not None:
            self._gc_session_handle.close()
            self._gc_session_handle = None
        if self._conn is not None:
            self._conn.close()
        self._is_closed = True

    def _gc_session(self):
        """
        The clearing session: a second database session with the same credentials.

        Writes that reuse a store unit clear the unit's garbage collection label
        on this session, each statement committed at once, so the cleared label
        is visible to a purge while this connection's own transaction may stay
        open. Opened on first need; reopened if it was lost. Its statements
        never reconnect. Like the connection itself, it is not thread-safe.

        Returns
        -------
        GcSession
            The open session.
        """
        from .gc_lock import GcSession

        handle = self._gc_session_handle
        if handle is None or handle.lost:
            if handle is not None:
                handle.close()
            with warnings.catch_warnings():
                warnings.filterwarnings("ignore", ".*deprecated.*")
                raw = self.adapter.connect(**self._build_connect_kwargs())
            handle = GcSession(raw, self.adapter)
            self._gc_session_handle = handle
        return handle

    def __enter__(self) -> "Connection":
        """
        Enter context manager.

        Returns
        -------
        Connection
            This connection object.

        Examples
        --------
        >>> with dj.Connection(host, user, password) as conn:
        ...     schema = dj.Schema('my_schema', connection=conn)
        ...     # perform operations
        ... # connection automatically closed
        """
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        """
        Exit context manager and close connection.

        Parameters
        ----------
        exc_type : type or None
            Exception type if an exception was raised.
        exc_val : Exception or None
            Exception instance if an exception was raised.
        exc_tb : traceback or None
            Traceback if an exception was raised.

        Returns
        -------
        bool
            False to propagate exceptions.
        """
        self.close()
        return False

    def register(self, schema) -> None:
        """
        Register a schema with this connection.

        Parameters
        ----------
        schema : Schema
            Schema object to register.
        """
        self.schemas[schema.database] = schema
        self.dependencies.clear()

    def ping(self) -> None:
        """
        Ping the server to verify connection is alive.

        Raises
        ------
        LostConnectionError
            If the server does not respond: the connection was closed or lost.
        """
        if not self.adapter.ping(self._conn):
            raise errors.LostConnectionError("The database server did not respond to a ping.")

    @property
    def is_connected(self) -> bool:
        """
        Check if connected to the database server.

        Returns
        -------
        bool
            True if connected.
        """
        if self._is_closed:
            return False
        try:
            self.ping()
        except:
            self._is_closed = True
            return False
        return True

    def _execute_query(self, cursor, query, args, suppress_warnings):
        try:
            with warnings.catch_warnings():
                if suppress_warnings:
                    # suppress all warnings arising from underlying SQL library
                    warnings.simplefilter("ignore")
                cursor.execute(query, args)
        except Exception as err:
            raise translate_query_error(err, query, self.adapter)

    def query(
        self,
        query: str,
        args: tuple = (),
        *,
        as_dict: bool = False,
        suppress_warnings: bool = True,
        reconnect: bool | None = None,
    ):
        """
        Execute a SQL query and return the cursor.

        Parameters
        ----------
        query : str
            SQL query to execute.
        args : tuple, optional
            Query parameters for prepared statement.
        as_dict : bool, optional
            If True, return rows as dictionaries. Default False.
        suppress_warnings : bool, optional
            If True, suppress SQL library warnings. Default True.
        reconnect : bool, optional
            If True, reconnect if disconnected. None uses config setting.

        Returns
        -------
        cursor
            Database cursor with query results.

        Raises
        ------
        DataJointError
            If non-SELECT query during query caching mode.
        """
        # check cache first:
        use_query_cache = bool(self._query_cache)
        if use_query_cache and not re.match(r"\s*(SELECT|SHOW)", query):
            raise errors.DataJointError("Only SELECT queries are allowed when query caching is on.")
        if use_query_cache:
            if not self._config[cache_key]:
                raise errors.DataJointError(f"Provide filepath dj.config['{cache_key}'] when using query caching.")
            # Cache key is backend-specific (no identifier normalization needed)
            hash_ = hashlib.md5((str(self._query_cache)).encode() + pack(args) + query.encode()).hexdigest()
            cache_path = pathlib.Path(self._config[cache_key]) / str(hash_)
            try:
                buffer = cache_path.read_bytes()
            except FileNotFoundError:
                pass  # proceed to query the database
            else:
                return EmulatedCursor(unpack(buffer))

        if reconnect is None:
            reconnect = self._config["database.reconnect"]
        logger.debug("Executing SQL:" + query[:query_log_max_length])
        try:
            if self._is_closed:
                if not self.adapter.connects_to_server:
                    # An in-memory database is not reopened
                    raise errors.DataJointError("The in-memory database was closed; its contents are gone.")
                # Closed by close(), or found dead by is_connected. The PostgreSQL
                # client refuses even to open a cursor on a closed connection.
                raise errors.LostConnectionError("The connection is closed.")
            cursor = self.adapter.get_cursor(self._conn, as_dict=as_dict)
            self._execute_query(cursor, query, args, suppress_warnings)
        except errors.LostConnectionError:
            if not reconnect:
                raise
            logger.warning("Reconnecting to database server.")
            self.connect()
            if self._in_transaction:
                self.cancel_transaction()
                raise errors.LostConnectionError("Connection was lost during a transaction.")
            logger.debug("Re-executing")
            cursor = self.adapter.get_cursor(self._conn, as_dict=as_dict)
            self._execute_query(cursor, query, args, suppress_warnings)

        if use_query_cache:
            data = cursor.fetchall()
            cache_path.write_bytes(pack(data))
            return EmulatedCursor(data)

        return cursor

    def get_user(self) -> str:
        """
        Get the current user and host.

        Returns
        -------
        str
            User name and host as ``'user@host'``.
        """
        return self.query(f"SELECT {self.adapter.current_user_expr()}").fetchone()[0]

    # ---------- transaction processing
    @property
    def in_transaction(self) -> bool:
        """
        Check if a transaction is open.

        Returns
        -------
        bool
            True if a transaction is in progress.
        """
        # No ping here: a transaction lost with its connection must stay recorded
        # until the next query, which then raises instead of reconnecting silently.
        return self._in_transaction and not self._is_closed

    def start_transaction(self) -> None:
        """
        Start a new transaction.

        Raises
        ------
        DataJointError
            If a transaction is already in progress.
        """
        if self.in_transaction:
            raise errors.DataJointError("Nested connections are not supported.")
        self.query(self.adapter.start_transaction_sql())
        self._in_transaction = True
        logger.debug("Transaction started")

    def cancel_transaction(self) -> None:
        """Cancel the current transaction and roll back all changes."""
        self.query(self.adapter.rollback_sql())
        self._in_transaction = False
        logger.debug("Transaction cancelled. Rolling back ...")

    def commit_transaction(self) -> None:
        """
        Commit all changes and close the transaction.

        Raises
        ------
        DataJointError
            If the database rolled the transaction back instead. PostgreSQL and
            DuckDB do this, without an error, when an earlier statement of the transaction
            failed, even if the caller caught that error.
        """
        cursor = self.query(self.adapter.commit_sql())
        self._in_transaction = False
        if getattr(cursor, "statusmessage", None) == "ROLLBACK":
            raise errors.DataJointError(
                "The transaction was not committed: an earlier statement in it failed, so the database rolled back "
                "all of its changes. On PostgreSQL and DuckDB, a transaction cannot continue after a failed statement, "
                "even if the error was caught."
            )
        logger.debug("Transaction committed and closed.")

    # -------- context manager for transactions
    @property
    @contextmanager
    def transaction(self):
        """
        Context manager for transactions.

        Opens a transaction and automatically commits on success or rolls back
        on exception.

        Yields
        ------
        Connection
            This connection object.

        Examples
        --------
        >>> with dj.conn().transaction:
        ...     # All operations here are in one transaction
        ...     table.insert(data)
        """
        try:
            self.start_transaction()
            yield self
        except:
            self.cancel_transaction()
            raise
        else:
            self.commit_transaction()
