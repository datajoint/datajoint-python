"""
DataJoint configuration system using pydantic-settings.

This module provides strongly-typed configuration with automatic loading
from environment variables, secrets directories, and JSON config files.

Configuration sources (highest precedence first):

1. Runtime assignment (``dj.config[...] = ...``)
2. Environment variables (``DJ_*``)
3. Project config file (``datajoint.json``, searched recursively up to ``.git/.hg``)
4. Secrets directories (``.secrets/`` in project, ``/run/secrets/datajoint/``)
5. Built-in defaults

A value set by a higher source is not overridden by a lower one. In particular
``datajoint.json`` takes precedence over ``.secrets/``: the secrets directory
only supplies values the config file and environment leave unset.

The search for ``datajoint.json`` and ``.secrets/`` skips, with a warning, a
file or directory owned by another user (other than root) that anyone on the
machine could have placed there: one in a world-writable directory such as
``/tmp``, or below a world-writable directory that lacks the sticky bit. Files
in a shared project directory (e.g. a group directory under a sticky
``/scratch``) are still used. To use a skipped file, name it explicitly:
``dj.config.load(path)`` or the ``DJ_CONFIG_FILE`` environment variable.
``DJ_IGNORE_CONFIG_FILE=true`` turns the search off.

Examples
--------
>>> import datajoint as dj
>>> dj.config.database.host
'localhost'
>>> dj.config.database.backend  # PostgreSQL is the default; set 'mysql' for a MySQL server
'postgresql'
>>> dj.config.database.port  # Follows the backend unless set: 5432 for PostgreSQL, 3306 for MySQL
5432
>>> with dj.config.override(safemode=False):
...     # dangerous operations here
...     pass

Project structure::

    myproject/
    ├── .git/
    ├── datajoint.json      # Project config (commit this)
    ├── .secrets/           # Local secrets (gitignore this)
    │   ├── database.password
    │   └── stores.main.secret_key   # one file per setting: database.* or stores.<name>.<attr>
    └── src/
        └── analysis.py     # Config found via parent search
"""

from __future__ import annotations

import copy
import json
import logging
import os
import re
import stat
import warnings
from contextlib import contextmanager
from enum import Enum
from pathlib import Path
from typing import Any, Iterable, Iterator, Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from .errors import DataJointError

# An amount of memory in the units DuckDB reads (decimal: B, KB, MB, GB, TB, also
# written K, M, G, T or kilobytes, megabytes, ...; binary: KiB, MiB, GiB, TiB), or
# a share of the machine's memory
_MEMORY_LIMIT = re.compile(
    r"((?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?)\s*" r"(%|b|bytes?|[kmgt]b?|[kmgt]ib|(?:kilo|mega|giga|tera)bytes?)",
    re.IGNORECASE,
)

CONFIG_FILENAME = "datajoint.json"
SECRETS_DIRNAME = ".secrets"
SYSTEM_SECRETS_DIR = Path("/run/secrets/datajoint")
CONFIG_FILE_ENV_VAR = "DJ_CONFIG_FILE"
DEFAULT_SUBFOLDING = (2, 2)

#: Table roles by SQL name prefix. ``manual``, ``imported`` and ``computed`` are
#: aliases of ``entry``, ``ingest`` and ``compute`` (``Role.manual is Role.entry``),
#: matching the tier aliases ``dj.Manual``, ``dj.Imported`` and ``dj.Computed``.
Role = Enum(
    "Role",
    [
        ("entry", 1),
        ("lookup", 2),
        ("ingest", 3),
        ("compute", 4),
        ("job", 5),
        ("manual", 1),
        ("imported", 3),
        ("computed", 4),
    ],
)
role_to_prefix = {
    Role.entry: "",
    Role.lookup: "#",
    Role.ingest: "_",
    Role.compute: "__",
    Role.job: "~",
}
prefix_to_role = dict(zip(role_to_prefix.values(), role_to_prefix))

logger = logging.getLogger(__name__.split(".")[0])


_SECRETS_HINT = " Supply its values through environment variables instead."
_CONFIG_HINT = " To use it, pass its path to dj.config.load() or set " + CONFIG_FILE_ENV_VAR + "."


def _is_foreign(uid: int) -> bool:
    """True if ``uid`` is neither the effective user nor root."""
    return uid not in (os.geteuid(), 0)


def _note_foreign_file_used(path: Path, uid: int) -> None:
    """Say at info level that a file found by searching, owned by another user, is used."""
    logger.info(f"Using {path}, owned by another user (uid {uid}).")


def _open_location(directory: Path) -> Path | None:
    """
    Find a directory that lets any user create or replace entries in ``directory``.

    That is ``directory`` itself if it is world-writable (sticky or not), or an
    ancestor that is world-writable without the sticky bit. A world-writable
    ancestor with the sticky bit (``/tmp``, ``/scratch``) does not count: other
    users cannot rename or remove the entries below it that they do not own.

    Returns
    -------
    Path or None
        The directory that makes the location writable by all users, or None.
    """
    for location in (directory, *directory.parents):
        try:
            mode = os.stat(location).st_mode
        except OSError:
            continue
        if mode & stat.S_IWOTH and (location == directory or not mode & stat.S_ISVTX):
            return location
    return None


def _reject_foreign(path: Path, uid: int, directories: Iterable[Path], hint: str) -> bool:
    """
    Decide whether a path owned by another user is ignored, and say so if it is.

    The path is ignored if any of ``directories`` (where it was found, and
    where it resolves to) is a location any user can write
    (see ``_open_location``).
    """
    for directory in dict.fromkeys(directories):
        location = _open_location(directory)
        if location is not None:
            # Both a log record and a warning: a logging setup that hides warnings
            # would otherwise leave no trace of why the settings were not applied.
            message = (
                f"Ignoring {path}: it is owned by another user (uid {uid}) and {location} is writable by all users.{hint}"
            )
            logger.warning(message)
            warnings.warn(message, UserWarning, stacklevel=2)
            return True
    return False


def _read_found_file(path: Path, hint: str = "") -> str | None:
    """
    Read a config or secret file found by searching, if it may be used.

    A file owned by the current user or by root is read. A file owned by another
    user is read only if the directory it was found in, or the one it resolves
    to, is not a location any user can write (see ``_open_location``); a shared
    project directory qualifies, ``/tmp`` does not. A symbolic link owned by
    another user is judged the same way. The ownership check uses the open file
    descriptor, and the contents are read from that descriptor. A world-writable
    file that is read produces a warning.

    Platforms without POSIX ownership (``os.geteuid`` absent, e.g. Windows) read
    every file. Ownership is compared with the effective user ID. Using a file
    owned by another user is logged at info level.

    Parameters
    ----------
    path : Path
        File found by the search.
    hint : str, optional
        Advice appended to the warning when the file is ignored.

    Returns
    -------
    str or None
        File contents, or None if the file is missing, not a regular file, or
        ignored.
    """
    if not hasattr(os, "geteuid"):
        try:
            return path.read_text()
        except OSError:
            return None

    found_in = path.absolute().parent
    try:
        link_st = os.lstat(path)
    except OSError:
        return None
    if stat.S_ISLNK(link_st.st_mode) and _is_foreign(link_st.st_uid):
        if _reject_foreign(path, link_st.st_uid, [found_in], hint):
            return None

    resolved = Path(os.path.realpath(path))
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(resolved, flags)
    except FileNotFoundError:
        return None
    except OSError as e:
        logger.warning(f"Could not read {path}: {e}")
        return None
    with os.fdopen(fd) as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode):
            return None
        if _is_foreign(st.st_uid):
            if _reject_foreign(path, st.st_uid, [found_in, resolved.parent], hint):
                return None
            _note_foreign_file_used(path, st.st_uid)
        if st.st_mode & stat.S_IWOTH:
            logger.warning(f"{path} is writable by all users; restrict its permissions (e.g. chmod o-w).")
        return f.read()


def _use_found_dir(path: Path, hint: str = "") -> bool:
    """
    Decide whether a secrets directory found by searching may be used.

    The rules of ``_read_found_file`` apply to the directory. The files in a
    directory that is used are each checked again when read. For that reason a
    world-writable directory with the sticky bit (such as a Kubernetes secret
    volume) produces no warning; one without it does.
    """
    if not hasattr(os, "geteuid"):
        return path.is_dir()
    found_in = path.absolute().parent
    try:
        link_st = os.lstat(path)
        st = os.stat(path)
    except OSError:
        return False
    if not stat.S_ISDIR(st.st_mode):
        return False
    if stat.S_ISLNK(link_st.st_mode) and _is_foreign(link_st.st_uid):
        if _reject_foreign(path, link_st.st_uid, [found_in], hint):
            return False
    if _is_foreign(st.st_uid):
        if _reject_foreign(path, st.st_uid, [found_in, Path(os.path.realpath(path)).parent], hint):
            return False
        _note_foreign_file_used(path, st.st_uid)
    if st.st_mode & stat.S_IWOTH and not st.st_mode & stat.S_ISVTX:
        logger.warning(f"{path} is writable by all users; restrict its permissions (e.g. chmod o-w).")
    return True


def _search_config_file(start: Path | None = None) -> tuple[Path | None, str | None]:
    """
    Search for datajoint.json and read it.

    Returns
    -------
    tuple
        ``(path, text)``: ``(None, None)`` if no file was found, ``(path, None)``
        if the file found was ignored (see ``_read_found_file``), otherwise the
        path and its contents.
    """
    current = (start or Path.cwd()).resolve()

    while True:
        config_path = current / CONFIG_FILENAME
        if config_path.is_file():
            return config_path, _read_found_file(config_path, _CONFIG_HINT)

        # Stop at project/repo root
        if (current / ".git").exists() or (current / ".hg").exists():
            return None, None

        # Stop at filesystem root
        if current == current.parent:
            return None, None

        current = current.parent


def find_config_file(start: Path | None = None) -> Path | None:
    """
    Search for datajoint.json in current and parent directories.

    Searches upward from ``start`` until finding the config file or hitting
    a project boundary (``.git``, ``.hg``) or filesystem root. A file that
    another user could have placed there ends the search without a result:
    one owned by another user (not root) in a world-writable directory such as
    ``/tmp``, or below a world-writable directory without the sticky bit.

    Parameters
    ----------
    start : Path, optional
        Directory to start search from. Defaults to current working directory.

    Returns
    -------
    Path or None
        Path to config file if found, None otherwise.
    """
    config_path, text = _search_config_file(start)
    return config_path if text is not None else None


def find_secrets_dir(config_path: Path | None = None) -> Path | None:
    """
    Find the secrets directory.

    Priority:

    1. ``.secrets/`` in same directory as datajoint.json (project secrets)
    2. ``/run/secrets/datajoint/`` (Docker/Kubernetes secrets)

    A directory that another user could have placed there is not used, under
    the same rule as ``find_config_file``.

    Parameters
    ----------
    config_path : Path, optional
        Path to datajoint.json if found.

    Returns
    -------
    Path or None
        Path to secrets directory if found, None otherwise.
    """
    # Check project secrets directory (next to config file)
    if config_path is not None:
        project_secrets = config_path.parent / SECRETS_DIRNAME
        if project_secrets.is_dir() and _use_found_dir(project_secrets, _SECRETS_HINT):
            return project_secrets

    # Check system secrets directory (Docker/Kubernetes)
    if SYSTEM_SECRETS_DIR.is_dir():
        return SYSTEM_SECRETS_DIR if _use_found_dir(SYSTEM_SECRETS_DIR, _SECRETS_HINT) else None

    return None


def read_secret_file(secrets_dir: Path | None, name: str) -> str | None:
    """
    Read a secret value from a file in the secrets directory.

    A file that another user could have placed there is ignored, under the
    same rule as ``find_config_file``.

    Parameters
    ----------
    secrets_dir : Path or None
        Path to secrets directory.
    name : str
        Name of the secret file (e.g., ``'database.password'``).

    Returns
    -------
    str or None
        Secret value as string, or None if not found.
    """
    if secrets_dir is None:
        return None

    value = _read_found_file(secrets_dir / name, _SECRETS_HINT)
    return value.strip() if value is not None else None


VALID_BACKENDS = ("mysql", "postgresql", "duckdb")

# Default port of each backend, used when no port is set. An in-memory database has none.
DEFAULT_PORTS = {"mysql": 3306, "postgresql": 5432}


class DuckDBSettings(BaseSettings):
    """
    Resource settings of the in-memory backend (``database.duckdb.*``).

    Each is read when an in-memory connection opens and cannot change afterwards.
    None (the default) keeps DuckDB's own default. The servers ignore them.
    """

    model_config = SettingsConfigDict(
        env_prefix="DJ_DUCKDB_",
        case_sensitive=False,
        extra="forbid",
        validate_assignment=True,
    )

    memory_limit: str | None = Field(
        default=None,
        description=(
            "The most memory a database may use, such as '4GB', '512MiB', or '50%' of the machine's "
            "memory. None (default) keeps DuckDB's default of 80%."
        ),
    )
    threads: int | None = Field(
        default=None,
        ge=1,
        description="The number of worker threads of a database. None (default) keeps DuckDB's default, one per CPU core.",
    )
    temp_directory: str | None = Field(
        default=None,
        min_length=1,
        description=(
            "The directory where data larger than memory spills. None (default) keeps DuckDB's "
            "default, '.tmp' in the current working directory."
        ),
    )

    @field_validator("memory_limit")
    @classmethod
    def _check_memory_limit(cls, value: str | None) -> str | None:
        if value is not None:
            value = value.strip()
            match = _MEMORY_LIMIT.fullmatch(value)
            if not match or float(match[1]) <= 0:
                raise ValueError(
                    f"database.duckdb.memory_limit must be a positive amount with a unit, such as '4GB', "
                    f"'512MiB', or '50%'; got {value!r}"
                )
            if match[2] == "%" and float(match[1]) > 100:
                raise ValueError(f"database.duckdb.memory_limit cannot exceed 100%; got {value!r}")
        return value


class DatabaseSettings(BaseSettings):
    """Database connection settings."""

    model_config = SettingsConfigDict(
        env_prefix="DJ_",
        case_sensitive=False,
        extra="forbid",
        validate_assignment=True,
    )

    host: str = Field(default="localhost", validation_alias="DJ_HOST")
    user: str | None = Field(default=None, validation_alias="DJ_USER")
    password: SecretStr | None = Field(default=None, validation_alias="DJ_PASS")
    backend: Literal["mysql", "postgresql", "duckdb"] = Field(
        default="postgresql",
        validation_alias="DJ_BACKEND",
        description=(
            "Database backend: 'postgresql' (default), 'mysql', or 'duckdb' (an in-memory database inside the "
            "process, which uses no host, port, user, password, use_tls, name, or reconnect setting)"
        ),
    )
    port: int | None = Field(
        default=None,
        validation_alias="DJ_PORT",
        description="Database port. Defaults to the backend's port: 5432 for PostgreSQL, 3306 for MySQL. "
        "Port 3306 with the backend not set raises an error on connecting; set the backend explicitly.",
    )
    name: str | None = Field(
        default=None,
        validation_alias="DJ_DATABASE_NAME",
        description="Database name for PostgreSQL connections. Defaults to 'postgres' if not set.",
    )
    reconnect: bool = True
    use_tls: bool | None = Field(default=None, validation_alias="DJ_USE_TLS")
    database_prefix: str = Field(
        default="",
        validation_alias="DJ_DATABASE_PREFIX",
        description="Deprecated; will be removed in DataJoint 2.5. Not applied to schema names. "
        "Give each project its own PostgreSQL database (database.name) or MySQL server instead.",
    )
    create_tables: bool = Field(
        default=True,
        validation_alias="DJ_CREATE_TABLES",
        description="Default for Schema create_tables parameter. "
        "Set to False for production mode to prevent automatic table creation.",
    )

    duckdb: DuckDBSettings = Field(
        default_factory=DuckDBSettings,
        description="Settings of the in-memory backend (database.backend = 'duckdb').",
    )

    @model_validator(mode="before")
    @classmethod
    def ignore_empty_backend_env(cls, data: Any) -> Any:
        """
        Treat an empty ``DJ_BACKEND`` as not set, so the backend stays at its default.

        An empty variable leaves ``backend`` out of the fields set, as if
        ``DJ_BACKEND`` were absent; the port check on connecting then still
        applies.
        """
        if not isinstance(data, dict):
            return data
        empty = [
            key
            for key, value in data.items()
            if isinstance(key, str) and key.lower() == "dj_backend" and isinstance(value, str) and not value.strip()
        ]
        return {key: value for key, value in data.items() if key not in empty} if empty else data

    @field_validator("backend", mode="before")
    @classmethod
    def normalize_backend(cls, value: Any) -> Any:
        """
        Accept the backend name in any case; refuse any other value with the valid names.

        Raises
        ------
        DataJointError
            If the value is not one of ``VALID_BACKENDS`` (in any case).
        """
        if isinstance(value, str) and value.strip().lower() in VALID_BACKENDS:
            return value.strip().lower()
        raise DataJointError(
            f"Invalid database backend {value!r} (database.backend, DJ_BACKEND). "
            f"Valid values: {', '.join(repr(b) for b in VALID_BACKENDS)}."
        )

    @model_validator(mode="after")
    def set_default_port_from_backend(self) -> "DatabaseSettings":
        """
        Use the backend's default port unless a port was set explicitly.

        The validator also runs when a setting is assigned, so a port that was
        not set follows later changes of the backend (for example
        ``backend: "mysql"`` in ``datajoint.json``). Setting the port to None
        returns it to the backend's default.

        The backend is never inferred from the port. A port of 3306 with the
        backend not set is refused when a connection is made, not here: the
        settings are assigned one at a time (from ``datajoint.json`` or by
        ``dj.config[...]``), so the port may legitimately be set before the
        backend.
        """
        if self.port is None:
            self.model_fields_set.discard("port")
        if "port" not in self.model_fields_set:
            # Write the derived port directly so that it is not recorded as set explicitly.
            self.__dict__["port"] = DEFAULT_PORTS.get(self.backend)
        return self


class ConnectionSettings(BaseSettings):
    """Connection behavior settings."""

    model_config = SettingsConfigDict(extra="forbid", validate_assignment=True)

    charset: str = ""  # pymysql uses '' as default


class DisplaySettings(BaseSettings):
    """Display and preview settings."""

    model_config = SettingsConfigDict(extra="forbid", validate_assignment=True)

    limit: int = 12
    width: int = 14
    show_tuple_count: bool = True
    diagram_direction: Literal["TB", "LR"] = Field(
        default="LR",
        validation_alias="DJ_DIAGRAM_DIRECTION",
        description="Default diagram layout direction: 'TB' (top-to-bottom) or 'LR' (left-to-right)",
    )
    diagram_theme: Literal["light", "dark", "auto"] = Field(
        default="auto",
        validation_alias="DJ_DIAGRAM_THEME",
        description=(
            "Default diagram color theme: 'auto' (single SVG that adapts to the viewer's light/dark "
            "mode; default), 'light', or 'dark' (dark background with adjusted palette)"
        ),
    )
    diagram_fontname: str = Field(
        default="Helvetica",
        min_length=1,
        validation_alias="DJ_DIAGRAM_FONTNAME",
        description=(
            "Typeface of node and schema labels in Graphviz diagrams (default 'Helvetica'). Graphviz sizes "
            "nodes with the face it finds on the rendering machine, so a face that machine lacks changes "
            "the layout. Set it only where the face is installed. Mermaid output names no typeface."
        ),
    )


class StoresSettings(BaseSettings):
    """
    Unified object storage configuration.

    Stores configuration supports both hash-addressed and schema-addressed storage
    using the same named stores with _hash and _schema sections.
    """

    model_config = SettingsConfigDict(
        case_sensitive=False,
        extra="allow",  # Allow dynamic store names
        validate_assignment=True,
    )

    default: str | None = Field(default=None, description="Name of the default store")

    # Named stores are added dynamically as stores.<name>.*
    # Structure: stores.<name>.protocol, stores.<name>.location, etc.


class JobsSettings(BaseSettings):
    """Job queue configuration for AutoPopulate 2.0."""

    model_config = SettingsConfigDict(
        env_prefix="DJ_JOBS_",
        case_sensitive=False,
        extra="forbid",
        validate_assignment=True,
    )

    auto_refresh: bool = Field(default=True, description="Auto-refresh jobs queue on populate")
    keep_completed: bool = Field(default=False, description="Keep success records in jobs table")
    stale_timeout: int = Field(
        default=3600,
        ge=0,
        description="Grace period in seconds before refresh() removes a job whose key is no longer in key_source. "
        "0 means no grace period: such jobs are removed on the next refresh.",
    )
    # the attribute that stores it is an int8
    default_priority: int = Field(default=5, ge=0, le=127, description="Default priority for new jobs (lower = more urgent)")
    version_method: Literal["git", "none"] | None = Field(
        default=None, description="Method to obtain version: 'git' (commit hash), 'none' (empty), or None (disabled)"
    )
    allow_new_pk_fields_in_computed_tables: bool = Field(
        default=False,
        description="Allow native (non-FK) primary key fields in Ingest and Compute tables "
        "(dj.Imported and dj.Computed). "
        "When True, bypasses the FK-only PK validation. Job granularity will be degraded for such tables.",
    )
    add_job_metadata: bool = Field(
        default=False,
        description="Add hidden job metadata attributes (_job_start_time, _job_duration, _job_version) "
        "to Ingest and Compute tables during declaration. Tables created without this setting "
        "will not receive metadata updates during populate.",
    )


class BlobSettings(BaseSettings):
    """Limits applied when blobs are read."""

    model_config = SettingsConfigDict(
        env_prefix="DJ_BLOB_",
        case_sensitive=False,
        extra="forbid",
        validate_assignment=True,
    )

    max_decompressed_size: int | None = Field(
        default=None,
        ge=0,
        description="Refuse a compressed blob whose recorded uncompressed size exceeds this many bytes, "
        "before decompressing it. None (default): no limit. *New in 2.3.7.*",
    )


class ProvenanceSettings(BaseSettings):
    """Extrinsic provenance capture at pipeline entry points."""

    model_config = SettingsConfigDict(
        env_prefix="DJ_PROVENANCE_",
        case_sensitive=False,
        extra="forbid",
        validate_assignment=True,
    )

    capture: bool = Field(
        default=False,
        description="Add the hidden `_prov` attribute to Entry (dj.Manual) tables at declaration "
        "and fill it on insert. Off by default, matching jobs.add_job_metadata: enabling it changes "
        "the DDL of every Entry table declared afterwards, which is a deployment's decision rather "
        "than a library default. Tables declared while this is False never receive the column; "
        "use datajoint.deploy.add_prov_column to add it to an existing table.",
    )
    source: dict[str, Any] = Field(
        default_factory=dict,
        description="External source identity recorded on every row this process enters, e.g. "
        "{'system': 'PyRat', 'endpoint': 'https://...'}. Set per deployment via "
        "DJ_PROVENANCE_SOURCE (as JSON), the config file, or the secrets directory. "
        "No author supplies this at the insert call site.",
    )

    @field_validator("source")
    @classmethod
    def _source_must_be_json_serializable(cls, value: dict) -> dict:
        """Reject a source that cannot be recorded, at the point it is set.

        Every insert into an Entry table serializes this. Without the check the
        failure surfaces from inside an unrelated insert, naming neither
        provenance nor the setting responsible.
        """
        try:
            json.dumps(value, default=str)
        except (TypeError, ValueError) as error:
            raise ValueError(
                f"provenance.source must be JSON-serializable; it is recorded on every row "
                f"entering an Entry table. {error.__class__.__name__}: {error}"
            ) from error
        return value


class GcSettings(BaseSettings):
    """Garbage collection of object-store files."""

    model_config = SettingsConfigDict(
        env_prefix="DJ_GC_",
        case_sensitive=False,
        extra="forbid",
        validate_assignment=True,
    )

    grace_seconds: int = Field(
        default=604800,
        ge=0,
        description="Default grace period, in seconds, for GarbageCollector.purge() and collect(): a file "
        "labeled as unreferenced is deleted only once its label is this old. Also the age at which a "
        "temporary file left by an interrupted local-store write counts as abandoned. It must exceed "
        "the longest write to the store, from the start of the transaction that writes a row to its "
        "commit. Default 7 days. *New in 2.4.*",
    )


class Config(BaseSettings):
    """
    Main DataJoint configuration.

    Settings are loaded from (in priority order):

    1. Environment variables (``DJ_*``)
    2. Secrets directory (``.secrets/`` or ``/run/secrets/datajoint/``)
    3. Config file (``datajoint.json``, searched in parent directories)
    4. Default values

    Examples
    --------
    Access settings via attributes:

    >>> config.database.host
    >>> config.safemode

    Override temporarily with context manager:

    >>> with config.override(safemode=False):
    ...     pass
    """

    model_config = SettingsConfigDict(
        env_prefix="DJ_",
        case_sensitive=False,
        extra="forbid",
        validate_assignment=True,
    )

    # Nested settings groups
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    connection: ConnectionSettings = Field(default_factory=ConnectionSettings)
    display: DisplaySettings = Field(default_factory=DisplaySettings)
    jobs: JobsSettings = Field(default_factory=JobsSettings)
    provenance: ProvenanceSettings = Field(default_factory=ProvenanceSettings)
    blob: BlobSettings = Field(default_factory=BlobSettings)
    gc: GcSettings = Field(default_factory=GcSettings)

    # Unified stores configuration (replaces external and object_storage)
    # ``validation_alias`` redirects pydantic-settings' env source away from the
    # natural ``DJ_STORES`` so it doesn't auto-parse on Config() construction.
    # ``DJ_STORES`` is handled by ``_apply_stores_env`` after the config file
    # load so env-var precedence is honored. *New in 2.2.3.*
    stores: dict[str, Any] = Field(
        default_factory=dict,
        validation_alias="_DJ_STORES_PYDANTIC_DISABLED",
        description="Unified object storage configuration. "
        "Use stores.default to designate default store. "
        "Configure named stores as stores.<name>.protocol, stores.<name>.location, etc. "
        "Set via DJ_STORES (JSON object) or in datajoint.json. *New in 2.2.3* for "
        "DJ_STORES env-var support.",
    )

    # Top-level settings
    loglevel: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(default="INFO", validation_alias="DJ_LOG_LEVEL")
    safemode: bool = True

    prune_subqueries: bool = Field(
        default=True,
        validation_alias="DJ_PRUNE_SUBQUERIES",
        description="If True (default), nested subqueries select only the attributes their enclosing query uses "
        "(the primary key plus any attribute it names). Avoids carrying unused columns, such as blobs, "
        "through subqueries the database materializes (ORDER BY/LIMIT, GROUP BY, UNION). Set to False "
        "to render every nested subquery with all of its attributes, as before 2.4. Read when the SQL "
        "is generated, so it also applies to expressions built earlier, except for subqueries inside "
        "restrictions, whose SQL is fixed when the restriction is applied. *New in 2.4*.",
    )

    ignore_config_file: bool = Field(
        default=False,
        validation_alias="DJ_IGNORE_CONFIG_FILE",
        description="If True, skip loading datajoint.json and the secrets directory. "
        "Intended for env-var-only deployments (e.g. the DataJoint platform). "
        "*New in 2.2.3.*",
    )

    # Cache path for query results
    query_cache: Path | None = None

    # Download path for attachments and filepaths
    download_path: str = "."

    allow_filepath_outside_store: bool = Field(
        default=False,
        description="If True, <filepath@store> values may point outside the store location "
        "(absolute paths outside a file store's location, or paths with '..' components). "
        "By default such paths are rejected on insert and on access. Enable only for "
        "trusted data whose references deliberately point elsewhere, such as rows "
        "migrated from DataJoint 0.14. Set via DJ_ALLOW_FILEPATH_OUTSIDE_STORE.",
    )

    # Internal: track where config was loaded from
    _config_path: Path | None = None
    _secrets_dir: Path | None = None

    @field_validator("loglevel", mode="before")
    @classmethod
    def upper_case_loglevel(cls, v: Any) -> Any:
        """Accept a log level in any case, as ``DJ_LOG_LEVEL=error``."""
        return v.upper() if isinstance(v, str) else v

    @field_validator("loglevel", mode="after")
    @classmethod
    def set_logger_level(cls, v: str) -> str:
        """Update logger level when loglevel changes."""
        logger.setLevel(v)
        return v

    @field_validator("query_cache", mode="before")
    @classmethod
    def convert_path(cls, v: Any) -> Path | None:
        """Convert string paths to Path objects."""
        if v is None:
            return None
        return Path(v) if not isinstance(v, Path) else v

    def resolve_store_name(self, store: str | None = None, *, use_filepath_default: bool = False) -> str:
        """
        Name the configured store that a store reference resolves to.

        An empty or missing name means the default store: ``stores.default``,
        or ``stores.filepath_default`` for filepath references. Codecs record
        the resolved name in their metadata, so a stored object stays tied to
        the store it was written to even if the default is later re-pointed.

        Parameters
        ----------
        store : str, optional
            Store name as declared. ``""`` (the bare ``@`` form) and None both
            mean the default store.
        use_filepath_default : bool, optional
            If True, resolve the default to stores.filepath_default instead of
            stores.default. Default: False.

        Returns
        -------
        str
            Name of a key in ``stores``.

        Raises
        ------
        DataJointError
            If the default store is needed but not configured.
        """
        if store:
            return store
        # An empty name is the bare ``@`` form (``<npy@>``, ``<object@>``, ...),
        # which the declaration keeps as "" so the codec can tell "store
        # requested" from "no store"; it means the default store.
        if use_filepath_default:
            # Filepath references use separate default (not part of OAS)
            if "filepath_default" not in self.stores:
                raise DataJointError(
                    "stores.filepath_default is not configured. "
                    "Set stores.filepath_default or specify store explicitly with <filepath@store>"
                )
            store = self.stores["filepath_default"]
        else:
            # Integrated storage (hash, schema) uses stores.default
            if "default" not in self.stores:
                raise DataJointError("stores.default is not configured")
            store = self.stores["default"]

        if not isinstance(store, str):
            default_key = "filepath_default" if use_filepath_default else "default"
            raise DataJointError(f"stores.{default_key} must be a string")
        return store

    def get_store_spec(self, store: str | None = None, *, use_filepath_default: bool = False) -> dict[str, Any]:
        """
        Get configuration for a storage store.

        Parameters
        ----------
        store : str, optional
            Name of the store to retrieve. If None, uses the appropriate default.
        use_filepath_default : bool, optional
            If True and store is None, uses stores.filepath_default instead of
            stores.default. Use for filepath references which are not part of OAS.
            Default: False (use stores.default for integrated storage).

        Returns
        -------
        dict[str, Any]
            Store configuration dict with validated fields.

        Raises
        ------
        DataJointError
            If store is not configured or has invalid config.
        """
        store = self.resolve_store_name(store, use_filepath_default=use_filepath_default)

        # Check store exists
        if store not in self.stores:
            raise DataJointError(f"Storage '{store}' is requested but not configured in stores")

        spec = dict(self.stores[store])

        self._apply_common_store_defaults(spec)

        # Validate protocol
        protocol = spec.get("protocol", "").lower()
        supported_protocols = ("file", "s3", "gcs", "azure")
        if protocol not in supported_protocols:
            from .storage_adapter import get_storage_adapter

            adapter = get_storage_adapter(protocol)
            if adapter is None:
                raise DataJointError(
                    f'Unknown protocol "{protocol}" in config.stores["{store}"]. '
                    f"Built-in: {', '.join(supported_protocols)}. "
                    f"Install a plugin package for additional protocols."
                )
            adapter.validate_spec(spec)
            self._validate_prefix_separation(
                store_name=store,
                hash_prefix=spec.get("hash_prefix"),
                schema_prefix=spec.get("schema_prefix"),
                filepath_prefix=spec.get("filepath_prefix"),
            )
            return spec

        # Set protocol-specific defaults
        if protocol == "s3":
            spec.setdefault("secure", True)  # HTTPS by default for S3

        # Define required and allowed keys by protocol
        required_keys: dict[str, tuple[str, ...]] = {
            "file": ("protocol", "location"),
            "s3": ("protocol", "endpoint", "bucket", "location"),
            "gcs": ("protocol", "bucket", "location"),
            "azure": ("protocol", "container", "location"),
        }
        allowed_keys: dict[str, tuple[str, ...]] = {
            "file": (
                "protocol",
                "location",
                "subfolding",
                "partition_pattern",
                "token_length",
                "hash_prefix",
                "schema_prefix",
                "filepath_prefix",
                "stage",
            ),
            "s3": (
                "protocol",
                "endpoint",
                "bucket",
                "access_key",
                "secret_key",
                "location",
                "secure",
                "subfolding",
                "partition_pattern",
                "token_length",
                "hash_prefix",
                "schema_prefix",
                "filepath_prefix",
                "stage",
                "proxy_server",
            ),
            "gcs": (
                "protocol",
                "bucket",
                "location",
                "token",
                "project",
                "subfolding",
                "partition_pattern",
                "token_length",
                "hash_prefix",
                "schema_prefix",
                "filepath_prefix",
                "stage",
            ),
            "azure": (
                "protocol",
                "container",
                "location",
                "account_name",
                "account_key",
                "connection_string",
                "subfolding",
                "partition_pattern",
                "token_length",
                "hash_prefix",
                "schema_prefix",
                "filepath_prefix",
                "stage",
            ),
        }

        # Check required keys
        missing = [k for k in required_keys[protocol] if k not in spec]
        if missing:
            raise DataJointError(f'config.stores["{store}"] is missing: {", ".join(missing)}')

        # Check for invalid keys
        invalid = [k for k in spec if k not in allowed_keys[protocol]]
        if invalid:
            raise DataJointError(f'Invalid key(s) in config.stores["{store}"]: {", ".join(invalid)}')

        # Validate prefix separation to prevent overlap
        self._validate_prefix_separation(
            store_name=store,
            hash_prefix=spec.get("hash_prefix"),
            schema_prefix=spec.get("schema_prefix"),
            filepath_prefix=spec.get("filepath_prefix"),
        )

        return spec

    def _validate_prefix_separation(
        self,
        store_name: str,
        hash_prefix: str | None,
        schema_prefix: str | None,
        filepath_prefix: str | None,
    ) -> None:
        """
        Validate that storage section prefixes don't overlap.

        These keys **control the store layout** (see
        how-to/configure-storage in the documentation): ``hash_prefix``
        (default ``_hash``) is where hash-addressed objects are written and
        scanned; ``schema_prefix`` (default ``_schema``) is where
        schema-addressed objects are written; ``filepath_prefix`` (default
        unrestricted) is the namespace ``<filepath@>`` paths must stay in.
        Writers, garbage collection, and ``<filepath@>`` validation all
        consume the same values, so the sections may be relocated per store
        without the components drifting apart. Changing a prefix on a store
        that already holds data is not recommended: existing objects remain
        readable (their metadata stores full paths) but reclamation scans
        only the currently configured sections.

        Parameters
        ----------
        store_name : str
            Name of the store being validated (for error messages).
        hash_prefix : str or None
            Prefix for hash-addressed storage.
        schema_prefix : str or None
            Prefix for schema-addressed storage.
        filepath_prefix : str or None
            Prefix for filepath storage (None means unrestricted).

        Raises
        ------
        DataJointError
            If any prefixes overlap (one is a parent/child of another).
        """
        # Collect non-null prefixes with their names
        prefixes = []
        if hash_prefix:
            prefixes.append(("hash_prefix", hash_prefix))
        if schema_prefix:
            prefixes.append(("schema_prefix", schema_prefix))
        if filepath_prefix:
            prefixes.append(("filepath_prefix", filepath_prefix))

        # Normalize prefixes: remove leading/trailing slashes, ensure trailing slash for comparison
        def normalize(p: str) -> str:
            return p.strip("/") + "/"

        normalized = [(name, normalize(prefix)) for name, prefix in prefixes]

        # Check each pair for overlap
        for i, (name1, p1) in enumerate(normalized):
            for j, (name2, p2) in enumerate(normalized[i + 1 :], start=i + 1):
                # Check if one prefix is a parent of another
                if p1.startswith(p2) or p2.startswith(p1):
                    raise DataJointError(
                        f'config.stores["{store_name}"]: {name1}="{prefixes[i][1]}" and '
                        f'{name2}="{prefixes[j][1]}" overlap. '
                        f"Storage section prefixes must be mutually exclusive."
                    )

    @staticmethod
    def _apply_common_store_defaults(spec: dict[str, Any]) -> None:
        """Apply defaults shared by every store protocol (built-in and plugin)."""
        spec.setdefault("subfolding", None)
        spec.setdefault("partition_pattern", None)
        spec.setdefault("token_length", 8)
        spec.setdefault("hash_prefix", "_hash")
        spec.setdefault("schema_prefix", "_schema")
        spec.setdefault("filepath_prefix", None)

    def load(self, filename: str | Path) -> None:
        """
        Load settings from a JSON file.

        Parameters
        ----------
        filename : str or Path
            Path to load configuration from.
        """
        filepath = Path(filename)
        if not filepath.exists():
            raise FileNotFoundError(f"Config file not found: {filepath}")

        with open(filepath) as f:
            text = f.read()

        self._load_text(text, filepath, log_level=logging.INFO)

    def _load_text(self, text: str, filepath: Path, log_level: int = logging.DEBUG) -> None:
        """
        Apply the JSON settings in ``text``, read from ``filepath``.

        The file's path is logged at ``log_level``: ``INFO`` for an explicit
        ``load()``, ``DEBUG`` for the file found at import, so that
        ``import datajoint`` prints nothing at the default level.
        """
        logger.log(log_level, f"Loading configuration from {filepath.absolute()}")
        self._update_from_flat_dict(json.loads(text))
        self._config_path = filepath

    def _update_from_flat_dict(self, data: dict[str, Any]) -> None:
        """
        Update settings from a dict (flat dot-notation or nested).

        Environment variables take precedence over config file values.
        If an env var is set for a setting, the file value is skipped.
        """
        for key, value in data.items():
            # Special handling for stores - accept nested dict directly
            if key == "stores" and isinstance(value, dict):
                # Merge stores dict
                for store_key, store_value in value.items():
                    self.stores[store_key] = store_value
                continue

            parts = key.split(".")
            if parts[0] == "stores" and len(parts) > 1:
                if len(parts) == 3:
                    # Handle stores.<name>.<attr> pattern
                    _, store_name, attr = parts
                    if store_name not in self.stores:
                        self.stores[store_name] = {}
                    self.stores[store_name][attr] = value
                continue
            self._apply_file_setting(parts, value)

    def _apply_file_setting(self, parts: list[str], value: Any) -> None:
        """
        Apply one config file value at the dot-notation path ``parts``.

        A dict given for a group of settings (``database``, ``database.duckdb``)
        is applied setting by setting. A setting whose environment variable is
        set keeps the environment's value. Unknown keys are ignored.
        """
        obj: Any = self
        for part in parts[:-1]:
            obj = getattr(obj, part, None)
            if not isinstance(obj, BaseSettings):
                return
        attr = parts[-1]
        if attr.startswith("_") or not hasattr(obj, attr):
            return
        if isinstance(value, dict) and isinstance(getattr(obj, attr), BaseSettings):
            for nested_key, nested_value in value.items():
                self._apply_file_setting([*parts, nested_key], nested_value)
            return
        if _is_set_by_env(".".join(parts)):
            return
        setattr(obj, attr, value)

    def _load_secrets(self, secrets_dir: Path) -> None:
        """Load secrets from a secrets directory."""
        self._secrets_dir = secrets_dir

        # Load database secrets
        db_user = read_secret_file(secrets_dir, "database.user")
        if db_user is not None and self.database.user is None:
            self.database.user = db_user
            logger.debug(f"Loaded database.user from {secrets_dir}")

        db_password = read_secret_file(secrets_dir, "database.password")
        if db_password is not None and self.database.password is None:
            self.database.password = db_password
            logger.debug(f"Loaded database.password from {secrets_dir}")

        # Load per-store secrets from any stores.<name>.<attr> file.
        # The attr name is recorded as-is on stores.<name>; this lets
        # plugin-registered adapters define their own secret fields
        # (e.g. a Bearer ``token`` for HTTP-based protocols) without
        # forcing AWS-style ``access_key`` / ``secret_key`` naming.
        if secrets_dir.is_dir():
            for secret_file in secrets_dir.iterdir():
                if not secret_file.is_file() or secret_file.name.startswith("."):
                    continue

                parts = secret_file.name.split(".")
                if len(parts) == 3 and parts[0] == "stores":
                    text = _read_found_file(secret_file, _SECRETS_HINT)
                    if text is None:
                        continue
                    store_name, attr = parts[1], parts[2]
                    value = text.strip()
                    # Initialize store dict if needed
                    if store_name not in self.stores:
                        self.stores[store_name] = {}
                    # Only set if not already present (config / env vars win)
                    if attr not in self.stores[store_name]:
                        self.stores[store_name][attr] = value
                        logger.debug(f"Loaded stores.{store_name}.{attr} from {secrets_dir}")

    def _apply_stores_env(self) -> None:
        """Replace ``self.stores`` from the ``DJ_STORES`` env var if set.

        ``DJ_STORES`` holds a JSON object in the same shape as the ``stores``
        block of ``datajoint.json``. This lets env-var-only deployments
        configure plugin-registered storage adapters with arbitrary attr
        names (e.g. a Bearer ``token`` field) without negotiating an env-var
        naming scheme per attr.

        *New in 2.2.3.*
        """
        raw = os.environ.get("DJ_STORES")
        if not raw:
            return
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as e:
            raise ValueError(f"DJ_STORES contains invalid JSON: {e}") from e
        if not isinstance(data, dict):
            raise ValueError(f"DJ_STORES must be a JSON object, got {type(data).__name__}")
        self.stores = data
        logger.debug("Loaded stores from DJ_STORES env var")

    @contextmanager
    def override(self, **kwargs: Any) -> Iterator["Config"]:
        """
        Temporarily override configuration values.

        Parameters
        ----------
        **kwargs : Any
            Settings to override. Use double underscore for nested settings
            (e.g., ``database__host="localhost"``).

        Yields
        ------
        Config
            The config instance with overridden values.

        Examples
        --------
        >>> with config.override(safemode=False, database__host="test"):
        ...     # config.safemode is False here
        ...     pass
        >>> # config.safemode is restored

        Notes
        -----
        On exit each overridden setting gets back its value and whether it was
        set explicitly. A setting that was not set before the block is not set
        after it, and a default derived from other settings (``database.port``
        from ``database.backend``) is derived again.
        """
        # key parts -> (settings object, original value, whether it was set explicitly)
        backup: dict[tuple[str, ...], tuple[Any, Any, bool]] = {}

        # Convert double underscore to nested access
        converted = {}
        for key, value in kwargs.items():
            if "__" in key:
                parts = key.split("__")
                converted[tuple(parts)] = value
            else:
                converted[(key,)] = value

        try:
            # Save originals and apply overrides
            for key_parts, value in converted.items():
                obj: Any = self
                for part in key_parts[:-1]:
                    obj = getattr(obj, part, None)
                attr = key_parts[-1]
                if obj is None or not hasattr(obj, attr):
                    continue
                if key_parts not in backup:
                    backup[key_parts] = (obj, copy.deepcopy(getattr(obj, attr)), attr in obj.model_fields_set)
                setattr(obj, attr, value)

            yield self

        finally:
            # Restore in reverse order, with the fields-set state: a setting that was not
            # set explicitly before the block gets its value back and is not set after it.
            for key_parts, (obj, original, was_set) in reversed(list(backup.items())):
                attr = key_parts[-1]
                if was_set:
                    setattr(obj, attr, original)
                    continue
                field = type(obj).model_fields.get(attr)
                # A field whose default is None may hold a value derived from other settings
                # (database.port from database.backend). Assigning None runs the validators,
                # which derive it again from the restored settings.
                setattr(obj, attr, None if field is not None and field.default is None else original)
                obj.model_fields_set.discard(attr)

    @staticmethod
    def save_template(
        path: str | Path = "datajoint.json",
        minimal: bool = True,
        create_secrets_dir: bool = True,
    ) -> Path:
        """
        Create a template datajoint.json configuration file.

        Credentials should NOT be stored in datajoint.json. Instead, use either:

        - Environment variables (``DJ_USER``, ``DJ_PASS``, ``DJ_HOST``,
          ``DJ_STORES`` for JSON-encoded store configs, etc.)
        - The ``.secrets/`` directory (created alongside datajoint.json)

        Set ``DJ_IGNORE_CONFIG_FILE=true`` to skip both ``datajoint.json`` and
        the secrets directory entirely (env-var-only configuration).

        The template selects the PostgreSQL backend and sets no port, so the
        port follows the backend: 5432 for PostgreSQL, 3306 for MySQL. For a
        MySQL server, set ``backend`` to ``"mysql"``. Add ``port`` only for a
        server on a non-default port; a port set in the file is used whatever
        the backend, including by ``dj.Connection(..., backend=...)``.

        Parameters
        ----------
        path : str or Path, optional
            Where to save the template. Default ``'datajoint.json'``.
        minimal : bool, optional
            If True (default), create minimal template with just database settings.
            If False, create full template with all available settings.
        create_secrets_dir : bool, optional
            If True (default), also create a ``.secrets/`` directory with
            template files for credentials.

        Returns
        -------
        Path
            Absolute path to the created config file.

        Raises
        ------
        FileExistsError
            If config file already exists (won't overwrite).

        Examples
        --------
        >>> import datajoint as dj
        >>> dj.config.save_template()  # Creates minimal template + .secrets/
        >>> dj.config.save_template("full-config.json", minimal=False)
        """
        filepath = Path(path)
        if filepath.exists():
            raise FileExistsError(f"File already exists: {filepath}. Remove it first or choose a different path.")

        if minimal:
            template = {
                "database": {
                    "backend": "postgresql",
                    "host": "localhost",
                },
            }
        else:
            template = {
                "database": {
                    "backend": "postgresql",
                    "host": "localhost",
                    "reconnect": True,
                    "use_tls": None,
                },
                "connection": {
                    "charset": "",
                },
                "display": {
                    "limit": 12,
                    "width": 14,
                    "show_tuple_count": True,
                },
                "stores": {
                    "default": "main",
                    "filepath_default": "raw_data",
                    "main": {
                        "protocol": "file",
                        "location": "/data/my-project/main",
                        "partition_pattern": None,
                        "token_length": 8,
                        "subfolding": None,
                    },
                    "raw_data": {
                        "protocol": "file",
                        "location": "/data/my-project/raw",
                    },
                },
                "gc": {
                    "grace_seconds": 604800,
                },
                "loglevel": "INFO",
                "safemode": True,
                "query_cache": None,
                "download_path": ".",
            }

        with open(filepath, "w") as f:
            json.dump(template, f, indent=2)
            f.write("\n")

        logger.info(f"Created template configuration at {filepath.absolute()}")

        # Create .secrets/ directory with template files
        if create_secrets_dir:
            secrets_dir = filepath.parent / SECRETS_DIRNAME
            secrets_dir.mkdir(exist_ok=True)

            # Create placeholder secret files
            secret_templates = {
                "database.user": "your_username",
                "database.password": "your_password",
            }
            for secret_name, placeholder in secret_templates.items():
                secret_file = secrets_dir / secret_name
                if not secret_file.exists():
                    secret_file.write_text(placeholder)

            # Create .gitignore to prevent committing secrets
            gitignore_path = secrets_dir / ".gitignore"
            if not gitignore_path.exists():
                gitignore_path.write_text("# Never commit secrets\n*\n!.gitignore\n")

            logger.info(
                f"Created {SECRETS_DIRNAME}/ directory with credential templates. "
                f"Edit the files in {secrets_dir.absolute()}/ to set your credentials."
            )

        return filepath.absolute()

    # Dict-like access for convenience
    def __getitem__(self, key: str) -> Any:
        """Get setting by dot-notation key (e.g., 'database.host')."""
        parts = key.split(".")
        obj: Any = self
        for part in parts:
            if hasattr(obj, part):
                obj = getattr(obj, part)
            elif isinstance(obj, dict):
                obj = obj[part]
            else:
                raise KeyError(f"Setting '{key}' not found")
        # Unwrap SecretStr for compatibility
        if isinstance(obj, SecretStr):
            return obj.get_secret_value()
        return obj

    def __setitem__(self, key: str, value: Any) -> None:
        """Set setting by dot-notation key (e.g., 'database.host')."""
        parts = key.split(".")
        if len(parts) == 1:
            if hasattr(self, key):
                setattr(self, key, value)
            else:
                raise KeyError(f"Setting '{key}' not found")
        else:
            obj: Any = self
            for part in parts[:-1]:
                obj = getattr(obj, part)
            setattr(obj, parts[-1], value)

    def __delitem__(self, key: str) -> None:
        """Reset setting to default by dot-notation key."""
        # Get the default value from the model fields (access from class, not instance)
        parts = key.split(".")
        if len(parts) == 1:
            field_info = type(self).model_fields.get(key)
            if field_info is not None:
                default = field_info.default
                if default is not None:
                    setattr(self, key, default)
                elif field_info.default_factory is not None:
                    setattr(self, key, field_info.default_factory())
                else:
                    setattr(self, key, None)
            else:
                raise KeyError(f"Setting '{key}' not found")
        else:
            # For nested settings, reset to None or empty
            obj: Any = self
            for part in parts[:-1]:
                obj = getattr(obj, part)
            setattr(obj, parts[-1], None)

    def get(self, key: str, default: Any = None) -> Any:
        """Get setting with optional default value."""
        try:
            return self[key]
        except KeyError:
            return default


def _env_var_mapping() -> dict[str, str]:
    """
    Map each setting's dot-notation key to the environment variable that sets it.

    The names are read from the settings models, so a new setting is covered
    as soon as it is declared: the field's ``validation_alias`` if it has one,
    otherwise its model's ``env_prefix`` followed by the field name. A model
    without an ``env_prefix`` (``connection``, ``display``) contributes only
    its aliased fields. ``stores`` is left out because ``DJ_STORES`` is applied
    after the config file, by ``Config._apply_stores_env``.

    Returns
    -------
    dict[str, str]
        Environment variable name (upper case) by setting key.
    """

    def env_var(model: type[BaseSettings], name: str) -> str | None:
        alias = model.model_fields[name].validation_alias
        if isinstance(alias, str):
            return alias.upper()
        prefix = model.model_config.get("env_prefix") or ""
        return f"{prefix}{name}".upper() if prefix else None

    def add(model: type[BaseSettings], path: str) -> None:
        for name, field in model.model_fields.items():
            key = f"{path}{name}"
            if key == "stores":
                continue
            group = field.annotation
            if isinstance(group, type) and issubclass(group, BaseSettings):
                add(group, f"{key}.")
            elif var := env_var(model, name):
                mapping[key] = var

    mapping: dict[str, str] = {}
    add(Config, "")
    return mapping


# Environment variable for each setting. Environment variables take precedence
# over config file values; see ``Config._update_from_flat_dict``.
ENV_VAR_MAPPING = _env_var_mapping()


def _is_set_by_env(key: str) -> bool:
    """
    Return True if the environment variable for setting ``key`` is set.

    The config file skips such a setting, so the environment keeps precedence.
    """
    env_var = ENV_VAR_MAPPING.get(key)
    if env_var and os.environ.get(env_var):
        logger.debug(f"Skipping {key} from file (env var {env_var} takes precedence)")
        return True
    return False


def _create_config() -> Config:
    """Create and initialize the global config instance."""
    cfg = Config()

    config_path: Path | None = None
    if not cfg.ignore_config_file:
        # DJ_CONFIG_FILE names the config file explicitly; it is used as given,
        # like dj.config.load(), without searching.
        explicit_path = os.environ.get(CONFIG_FILE_ENV_VAR)
        if explicit_path:
            config_path = Path(explicit_path).expanduser()
            if not config_path.is_file():
                raise FileNotFoundError(f"{CONFIG_FILE_ENV_VAR} is set to {explicit_path!r}, which is not a file.")
            text: str | None = config_path.read_text()
        else:
            config_path, text = _search_config_file()
        if text is not None and config_path is not None:
            try:
                cfg._load_text(text, config_path)
            except Exception as e:
                warnings.warn(f"Failed to load config from {config_path}: {e}")
        elif config_path is not None:
            # The file found was not read; _read_found_file logged why.
            config_path = None
        else:
            warnings.warn(
                f"No {CONFIG_FILENAME} found. Using defaults and environment variables. "
                f"Run `dj.config.save_template()` to create a template configuration.",
                stacklevel=2,
            )

    # DJ_STORES (if set) overrides the stores dict from the config file
    cfg._apply_stores_env()

    # Secrets fill missing attrs in whatever ended up in self.stores
    if not cfg.ignore_config_file:
        secrets_dir = find_secrets_dir(config_path)
        if secrets_dir is not None:
            cfg._load_secrets(secrets_dir)

    # Set initial log level
    logger.setLevel(cfg.loglevel)

    return cfg


# Global config instance
config = _create_config()
