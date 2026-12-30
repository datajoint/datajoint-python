"""
Job queue management for AutoPopulate 2.0.

Each auto-populated table (Ingest or Compute) has an associated jobs table
with the naming pattern ``~~table_name``. The jobs table tracks job status,
priority, scheduling, and error information.
"""

from __future__ import annotations

import logging
import os
import platform
import re
import subprocess

from .condition import AndList, Not, make_condition
from .errors import DataJointError, DuplicateError
from .heading import Heading
from .table import FreeTable, Table, _jobs_table_namesake

ERROR_MESSAGE_LENGTH = 2047
TRUNCATION_APPENDIX = "...truncated"

# The attributes of a jobs table besides the key of its table. No other table can declare
# a name with a leading underscore, so a key attribute may be named status, user, or pid.
# In a jobs table, unlike in other tables, such an attribute is not hidden.
JOBS_ATTRIBUTES = f"""
    _status              : enum('pending', 'reserved', 'success', 'error', 'ignore')
    _priority            : int8
    _created_time=CURRENT_TIMESTAMP(3) : datetime(3)
    _scheduled_time=CURRENT_TIMESTAMP(3) : datetime(3)
    _reserved_time=null  : datetime(3)
    _completed_time=null : datetime(3)
    _duration=null       : float64
    _error_message=""    : varchar({ERROR_MESSAGE_LENGTH})
    _error_stack=null    : <blob>
    _user=""             : varchar(255)
    _host=""             : varchar(255)
    _pid=0               : int32
    _connection_id=0     : int64
    _version=""          : varchar(64)
""".strip()
JOBS_ATTRIBUTE_NAMES = tuple(re.findall(r"^\s*(_\w+)", JOBS_ATTRIBUTES, re.MULTILINE))

logger = logging.getLogger(__name__.split(".")[0])


def missing_jobs_table_error(jobs: Job) -> DataJointError:
    """
    The error for an auto-populated table whose jobs table is not declared.

    A jobs table is declared together with its table, and running ``populate()``
    never creates one.
    """
    return DataJointError(
        f"The jobs table {jobs.full_table_name} of {jobs.target.full_table_name} is not declared. "
        f"A jobs table is declared together with its table, and populate() and jobs never create one. "
        f"For a table declared without one, as before DataJoint 2.4, declare the missing jobs tables of "
        f"its schema with schema.declare_jobs(), using a login that can create tables."
    )


def declare_jobs_table(table: Table) -> Job | None:
    """
    Declare the jobs table of an auto-populated table, if it is not declared yet.

    Parameters
    ----------
    table : Table
        A declared Compute or Ingest table (dj.Computed or dj.Imported).

    Returns
    -------
    Job or None
        The jobs table it declared, or None if it was already declared.

    Raises
    ------
    DataJointError
        If the jobs table cannot be declared. A table is declared together with
        its jobs table, so declaring the table fails too.
    """
    jobs = Job(table)
    if jobs.is_declared:
        return None
    jobs.declare()
    return jobs


def _get_job_version(config=None) -> str:
    """
    Get version string based on config settings.

    Parameters
    ----------
    config : Config, optional
        Configuration object. If None, falls back to global config.

    Returns
    -------
    str
        Version string, or empty string if version tracking disabled.
    """
    if config is None:
        from .settings import config

    method = config.jobs.version_method
    if method is None or method == "none":
        return ""
    elif method == "git":
        try:
            result = subprocess.run(
                ["git", "rev-parse", "--short", "HEAD"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            return result.stdout.strip() if result.returncode == 0 else ""
        except Exception:
            return ""
    return ""


class Job(Table):
    """
    Per-table job queue for AutoPopulate 2.0.

    Each auto-populated table (Ingest or Compute) has an associated job table
    with the naming pattern ``~~table_name``. The job table tracks job status,
    priority, scheduling, and error information.

    Parameters
    ----------
    target_table : Table
        The Ingest or Compute table instance this jobs table manages.

    Attributes
    ----------
    target : Table
        The auto-populated table this jobs table manages.
    pending : QueryExpression
        Query for jobs with ``_status='pending'``.
    reserved : QueryExpression
        Query for jobs with ``_status='reserved'``.
    errors : QueryExpression
        Query for jobs with ``_status='error'``.
    completed : QueryExpression
        Query for jobs with ``_status='success'``.
    ignored : QueryExpression
        Query for jobs with ``_status='ignore'``.

    Examples
    --------
    >>> MyTable.jobs.refresh()      # Add new jobs, clean up stale ones
    >>> MyTable.jobs.pending        # Query pending jobs
    >>> MyTable.jobs.errors         # Query failed jobs
    """

    def __init__(self, target_table: Table) -> None:
        """
        Initialize jobs table for an auto-populated table.

        Parameters
        ----------
        target_table : Table
            The Ingest or Compute table instance this jobs table manages.
        """
        self._target = target_table
        self._connection = target_table.connection
        self.database = target_table.database

        # Compute table name: ~~base_name
        target_name = target_table.table_name
        base_name = target_name.lstrip("_")
        self._table_name = f"~~{base_name}"

        # The target's FK-derived primary key, computed once: it generates the
        # definition and is what an existing jobs table's primary key must match
        self._pk_attrs = self._get_fk_derived_pk_attrs()
        self._definition = self._generate_definition()

        # Initialize heading and support
        self._heading = Heading(
            table_info=dict(
                conn=self._connection,
                database=self.database,
                table_name=self._table_name,
                context=None,
            )
        )
        self._support = [self.full_table_name]

    @property
    def table_name(self):
        return self._table_name

    @property
    def definition(self):
        return self._definition

    def check_heading(self) -> None:
        """
        Raise an error if the jobs table is not declared, or does not match the one that would be declared now.

        The attribute names are compared. They differ when another version of
        DataJoint declared the jobs table, when an earlier table of the same name
        left it, or when a table whose name differs only in its leading underscores
        shares it. Used as it is, such a jobs table would match the wrong keys and
        skip work without an error.
        """
        if not self.is_declared:
            raise missing_jobs_table_error(self)
        key = [name for name, _ in self._pk_attrs]
        found = (set(self.heading.primary_key), set(self.heading.secondary_attributes))
        if found == (set(key), set(JOBS_ATTRIBUTE_NAMES)):
            return
        target = self._target.full_table_name
        namesake = _jobs_table_namesake(self._target)
        if namesake is not None and found[0] != set(key):
            # Dropping it would discard the other table's job records
            raise DataJointError(
                f"Jobs table {self.full_table_name} has primary key {self.heading.primary_key}, but the jobs table "
                f"of {target} needs {key}: {target} and {namesake.full_table_name} share this jobs table, and their "
                f"primary keys differ. Rename one of the two tables to give it a jobs table of its own."
            )
        connection = "dj.conn()" if type(self._target) is FreeTable else f"{type(self._target).__name__}.connection"
        raise DataJointError(
            f"Jobs table {self.full_table_name} does not match {target}: it was declared by another version of "
            f"DataJoint or left by an earlier table of the same name. It has primary key {self.heading.primary_key} "
            f"and attributes {self.heading.secondary_attributes}, and needs primary key {key} and attributes "
            f"{list(JOBS_ATTRIBUTE_NAMES)}. Drop it with dj.FreeTable({connection}, {self.full_table_name!r})"
            f".drop_quick(), then declare a new one with schema.declare_jobs()."
        )

    @property
    def target(self):
        """The auto-populated table this jobs table manages."""
        return self._target

    def _generate_definition(self) -> str:
        """
        Generate jobs table definition from target's FK-derived primary key.

        Returns
        -------
        str
            DataJoint table definition string.
        """
        try:
            pk_attrs = self._pk_attrs
        except AttributeError:
            pk_attrs = self._get_fk_derived_pk_attrs()

        if not pk_attrs:
            raise DataJointError(
                f"Cannot create jobs table for {self._target.full_table_name}: no FK-derived primary key attributes found."
            )

        # Each attribute must stay on its own line of the definition.
        for name, dtype in pk_attrs:
            if any(c in text for text in (name, dtype) for c in "\n\r"):
                raise DataJointError(
                    f"Cannot create jobs table for {self._target.full_table_name}: "
                    f"attribute {name!r} has a line break in its name or type {dtype!r}."
                )

        pk_lines = "\n    ".join(f"{name} : {dtype}" for name, dtype in pk_attrs)

        return f"""
    # Job queue for {self._target.full_table_name}
    {pk_lines}
    ---
    {JOBS_ATTRIBUTES}
    INDEX (_status, _priority, _scheduled_time)
    """

    def _get_fk_derived_pk_attrs(self) -> list[tuple[str, str]]:
        """
        Extract FK-derived primary key attributes using the dependency graph.

        FK-derived attributes are those that come from primary FK references.
        Uses connection.dependencies to identify FK relationships.

        Returns
        -------
        list[tuple[str, str]]
            List of (attribute_name, datatype) tuples in target PK order.
        """
        heading = self._target.heading
        target_pk = heading.primary_key

        # Load dependency graph if not already loaded
        self._connection.dependencies.load()

        # Get primary FK parents and collect their attribute mappings
        # parents(primary=True) returns FKs that contribute to primary key
        parents = self._target.parents(primary=True, foreign_key_info=True)
        fk_derived_attrs = set()
        for _parent_name, props in parents:
            # attr_map: child_attr -> parent_attr
            fk_derived_attrs.update(props.get("attr_map", {}).keys())

        fk_attrs = []
        for name in target_pk:
            if name in fk_derived_attrs:
                # FK-derived: comes from a primary FK parent.
                # Use original_type (the DataJoint-level alias, e.g. "uuid") when
                # present, falling back to the resolved SQL type. attr.type holds
                # the backend-resolved type (e.g. "binary(16)" for uuid), which is
                # not valid DataJoint definition syntax and fails to re-parse when
                # the jobs table is declared. Mirrors heading.py's own fallback.
                attr = heading[name]
                fk_attrs.append((name, attr.original_type or attr.type))
            else:
                # Native PK attribute - not from FK
                logger.warning(
                    f"Ignoring non-FK primary key attribute '{name}' in jobs table "
                    f"for {self._target.full_table_name}. Job granularity will be degraded."
                )

        return fk_attrs

    def _get_pk(self, key: dict) -> dict:
        """
        Extract primary key values from a key dict.

        Parameters
        ----------
        key : dict
            Dictionary containing at least the primary key attributes.

        Returns
        -------
        dict
            Dictionary with only the primary key attributes.
        """
        return {k: key[k] for k in self.primary_key if k in key}

    def delete(self) -> None:
        """Delete all entries, bypassing interactive prompts and dependencies."""
        self.delete_quick()

    def drop(self) -> None:
        """Drop the table, bypassing interactive prompts and dependencies."""
        self.drop_quick()

    # -------------------------------------------------------------------------
    # Status filter properties
    # -------------------------------------------------------------------------

    @property
    def pending(self) -> "Job":
        """
        Query for pending jobs awaiting processing.

        Returns
        -------
        Job
            Restricted query with ``_status='pending'``.
        """
        return self & "_status='pending'"

    @property
    def reserved(self) -> "Job":
        """
        Query for jobs currently being processed.

        Returns
        -------
        Job
            Restricted query with ``_status='reserved'``.
        """
        return self & "_status='reserved'"

    @property
    def errors(self) -> "Job":
        """
        Query for jobs that failed with errors.

        Returns
        -------
        Job
            Restricted query with ``_status='error'``.
        """
        return self & "_status='error'"

    @property
    def ignored(self) -> "Job":
        """
        Query for jobs marked to be skipped.

        Returns
        -------
        Job
            Restricted query with ``_status='ignore'``.
        """
        return self & "_status='ignore'"

    @property
    def completed(self) -> "Job":
        """
        Query for successfully completed jobs.

        Returns
        -------
        Job
            Restricted query with ``_status='success'``.
        """
        return self & "_status='success'"

    # -------------------------------------------------------------------------
    # Core job management methods
    # -------------------------------------------------------------------------

    def refresh(
        self,
        *restrictions,
        delay: float = 0,
        priority: int | None = None,
        stale_timeout: float | None = None,
        orphan_timeout: float | None = None,
    ) -> dict:
        """
        Refresh the jobs queue: add new jobs and clean up stale/orphaned jobs.

        Parameters
        ----------
        *restrictions : any
            Conditions to filter key_source (for adding new jobs). Cleanup
            always checks the unrestricted key_source.
        delay : float, optional
            Seconds from now until new jobs become available for processing.
            Default 0 (immediately available). Uses database server time.
        priority : int, optional
            Priority for new jobs (lower = more urgent).
            Default from ``config.jobs.default_priority``.
        stale_timeout : float, optional
            Grace period in seconds for jobs whose keys are no longer in
            key_source: such jobs are removed once older than this. 0 means no
            grace period, and removes them on this refresh. Default None uses
            ``config.jobs.stale_timeout``.
        orphan_timeout : float, optional
            Seconds after which reserved jobs are considered orphaned.
            Reserved jobs older than this are deleted and re-added as pending.
            Default None (no orphan cleanup).

        Returns
        -------
        dict
            Status counts with keys: ``'added'``, ``'removed'``,
            ``'orphaned'``, ``'re_pended'``.

        Notes
        -----
        Operations performed:

        1. Add new jobs: ``(key_source & restrictions) - target - jobs`` → insert as pending
        2. Re-pend success jobs: if ``keep_completed=True`` and key in key_source but not in target
        3. Remove vanished jobs, judged against the unrestricted key_source:

           a. success and error records whose keys are in neither key_source nor target, at any age
           b. stale jobs (except ``ignore``): keys not in key_source, older than stale_timeout
              (at any age when stale_timeout is 0)

        4. Remove orphaned jobs: reserved jobs older than orphan_timeout (if specified)
        5. Remove pending jobs whose keys are already in the target, at any age.
           ``populate(reserve_jobs=True)`` does not reserve them.
        """
        self.check_heading()

        # Get defaults from config
        if priority is None:
            priority = self.connection._config.jobs.default_priority
        if stale_timeout is None:
            stale_timeout = self.connection._config.jobs.stale_timeout

        result = {"added": 0, "removed": 0, "orphaned": 0, "re_pended": 0}

        # 1. Add new jobs
        key_source = self._target._checked_key_source()
        if restrictions:
            key_source = key_source & AndList(restrictions)
        # A job is matched by its primary key only
        key_source = key_source.proj()

        # Keys that need jobs: in key_source, not in target, not in jobs
        # Disable semantic_check for Job table (self) because its attributes may not have matching lineage
        new_keys = (key_source - self._target.proj()).restrict(Not(self), semantic_check=False).proj()
        new_key_list = new_keys.keys()

        if new_key_list:
            # Use server time for scheduling (CURRENT_TIMESTAMP(3) matches datetime(3) precision)
            interval_expr = self.adapter.interval_expr(delay, "second")
            now = self.adapter.current_timestamp_expr(3)
            scheduled_time = self.connection.query(f"SELECT {now} + {interval_expr}").fetchone()[0]

            for key in new_key_list:
                job_entry = {
                    **key,
                    "_status": "pending",
                    "_priority": priority,
                    "_scheduled_time": scheduled_time,
                }
                try:
                    self.insert1(job_entry, ignore_extra_fields=True)
                    result["added"] += 1
                except DuplicateError:
                    pass  # Job already exists

        # 2. Re-pend success jobs if keep_completed=True
        if self.connection._config.jobs.keep_completed:
            # Success jobs whose keys are in key_source but not in target
            # Disable semantic_check for Job table operations (job table PK has different lineage than target)
            # Match on the target's primary key only
            success_to_repend = self.completed.restrict(key_source, semantic_check=False).restrict(
                Not(self._target.proj()), semantic_check=False
            )
            repend_keys = success_to_repend.keys()
            for key in repend_keys:
                (self & key).delete_quick()
                self.insert1({**key, "_status": "pending", "_priority": priority})
                result["re_pended"] += 1

        # 3. Remove jobs whose keys have vanished. Judge against the unrestricted key_source:
        # jobs outside the restrictions (e.g. reserved by other workers) are not stale.
        # Disable semantic_check for Job table operations (job table PK has different lineage than target)
        vanished = self.restrict(Not(self._materialized_key_source()), semantic_check=False)

        # 3a. Success and error records describe rows that no longer exist once their key
        # has left both key_source and the target, regardless of age.
        result["removed"] += (
            (vanished & "_status in ('success', 'error')")
            .restrict(Not(self._target.proj()), semantic_check=False)
            .delete_quick(get_count=True)
        )

        # 3b. Remove stale jobs (not ignore status) once older than stale_timeout, a grace period
        # for a key_source that is still being filled. stale_timeout=0 means no grace period.
        # Age is judged on the server's CURRENT_TIMESTAMP for consistent timing.
        stale_jobs = vanished & "_status != 'ignore'"
        if stale_timeout > 0:
            stale_interval = self.adapter.interval_expr(stale_timeout, "second")
            stale_jobs = stale_jobs & f"_created_time < {self.adapter.current_timestamp_expr()} - {stale_interval}"
        result["removed"] += stale_jobs.delete_quick(get_count=True)

        # 4. Handle orphaned reserved jobs - use server CURRENT_TIMESTAMP for consistent timing
        if orphan_timeout is not None and orphan_timeout > 0:
            orphan_interval = self.adapter.interval_expr(orphan_timeout, "second")
            orphaned_jobs = self.reserved & f"_reserved_time < {self.adapter.current_timestamp_expr()} - {orphan_interval}"

            for key in orphaned_jobs.keys():
                (self & key).delete_quick()
                self.insert1({**key, "_status": "pending", "_priority": priority})
                result["orphaned"] += 1

        # 5. Pending jobs whose keys are already in the target have nothing left to do:
        # populate() takes only keys not yet in the target, so these would stay pending.
        # Reserved jobs are left to their workers.
        result["removed"] += self.pending.restrict(self._target.proj(), semantic_check=False).delete_quick(get_count=True)

        return result

    def _materialized_key_source(self):
        """
        Return the target's key_source keys as a derived table that is computed once.

        ``SELECT DISTINCT`` in a derived table keeps MySQL from merging it into the
        query around it, so key_source is evaluated with the plan it gets on its own.
        Nested directly in ``NOT IN``, a key_source restricted by part tables, such as
        ``A * B & A.Item & B.Item``, had its part restrictions flattened into that
        subquery: MySQL then built the join of the part tables, whose size is the
        product of their rows, before reducing it to the few keys in key_source.
        PostgreSQL evaluates the subquery once in either form.

        Returns
        -------
        QueryExpression
            ``SELECT pk FROM (SELECT DISTINCT pk FROM (key_source))``, for any kind
            of key_source expression.
        """
        distinct_keys = self._target._checked_key_source().proj().make_subquery()
        distinct_keys._distinct = True
        return distinct_keys.make_subquery()

    def reserve(self, key: dict) -> bool:
        """
        Attempt to reserve a pending job for processing.

        Atomically updates ``_status`` to ``'reserved'`` if currently ``'pending'``
        and ``_scheduled_time <= now``, using a single UPDATE with a WHERE clause
        that includes the status check. This prevents race conditions where
        multiple workers could reserve the same job simultaneously.

        Parameters
        ----------
        key : dict
            Primary key dict of the job to reserve.

        Returns
        -------
        bool
            True if reservation successful, False if job not available.
        """
        pk = self._get_pk(key)
        where = make_condition(self, pk, set())
        qi = self.adapter.quote_identifier
        assignments = ", ".join(f"{qi(k)}=%s" for k in ("_status", "_host", "_pid", "_connection_id", "_user", "_version"))
        now = self.adapter.current_timestamp_expr(3)
        query = (
            f"UPDATE {self.full_table_name} "
            f"SET {assignments}, {qi('_reserved_time')}={now} "
            f"WHERE {where} AND {qi('_status')}='pending' "
            f"AND {qi('_scheduled_time')} <= {now}"
        )
        args = [
            "reserved",
            platform.node(),
            os.getpid(),
            self.connection.connection_id,
            self.connection.get_user(),
            _get_job_version(self.connection._config),
        ]
        cursor = self.connection.query(query, args=args)
        return cursor.rowcount == 1

    def complete(self, key: dict, duration: float | None = None) -> None:
        """
        Mark a job as successfully completed.

        Parameters
        ----------
        key : dict
            Primary key dict of the job.
        duration : float, optional
            Execution duration in seconds.

        Notes
        -----
        Based on ``config.jobs.keep_completed``:

        - If True: updates status to ``'success'`` with completion time and duration
        - If False: deletes the job entry
        """
        if self.connection._config.jobs.keep_completed:
            # Server time at the column's datetime(3) precision, as reserve() writes _reserved_time
            server_now = self.connection.query(f"SELECT {self.adapter.current_timestamp_expr(3)}").fetchone()[0]
            pk = self._get_pk(key)
            update_row = {
                **pk,
                "_status": "success",
                "_completed_time": server_now,
            }
            if duration is not None:
                update_row["_duration"] = duration
            self.update1(update_row)
        else:
            (self & key).delete_quick()

    def error(self, key: dict, error_message: str, error_stack: str | None = None) -> None:
        """
        Mark a job as failed with error details.

        Parameters
        ----------
        key : dict
            Primary key dict of the job.
        error_message : str
            Error message (truncated to 2047 chars if longer).
        error_stack : str, optional
            Full stack trace.
        """
        if len(error_message) > ERROR_MESSAGE_LENGTH:
            error_message = error_message[: ERROR_MESSAGE_LENGTH - len(TRUNCATION_APPENDIX)] + TRUNCATION_APPENDIX

        # Server time at the column's datetime(3) precision, as reserve() writes _reserved_time
        server_now = self.connection.query(f"SELECT {self.adapter.current_timestamp_expr(3)}").fetchone()[0]

        pk = self._get_pk(key)
        update_row = {
            **pk,
            "_status": "error",
            "_completed_time": server_now,
            "_error_message": error_message,
        }
        if error_stack is not None:
            update_row["_error_stack"] = error_stack

        self.update1(update_row)

    def ignore(self, key: dict) -> None:
        """
        Mark a job to be ignored (skipped during populate).

        If the key doesn't exist in the jobs table, inserts it with
        ``_status='ignore'``. If it exists, updates the status to ``'ignore'``.

        Parameters
        ----------
        key : dict
            Primary key dict of the job.
        """
        pk = self._get_pk(key)
        if pk in self:
            self.update1({**pk, "_status": "ignore"})
        else:
            priority = self.connection._config.jobs.default_priority
            self.insert1({**pk, "_status": "ignore", "_priority": priority})

    def progress(self) -> dict:
        """
        Return job status breakdown.

        Returns
        -------
        dict
            Counts by status with keys: ``'pending'``, ``'reserved'``,
            ``'success'``, ``'error'``, ``'ignore'``, ``'total'``.
        """
        if not self.is_declared:
            return {
                "pending": 0,
                "reserved": 0,
                "success": 0,
                "error": 0,
                "ignore": 0,
                "total": 0,
            }
        self.check_heading()

        # Query status counts
        result = self.connection.query(
            f"SELECT _status, COUNT(*) as n FROM {self.full_table_name} GROUP BY _status"
        ).fetchall()

        counts = {
            "pending": 0,
            "reserved": 0,
            "success": 0,
            "error": 0,
            "ignore": 0,
        }

        for row in result:
            status, n = row
            counts[status] = n

        counts["total"] = sum(counts.values())
        return counts
