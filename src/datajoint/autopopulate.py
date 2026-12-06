"""This module defines class dj.AutoPopulate"""

from __future__ import annotations

import contextlib
import datetime
import inspect
import logging
import multiprocessing as mp
import signal
import traceback
import uuid
from typing import TYPE_CHECKING, Any, Generator

from . import provenance
from .errors import DataJointError, LostConnectionError
from .expression import AndList, QueryExpression

if TYPE_CHECKING:
    from .jobs import Job
    from .table import Table

# noinspection PyExceptionInherit,PyCallingNonCallable

logger = logging.getLogger(__name__.split(".")[0])

# Parallel populate hands the live table and its open connection to workers by
# process inheritance, so it requires the `fork` start method. Python 3.14
# changed the default from `fork` to `forkserver`, which pickles the payload
# instead — that neither carries a live DB connection nor the table's internal
# state, and it deadlocks. Pin to `fork` where available (all POSIX platforms);
# fall back to the platform default elsewhere.
_MP_START_METHOD = "fork" if "fork" in mp.get_all_start_methods() else None


# --- helper functions for multiprocessing --


def _initialize_populate(table: Table, jobs: Job | None, populate_kwargs: dict[str, Any]) -> None:
    """
    Initialize a worker process for multiprocessing.

    Stores the inherited table on the worker process and reconnects to database
    (the parent closes its connection before forking; each worker reopens one).

    Parameters
    ----------
    table : Table
        Table instance to populate.
    jobs : Job or None
        Job management object or None for direct mode.
    populate_kwargs : dict
        Arguments for _populate1().
    """
    process = mp.current_process()
    process.table = table
    process.jobs = jobs
    process.populate_kwargs = populate_kwargs
    table.connection.connect()  # reconnect


def _call_populate1(key: dict[str, Any]) -> bool | tuple[dict[str, Any], Any]:
    """
    Call _populate1() for a single key in the worker process.

    Parameters
    ----------
    key : dict
        Primary key specifying job to compute.

    Returns
    -------
    bool or tuple
        Result from _populate1().
    """
    process = mp.current_process()
    return process.table._populate1(key, process.jobs, **process.populate_kwargs)


def _query_parameter(value, adapter):
    """A key value as a query parameter: a UUID as MySQL stores it (16 bytes) or as PostgreSQL reads it (text)."""
    if isinstance(value, uuid.UUID):
        return value.bytes if adapter.backend == "mysql" else str(value)
    return value


class AutoPopulate:
    """
    Mixin class that adds automated population to Table classes.

    Auto-populated tables (Computed, Imported) inherit from both Table and
    AutoPopulate. They must implement the ``make()`` method that computes
    and inserts data for one primary key.

    Attributes
    ----------
    key_source : QueryExpression
        Query yielding keys to be populated. Default is join of FK parents.
    jobs : Job
        Job table (``~~table_name``) for distributed processing.
    upstream : Diagram
        The rows the current ``make(self, key)`` call may read (property).
        Available only inside ``make()``; built lazily on first access and
        memoized for the call. See the property docstring for
        details.

    Notes
    -----
    Subclasses may override ``key_source`` to customize population scope.
    """

    _key_source = None
    _allow_insert = False
    _jobs = None
    _upstream = None  # memoized upstream trace for the current make(); built lazily on first use
    _upstream_key = None  # current make() key; not None iff executing inside make()
    _upstream_phase = None  # the phase of a tripartite make(): "fetch", "compute", or "insert"

    @property
    def upstream(self):
        """
        The rows the current ``make(self, key)`` call may read.

        ``make(key)`` reads from the upstream cone of the whole row it inserts.
        ``self.upstream[T]`` returns ``T`` restricted to its rows in ``U(S_k)``:
        the rows that the new row references through its primary key, one for
        each foreign key in the primary key, and everything they depend on,
        including the parts of every ancestor master and the tables reached
        through those parts. These rows do not change during the call.

        The *made references* are the foreign keys of this table and of its
        parts outside the primary key: ``make()`` chooses their values.
        ``self.upstream[T, key]`` returns the rows of ``T`` that ``make()`` may
        read so far and that match ``key``, a dict such as a fetched row. When
        ``T`` is the target of a made reference and ``key`` gives its primary
        key or a declared unique index, the call fixes that reference: it reads
        the row from the whole table ``T``, and the rows it depends on can be
        read with ``self.upstream[X, key]`` for the rest of the call. Store that
        row in the made reference.

        Both forms return a query expression: every fetch method (``fetch1``,
        ``to_dicts``, ``to_arrays``, ``to_pandas``, ``keys``, ...) and every
        query operator works on it. A key that gives a declared key of ``T`` and
        matches no row raises :class:`~datajoint.errors.UpstreamKeyError`, a
        subclass of ``DataJointError``; a nullable made reference may then store
        NULL.

        ``self.upstream`` raises ``DataJointError`` for this table and its
        parts, which ``make()`` writes; for a table reachable only through made
        references not fixed yet; for any other table outside it; and in
        ``make_compute`` of a tripartite ``make()``, which reads nothing from
        the database.

        Reading via ``self.upstream`` is the recommended pattern for the
        make() reproducibility contract. See
        :doc:`reference/specs/autopopulate` for the contract.

        Raises
        ------
        DataJointError
            If accessed outside ``make()`` execution, or in ``make_compute``.

        Examples
        --------
        ::

            def make(self, key):
                date = self.upstream[Session].fetch1("session_date")
                traces = self.upstream[ExtractTraces].to_arrays("trace")
                params = self.upstream[Params].fetch1()
                model = self.upstream[Model, params].fetch1()  # fixes the made reference to Model
                weights = self.upstream[Model.Layer, model].to_arrays("weights")  # every layer of the model
                self.insert1({**key, "model_id": model["model_id"], "summary": compute(traces, date, weights)})
        """
        if self._upstream_key is None:
            raise DataJointError(
                "self.upstream is only available inside make(). Outside make(), trace a "
                "restricted table explicitly: (Parent & key).trace()."
            )
        if self._upstream_phase == "compute":
            raise DataJointError(
                "self.upstream is not available in make_compute(): make_compute reads nothing from the "
                "database. Read what it needs in make_fetch() with self.upstream and return it, so that "
                "the values reach make_compute() and the check after the second make_fetch() covers them."
            )
        if self._upstream is None:
            # Build the diagram lazily on first access and memoize it for this
            # make() call, so make() calls that never read self.upstream pay
            # nothing. See #1493.
            from .upstream import Upstream

            self._upstream = Upstream(self, self._upstream_key)
        return self._upstream

    class _JobsDescriptor:
        """Descriptor allowing jobs access on both class and instance."""

        def __get__(self, obj, objtype=None):
            """
            Access the job table for this auto-populated table.

            The job table (``~~table_name``) is declared together with its
            table, or by ``schema.declare_jobs()``; this never declares it. It
            tracks job status, priority, scheduling, and error information for
            distributed populate operations.

            Can be accessed on either the class or an instance::

                # Both work equivalently
                Analysis.jobs.refresh()
                Analysis().jobs.refresh()

            Returns
            -------
            Job
                Job management object for this table.

            Raises
            ------
            DataJointError
                If the jobs table is not declared: it is declared together with
                its table, or by ``schema.declare_jobs()``, never here.
            DataJointError
                If the job table exists with a primary key other than the one
                this table's job table is declared with, as when it was left by
                an earlier table of the same name or is shared with a table whose
                name differs only in its leading underscores.
            """
            if obj is None:
                # Accessed on class - instantiate first
                obj = objtype()
            if obj._jobs is None:
                from .jobs import Job, missing_jobs_table_error

                jobs = Job(obj)
                if not jobs.is_declared:
                    raise missing_jobs_table_error(jobs)
                # A job table keyed on other attributes matches the wrong keys,
                # so populate(reserve_jobs=True) would skip work without an error
                expected = [name for name, _ in jobs._pk_attrs]
                if set(jobs.primary_key) != set(expected):
                    from .table import _jobs_table_namesake

                    mismatch = (
                        f"Jobs table {jobs.full_table_name} has primary key {jobs.primary_key}, "
                        f"but the jobs table of {obj.full_table_name} needs {expected}"
                    )
                    namesake = _jobs_table_namesake(obj)
                    if namesake is not None:
                        # Dropping it would discard the other table's job records
                        raise DataJointError(
                            f"{mismatch}: {obj.full_table_name} and {namesake.full_table_name} "
                            f"share this jobs table, and their primary keys differ. Rename one of "
                            f"the two tables to give it a jobs table of its own."
                        )
                    class_name = type(obj).__name__
                    raise DataJointError(
                        f"{mismatch}: it was left by an earlier table of the same name. Remove it with "
                        f"dj.FreeTable({class_name}.connection, {jobs.full_table_name!r}).drop_quick(), "
                        f"then declare a new one with schema.declare_jobs()."
                    )
                obj._jobs = jobs
            return obj._jobs

    jobs: Job = _JobsDescriptor()

    def _check_primary_foreign_key(self, primary_key: list[str], fk_attribute_map: dict[str, tuple[str, str]]) -> None:
        """
        Refuse an auto-populated table with no foreign key in its primary key.

        Called by ``Table.declare`` before the table is created, whatever
        ``dj.config.jobs.allow_new_pk_fields_in_computed_tables`` says.

        Raises
        ------
        DataJointError
            If no attribute of the primary key comes from a foreign key.
        """
        # A key source and a jobs table take their primary key from the foreign
        # keys of the primary key, so at least one is required, with or without
        # primary-key attributes of the table's own.
        if not any(attr in fk_attribute_map for attr in primary_key):
            raise DataJointError(
                f"Auto-populated table {self.full_table_name} has no foreign key in its primary key. "
                f"An Ingest or Compute table (dj.Imported or dj.Computed) must reference at least one "
                f"table in its primary key: its key source and its jobs table take their primary key "
                f"from those references, and make() reads from the rows they name. Declare the table "
                f"as dj.Entry (dj.Manual) or dj.Lookup, or add a reference such as "
                f"-> Parent above the --- line."
            )

    def _declare_check(
        self,
        primary_key: list[str],
        fk_attribute_map: dict[str, tuple[str, str]],
        foreign_keys: list[dict] | None = None,
    ) -> None:
        """
        Validate FK-only primary key constraint for auto-populated tables.

        Auto-populated tables (Computed/Imported) must derive all primary key
        attributes from foreign key references. This ensures proper job granularity
        for distributed populate operations.

        Parameters
        ----------
        primary_key : list
            List of primary key attribute names.
        fk_attribute_map : dict
            Mapping of child_attr -> (parent_table, parent_attr).
        foreign_keys : list, optional
            One entry per foreign key (see :func:`~datajoint.declare.prepare_declare`).
            Not used here.

        Raises
        ------
        DataJointError
            If native (non-FK) PK attributes are found, unless bypassed via
            ``dj.config.jobs.allow_new_pk_fields_in_computed_tables = True``.
        """
        # Check if validation is bypassed
        if self.connection._config.jobs.allow_new_pk_fields_in_computed_tables:
            return

        # Check for native (non-FK) primary key attributes
        native_pk_attrs = [attr for attr in primary_key if attr not in fk_attribute_map]

        if native_pk_attrs:
            raise DataJointError(
                f"Auto-populated table `{self.full_table_name}` has non-FK primary key "
                f"attribute(s): {', '.join(native_pk_attrs)}. "
                f"Computed and Imported tables must derive all primary key attributes "
                f"from foreign key references. The make() method is called once per entity "
                f"(row) in the table. If you need to compute multiple entities per job, "
                f"define a Part table to store them. "
                f"To bypass this restriction, set: dj.config.jobs.allow_new_pk_fields_in_computed_tables = True"
            )

    @property
    def key_source(self) -> QueryExpression:
        """
        Query expression yielding keys to be populated.

        Returns the primary key values to be passed sequentially to ``make()``
        when ``populate()`` is called. The default is the join of parent tables
        referenced from the primary key.

        Returns
        -------
        QueryExpression
            Expression yielding keys for population.

        Notes
        -----
        Subclasses may override to change the scope or granularity of make calls.
        """

        def _rename_attributes(table, props):
            return (
                table.proj(**{attr: ref for attr, ref in props["attr_map"].items() if attr != ref})
                if props["aliased"]
                else table.proj()
            )

        if self._key_source is None:
            parents = self.parents(primary=True, as_objects=True, foreign_key_info=True)
            if not parents:
                raise DataJointError("A table must have dependencies from its primary key for auto-populate to work")
            self._key_source = _rename_attributes(*parents[0])
            for q in parents[1:]:
                self._key_source *= _rename_attributes(*q)
        return self._key_source

    def make(self, key: dict[str, Any], **kwargs) -> None | Generator[Any, Any, None]:
        """
        Compute and insert data for one key.

        Must be implemented by subclasses to perform automated computation.
        The method implements three steps:

        1. Fetch data from parent tables, restricted by the given key
        2. Compute secondary attributes based on the fetched data
        3. Insert the new row(s) into the current table

        Parameters
        ----------
        key : dict
            Primary key value identifying the entity to compute.
        **kwargs
            Keyword arguments passed from ``populate(make_kwargs=...)``.
            These are forwarded to ``make_fetch`` for the tripartite pattern.

        Raises
        ------
        NotImplementedError
            If neither ``make()`` nor the tripartite methods are implemented.

        Notes
        -----
        **Simple make**: Implement as a regular method that performs all three
        steps in a single database transaction. Must return None.

        **Tripartite make**: For long-running computations, implement:

        - ``make_fetch(key, **kwargs)``: Fetch data from parent tables
        - ``make_compute(key, *fetched_data)``: Compute results
        - ``make_insert(key, *computed_result)``: Insert results

        The tripartite pattern allows computation outside the transaction,
        with referential integrity checking before commit.
        """

        if not (hasattr(self, "make_fetch") and hasattr(self, "make_insert") and hasattr(self, "make_compute")):
            # user must implement `make`
            raise NotImplementedError(
                "Subclasses of AutoPopulate must implement the method `make` "
                "or (`make_fetch` + `make_compute` + `make_insert`)"
            )

        # User has implemented `_fetch`, `_compute`, and `_insert` methods instead

        # Step 1: Fetch data from parent tables
        fetched_data = self.make_fetch(key, **kwargs)  # fetched_data is a tuple
        computed_result = yield fetched_data  # passed as input into make_compute

        # Step 2: If computed result is not passed in, compute the result
        if computed_result is None:
            # this is only executed in the first invocation
            computed_result = self.make_compute(key, *fetched_data)
            yield computed_result  # this is passed to the second invocation of make

        # Step 3: Insert the computed result into the current table.
        self.make_insert(key, *computed_result)
        yield

    def _jobs_to_do(self, restrictions: tuple) -> QueryExpression:
        """
        Return the query yielding keys to be computed.

        Parameters
        ----------
        restrictions : tuple
            Conditions to filter key_source.

        Returns
        -------
        QueryExpression
            Keys derived from key_source that need computation.
        """
        if self.restriction:
            raise DataJointError(
                "Cannot call populate on a restricted table. Instead, pass conditions to populate() as arguments."
            )
        todo = self.key_source

        # key_source is a QueryExpression subclass -- trigger instantiation
        if inspect.isclass(todo) and issubclass(todo, QueryExpression):
            todo = todo()

        if not isinstance(todo, QueryExpression):
            raise DataJointError("Invalid key_source value")

        try:
            # check if target lacks any attributes from the primary key of key_source
            raise DataJointError(
                "The populate target lacks attribute %s "
                "from the primary key of key_source"
                % next(name for name in todo.heading.primary_key if name not in self.heading)
            )
        except StopIteration:
            pass
        return (todo & AndList(restrictions)).proj()

    def populate(
        self,
        *restrictions: Any,
        suppress_errors: bool = False,
        return_exception_objects: bool = False,
        reserve_jobs: bool = False,
        max_calls: int | None = None,
        display_progress: bool = False,
        processes: int = 1,
        make_kwargs: dict[str, Any] | None = None,
        priority: int | None = None,
        refresh: bool | None = None,
    ) -> dict[str, Any]:
        """
        Populate the table by calling ``make()`` for unpopulated keys.

        Calls ``make(key)`` for every primary key in ``key_source`` for which
        there is not already a row in this table.

        Parameters
        ----------
        *restrictions
            Conditions to filter key_source.
        suppress_errors : bool, optional
            If True, collect errors instead of raising. Default False.
        return_exception_objects : bool, optional
            If True, return exception objects instead of messages. Default False.
        reserve_jobs : bool, optional
            If True, use job table for distributed processing. Default False.
        max_calls : int, optional
            Maximum number of ``make()`` calls.
        display_progress : bool, optional
            If True, show progress bar. Default False.
        processes : int, optional
            Number of worker processes. Default 1.
        make_kwargs : dict, optional
            Keyword arguments passed to each ``make()`` call.
        priority : int, optional
            (Distributed mode) Only process jobs at this priority or higher.
        refresh : bool, optional
            (Distributed mode) Refresh job queue before processing.
            Default from ``config.jobs.auto_refresh``.

        Returns
        -------
        dict
            ``{"success_count": int, "error_list": list}``.

        Notes
        -----
        **Direct mode** (``reserve_jobs=False``): Keys computed from
        ``(key_source & restrictions) - target``. No job table. Suitable for
        single-worker, development, and debugging.

        **Distributed mode** (``reserve_jobs=True``): Uses job table
        (``~~table_name``) for multi-worker coordination with priority and
        status tracking.
        """
        if self.connection.in_transaction:
            raise DataJointError("Populate cannot be called during a transaction.")

        if reserve_jobs:
            return self._populate_distributed(
                *restrictions,
                suppress_errors=suppress_errors,
                return_exception_objects=return_exception_objects,
                max_calls=max_calls,
                display_progress=display_progress,
                processes=processes,
                make_kwargs=make_kwargs,
                priority=priority,
                refresh=refresh,
            )
        else:
            return self._populate_direct(
                *restrictions,
                suppress_errors=suppress_errors,
                return_exception_objects=return_exception_objects,
                max_calls=max_calls,
                display_progress=display_progress,
                processes=processes,
                make_kwargs=make_kwargs,
            )

    def _populate_direct(
        self,
        *restrictions,
        suppress_errors,
        return_exception_objects,
        max_calls,
        display_progress,
        processes,
        make_kwargs,
    ):
        """
        Populate without job table coordination.

        Computes keys directly from key_source, suitable for single-worker
        execution, development, and debugging.
        """
        from tqdm import tqdm

        keys = (self._jobs_to_do(restrictions) - self.proj()).keys()

        logger.debug("Found %d keys to populate" % len(keys))

        keys = keys[:max_calls]
        nkeys = len(keys)

        error_list = []
        success_list = []

        if nkeys:
            processes = min(_ for _ in (processes, nkeys, mp.cpu_count()) if _)

            populate_kwargs = dict(
                suppress_errors=suppress_errors,
                return_exception_objects=return_exception_objects,
                make_kwargs=make_kwargs,
            )

            if processes == 1:
                for key in tqdm(keys, desc=self.__class__.__name__) if display_progress else keys:
                    status = self._populate1(key, jobs=None, **populate_kwargs)
                    if status is True:
                        success_list.append(1)
                    elif isinstance(status, tuple):
                        error_list.append(status)
                    else:
                        assert status is False
            else:
                # spawn multiple processes
                self.connection.close()
                # Remove SSLContext if present (MySQL-specific, not pickleable)
                if hasattr(self.connection._conn, "ctx"):
                    del self.connection._conn.ctx
                with (
                    mp.get_context(_MP_START_METHOD).Pool(
                        processes, _initialize_populate, (self, None, populate_kwargs)
                    ) as pool,
                    tqdm(desc="Processes: ", total=nkeys) if display_progress else contextlib.nullcontext() as progress_bar,
                ):
                    for status in pool.imap(_call_populate1, keys, chunksize=1):
                        if status is True:
                            success_list.append(1)
                        elif isinstance(status, tuple):
                            error_list.append(status)
                        else:
                            assert status is False
                        if display_progress:
                            progress_bar.update()
                self.connection.connect()

        return {
            "success_count": sum(success_list),
            "error_list": error_list,
        }

    def _populate_distributed(
        self,
        *restrictions,
        suppress_errors,
        return_exception_objects,
        max_calls,
        display_progress,
        processes,
        make_kwargs,
        priority,
        refresh,
    ):
        """
        Populate with job table coordination.

        Uses job table for multi-worker coordination, priority scheduling,
        and status tracking.
        """
        from tqdm import tqdm

        # Define a signal handler for SIGTERM
        def handler(signum, frame):
            logger.info("Populate terminated by SIGTERM")
            raise SystemExit("SIGTERM received")

        old_handler = signal.signal(signal.SIGTERM, handler)

        try:
            # Refresh job queue if configured
            if refresh is None:
                refresh = self.connection._config.jobs.auto_refresh
            if refresh:
                # Use delay=-1 to ensure jobs are immediately schedulable
                # (avoids race condition with scheduled_time <= CURRENT_TIMESTAMP(3) check)
                self.jobs.refresh(*restrictions, priority=priority, delay=-1)

            # Fetch pending jobs ordered by priority (use CURRENT_TIMESTAMP(3) for datetime(3) precision)
            pending_query = self.jobs.pending & "scheduled_time <= CURRENT_TIMESTAMP(3)"
            if restrictions:
                # Restrict to jobs whose keys match the caller's restrictions.
                # semantic_check=False is required because the jobs table PK has
                # different lineage than key_source (see jobs.py refresh()).
                pending_query = pending_query.restrict(self._jobs_to_do(restrictions), semantic_check=False)
            if priority is not None:
                pending_query = pending_query & f"priority <= {priority}"

            keys = pending_query.keys(order_by="priority ASC, scheduled_time ASC", limit=max_calls)

            logger.debug("Found %d pending jobs to populate" % len(keys))

            nkeys = len(keys)
            error_list = []
            success_list = []

            if nkeys:
                processes = min(_ for _ in (processes, nkeys, mp.cpu_count()) if _)

                populate_kwargs = dict(
                    suppress_errors=suppress_errors,
                    return_exception_objects=return_exception_objects,
                    make_kwargs=make_kwargs,
                )

                if processes == 1:
                    for key in tqdm(keys, desc=self.__class__.__name__) if display_progress else keys:
                        status = self._populate1(key, jobs=self.jobs, **populate_kwargs)
                        if status is True:
                            success_list.append(1)
                        elif isinstance(status, tuple):
                            error_list.append(status)
                        # status is False means job was already reserved
                else:
                    # spawn multiple processes
                    self.connection.close()
                    if hasattr(self.connection._conn, "ctx"):
                        del self.connection._conn.ctx  # SSLContext is not pickleable
                    with (
                        mp.get_context(_MP_START_METHOD).Pool(
                            processes, _initialize_populate, (self, self.jobs, populate_kwargs)
                        ) as pool,
                        tqdm(desc="Processes: ", total=nkeys)
                        if display_progress
                        else contextlib.nullcontext() as progress_bar,
                    ):
                        for status in pool.imap(_call_populate1, keys, chunksize=1):
                            if status is True:
                                success_list.append(1)
                            elif isinstance(status, tuple):
                                error_list.append(status)
                            if display_progress:
                                progress_bar.update()
                    self.connection.connect()

            return {
                "success_count": sum(success_list),
                "error_list": error_list,
            }
        finally:
            signal.signal(signal.SIGTERM, old_handler)

    def _populate1(
        self,
        key: dict[str, Any],
        jobs: Job | None,
        suppress_errors: bool,
        return_exception_objects: bool,
        make_kwargs: dict[str, Any] | None = None,
    ) -> bool | tuple[dict[str, Any], Any]:
        """
        Populate table for one key, calling make() inside a transaction.

        Parameters
        ----------
        key : dict
            Primary key specifying the job to populate.
        jobs : Job or None
            Job object for distributed mode, None for direct mode.
        suppress_errors : bool
            If True, errors are suppressed and returned.
        return_exception_objects : bool
            If True, return exception objects instead of messages.
        make_kwargs : dict, optional
            Keyword arguments passed to ``make()``.

        Returns
        -------
        bool or tuple
            True if make() succeeded, False if skipped (already done or reserved),
            (key, error) tuple if suppress_errors=True and error occurred.
        """
        import time

        import deepdiff

        # use the legacy `_make_tuples` callback.
        make = self._make_tuples if hasattr(self, "_make_tuples") else self.make

        # Try to reserve the job (distributed mode only)
        if jobs is not None and not jobs.reserve(key):
            return False

        # Elapsed time is measured on this host's monotonic clock. The start time
        # itself is read from the server's clock when the job metadata is written.
        started = time.monotonic()

        # if make is a generator, transaction can be delayed until the final stage
        is_generator = inspect.isgeneratorfunction(make)
        if not is_generator:
            self.connection.start_transaction()

        if key in self:  # already populated
            if not is_generator:
                self.connection.cancel_transaction()
            if jobs is not None:
                jobs.complete(key)
            return False

        vanished = self._vanished_parent(key)
        if vanished is not None:
            # Another session deleted a row the key references after the key was
            # read from the key source: skip it and record no error.
            if not is_generator:
                self.connection.cancel_transaction()
            logger.info(f"Skipping {key} -> {self.full_table_name}: {vanished}")
            return False

        logger.jobs(f"Making {key} -> {self.full_table_name}")
        self.__class__._allow_insert = True

        # Record the key for a lazily-constructed upstream view. The trace is
        # built on first `self.upstream` access (see the `upstream` property),
        # so make() calls that never read upstream pay nothing. See #1493.
        self._upstream_key = dict(key)
        self._upstream = None

        # Rows this make() writes into Entry tables that carry no foreign key back
        # here -- the fan-out ingestion pattern -- record the ingesting table and
        # key, which is what makes such a row traceable without one.
        from .jobs import _get_job_version
        from .upstream import KeyVanished

        prov_token = provenance.set_ingesting(self.full_table_name, key, _get_job_version(self.connection._config))

        try:
            if not is_generator:
                make(dict(key), **(make_kwargs or {}))
            else:
                # tripartite make - transaction is delayed until the final stage
                self._upstream_phase = "fetch"
                gen = make(dict(key), **(make_kwargs or {}))
                fetched_data = next(gen)
                fetch_hash = deepdiff.DeepHash(fetched_data, ignore_iterable_order=False)[fetched_data]
                self._upstream_phase = "compute"  # make_compute reads nothing from the database
                computed_result = next(gen)  # perform the computation
                # fetch and insert inside a transaction
                self.connection.start_transaction()
                vanished = self._vanished_parent(key)
                if vanished is not None:
                    raise KeyVanished(vanished)
                self._upstream_phase = "fetch"
                if self._upstream is not None:
                    # make_fetch runs again: it fixes its made references again before reading above them
                    self._upstream._reset()
                gen = make(dict(key), **(make_kwargs or {}))  # restart make
                fetched_data = next(gen)
                if (
                    fetch_hash != deepdiff.DeepHash(fetched_data, ignore_iterable_order=False)[fetched_data]
                ):  # raise error if fetched data has changed
                    raise DataJointError("Referential integrity failed! The `make_fetch` data has changed")
                self._upstream_phase = "insert"  # continues from what the second make_fetch fixed
                gen.send(computed_result)  # insert

        except KeyVanished as error:
            # Another session deleted a row the key references after the key was
            # reserved: the key has left the key source. Skip it and record no
            # error; jobs.refresh() removes the reservation as a stale job.
            try:
                self.connection.cancel_transaction()
            except LostConnectionError:
                pass
            logger.info(f"Skipping {key} -> {self.full_table_name}: {error}")
            return False
        except (KeyboardInterrupt, SystemExit, Exception) as error:
            try:
                self.connection.cancel_transaction()
            except LostConnectionError:
                pass
            if isinstance(error, Exception) and not isinstance(error, LostConnectionError):
                # make() failed, for example inserting a row whose parent another
                # session deleted while make() ran: if a row the key references is
                # gone, the key has left the key source, and the job is skipped.
                try:
                    vanished = self._vanished_parent(key)
                except Exception:
                    vanished = None
                if vanished is not None:
                    logger.info(f"Skipping {key} -> {self.full_table_name}: {vanished}")
                    return False
            error_message = "{exception}{msg}".format(
                exception=error.__class__.__name__,
                msg=": " + str(error) if str(error) else "",
            )
            logger.jobs(f"Error making {key} -> {self.full_table_name} - {error_message}")
            if jobs is not None:
                jobs.error(key, error_message=error_message, error_stack=traceback.format_exc())
            if not suppress_errors or isinstance(error, SystemExit):
                raise
            else:
                logger.error(error)
                return key, error if return_exception_objects else error_message
        else:
            self.connection.commit_transaction()
            duration = time.monotonic() - started
            logger.jobs(f"Success making {key} -> {self.full_table_name}")

            # Update hidden job metadata if table has the columns
            if self._has_job_metadata_attrs():
                from .jobs import _get_job_version

                self._update_job_metadata(
                    key,
                    duration=duration,
                    version=_get_job_version(self.connection._config),
                )

            if jobs is not None:
                jobs.complete(key, duration=duration)
            return True
        finally:
            provenance.reset_ingesting(prov_token)
            self.__class__._allow_insert = False
            # Clear the per-make() upstream state: `_upstream = None` invalidates
            # the memoized Diagram; `_upstream_key = None` restores the "outside
            # make()" state so subsequent `self.upstream` access raises a clear
            # error via the property guard rather than silently returning a stale
            # trace from the previous call.
            self._upstream = None
            self._upstream_key = None
            self._upstream_phase = None

    def _vanished_parent(self, key: dict[str, Any]) -> str | None:
        """
        Describe the first row that ``key`` references through the primary key and that no longer exists.

        Each foreign key in the primary key is checked with one parameterized
        query, so the check does not depend on how a condition quotes values.

        Returns
        -------
        str or None
            A description of the missing row, or None if every such row exists.
        """
        connection = self.connection
        quote = connection.adapter.quote_identifier
        for parent, props in connection.dependencies.parents(self.full_table_name, primary=True):
            pairs = [(child_attr, parent_attr) for child_attr, parent_attr in props["attr_map"].items() if child_attr in key]
            if not pairs:
                continue
            where = " AND ".join(f"{quote(parent_attr)} = %s" for _, parent_attr in pairs)
            args = tuple(_query_parameter(key[child_attr], connection.adapter) for child_attr, _ in pairs)
            if connection.query(f"SELECT 1 FROM {parent} WHERE {where} LIMIT 1", args=args).fetchone() is None:
                parent_key = {parent_attr: key[child_attr] for child_attr, parent_attr in pairs}
                return f"the row {parent_key} of {parent}, which the key references, no longer exists."
        return None

    def progress(self, *restrictions: Any, display: bool = False) -> tuple[int, int]:
        """
        Report the progress of populating the table.

        Uses a single aggregation query to efficiently compute both total and
        remaining counts.

        Parameters
        ----------
        *restrictions
            Conditions to restrict key_source.
        display : bool, optional
            If True, log the progress. Default False.

        Returns
        -------
        tuple
            (remaining, total) - number of keys yet to populate and total keys.
        """
        todo = self._jobs_to_do(restrictions)

        # Get primary key attributes from key_source for join condition
        # These are the "job keys" - the granularity at which populate() works
        pk_attrs = todo.primary_key
        assert pk_attrs, "key_source must have a primary key"

        # Find common attributes between key_source and self for the join
        # This handles cases where self has additional PK attributes
        common_attrs = [attr for attr in pk_attrs if attr in self.heading.names]

        if not common_attrs:
            # No common attributes - fall back to two-query method
            total = len(todo)
            remaining = len(todo - self.proj())
        else:
            # Build a single query that computes both total and remaining
            # Using LEFT JOIN with COUNT(DISTINCT) to handle 1:many relationships
            # select only the attributes the counting query below refers to
            todo_sql = todo.proj().make_sql()
            target_sql = self.make_sql(common_attrs)

            # Get adapter for backend-specific quoting
            adapter = self.connection.adapter
            q = adapter.quote_identifier

            # Alias names for subqueries
            ks_alias = q("$ks")
            tgt_alias = q("$tgt")

            # Build join condition on common attributes
            join_cond = " AND ".join(f"{ks_alias}.{q(attr)} = {tgt_alias}.{q(attr)}" for attr in common_attrs)

            # Build DISTINCT key expression for counting unique jobs
            # Use CONCAT_WS for composite keys (supported by both MySQL and PostgreSQL)
            if len(pk_attrs) == 1:
                distinct_key = f"{ks_alias}.{q(pk_attrs[0])}"
                null_check = f"{tgt_alias}.{q(common_attrs[0])}"
            else:
                key_cols = ", ".join(f"{ks_alias}.{q(attr)}" for attr in pk_attrs)
                distinct_key = f"CONCAT_WS('|', {key_cols})"
                null_check = f"{tgt_alias}.{q(common_attrs[0])}"

            # Single aggregation query:
            # - COUNT(DISTINCT key) gives total unique jobs in key_source
            # - Remaining = jobs where no matching target row exists
            sql = f"""
                SELECT
                    COUNT(DISTINCT {distinct_key}) AS total,
                    COUNT(DISTINCT CASE WHEN {null_check} IS NULL THEN {distinct_key} END) AS remaining
                FROM ({todo_sql}) AS {ks_alias}
                LEFT JOIN ({target_sql}) AS {tgt_alias} ON {join_cond}
            """

            result = self.connection.query(sql).fetchone()
            total, remaining = result

        if display:
            logger.info(
                "%-20s" % self.__class__.__name__
                + " Completed %d of %d (%2.1f%%)   %s"
                % (
                    total - remaining,
                    total,
                    100 - 100 * remaining / (total + 1e-12),
                    datetime.datetime.strftime(datetime.datetime.now(), "%Y-%m-%d %H:%M:%S"),
                ),
            )
        return remaining, total

    def _has_job_metadata_attrs(self):
        """Check if table has hidden job metadata columns."""
        # Access _attributes directly to include hidden attributes
        all_attrs = self.heading._attributes
        return all_attrs is not None and "_job_start_time" in all_attrs

    def _update_job_metadata(self, key, duration, version):
        """
        Update hidden job metadata for the given key.

        ``_job_start_time`` is read from the server's clock: the time at which
        this statement runs, less ``duration``. Every host that populates the
        schema therefore records it on one clock, whatever time zone the host
        runs in. ``_job_duration`` is measured on the populating host.

        Parameters
        ----------
        key : dict
            Primary key identifying the row(s) to update.
        duration : float
            Computation duration in seconds, measured on the populating host.
        version : str
            Code version (truncated to 64 chars).
        """
        from .condition import make_condition

        adapter = self.connection.adapter
        pk_condition = make_condition(self, key, set())
        start_time = (
            f"{adapter.statement_timestamp_expr(3)} - {adapter.interval_expr(round(duration * 1_000_000), 'microsecond')}"
        )
        self.connection.query(
            f"UPDATE {self.full_table_name} SET _job_start_time={start_time}, _job_duration=%s, _job_version=%s "
            f"WHERE {pk_condition}",
            args=(duration, version[:64] if version else ""),
        )
