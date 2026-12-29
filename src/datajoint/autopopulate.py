"""This module defines class dj.AutoPopulate"""

from __future__ import annotations

import contextlib
import datetime
import functools
import inspect
import logging
import multiprocessing as mp
import operator
import signal
import traceback
import uuid
import warnings
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Generator

import numpy
import pandas

from . import provenance
from .condition import Not
from .errors import DataJointError, LostConnectionError
from .expression import AndList, QueryExpression
from .table import Table

if TYPE_CHECKING:
    from .jobs import Job

# noinspection PyExceptionInherit,PyCallingNonCallable

logger = logging.getLogger(__name__.split(".")[0])

# Parallel populate hands the live table and its open connection to workers by
# process inheritance, so it requires the `fork` start method. Python 3.14
# changed the default from `fork` to `forkserver`, which pickles the payload
# instead — that neither carries a live DB connection nor the table's internal
# state, and it deadlocks. Pin to `fork` where available (all POSIX platforms);
# fall back to the platform default elsewhere.
_MP_START_METHOD = "fork" if "fork" in mp.get_all_start_methods() else None


# Shown in messages. Single quotes: PostgreSQL reads "good" in double quotes as a column name.
_KEY_SCOPE_HINT = (
    "such as key_scope = Session & \"quality = 'good'\". The scope matches the key source by attribute name: "
    "if the foreign key renames an attribute, rename it in the scope too, with .proj(new='old')."
)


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


def _mapping_attributes(condition: Any) -> set[str]:
    """
    Names of the attributes that the mappings in a restriction refer to.

    Looks inside ``dj.Not`` and every collection of conditions that restriction
    accepts. Strings and query expressions contribute no names: restriction checks
    strings itself.

    Parameters
    ----------
    condition : any
        A restriction, as accepted by the ``&`` operator.

    Returns
    -------
    set[str]
        Attribute names, without JSON paths.

    Raises
    ------
    DataJointError
        If the condition is or contains an iterator, such as a generator.
    """
    if isinstance(condition, Not):
        return _mapping_attributes(condition.restriction)
    if isinstance(condition, Mapping):
        return {name.split(".", 1)[0] for name in condition}
    if isinstance(condition, numpy.void):
        return set(condition.dtype.names or ())
    if isinstance(condition, pandas.DataFrame):
        return {name for name in (*condition.columns, *condition.index.names) if name is not None}
    if isinstance(condition, (str, QueryExpression)) or inspect.isclass(condition):
        return set()
    try:
        items = iter(condition)
    except TypeError:
        return set()  # not a collection
    if items is condition:
        raise DataJointError(
            f"A key_scope cannot contain a {type(condition).__name__}: it can be read only once, "
            "but the scope is read each time the key source is built. Use a list instead."
        )
    return set().union(*map(_mapping_attributes, items))


def _parents_read(query: Any, parents: list[tuple[Table, QueryExpression]]) -> set[int]:
    """
    Indices of the primary parents whose rows a query selects and joins, or none if it does anything else.

    A query such as ``(Session & "quality = 'good'") * (Method & "method_id < 3")`` reads
    ``Session`` and ``Method`` only. Each of its rows then has the key of a row of each of
    them, under the names that the foreign keys give those keys.

    Parameters
    ----------
    query : any
        A restriction, as accepted by the ``&`` operator.
    parents : list
        The primary parents, each with its keys, renamed as in the foreign key.
    """
    if (
        not (isinstance(query, Table) or type(query) is QueryExpression)  # not a query, or an aggregation or union
        or query._top is not None
        or query._distinct
        or any(is_left for is_left, _ in query._joins)
    ):
        return set()
    read = set()
    for source in query.support:
        subquery = not isinstance(source, str)
        found = {
            i
            for i, (parent, keys) in enumerate(parents)
            if subquery or parent.support == [source]
            if all(
                name in query.heading.names
                and query.heading[name].attribute_expression == (None if subquery else keys.heading[name].attribute_expression)
                for name in keys.primary_key
            )
        }
        if subquery:
            found &= _parents_read(source, parents)
        if not found:
            return set()
        read |= found
    return read


class AutoPopulate:
    """
    Mixin class that adds automated population to Table classes.

    Auto-populated tables (Computed, Imported) inherit from both Table and
    AutoPopulate. They must implement the ``make()`` method that computes
    and inserts data for one primary key.

    Attributes
    ----------
    key_scope : restriction or None
        Restriction that narrows the keys to be populated, declared by the
        subclass as a class attribute or a property. Default None: no
        restriction. See Notes.
    key_source : QueryExpression
        Query yielding keys to be populated: the join of the parents referenced
        from the primary key, restricted by ``key_scope``. Do not override.
    jobs : Job
        Job table (``~~table_name``) for distributed processing.
    upstream : Diagram
        The tables upstream of this table and of its parts (property), each
        without restriction, with keyed reads from the upward expansion of the
        rows a key names. See the property docstring for details.

    Notes
    -----
    To populate a subset of the default keys, declare ``key_scope``. The key
    source is then ``default_key_source & key_scope``. ``key_scope`` may be
    anything the ``&`` operator accepts: a condition on key attributes (a string
    or a mapping), a table or query, ``dj.Not`` of these, or ``dj.AndList`` of
    these. It never adds, drops, or renames key attributes.

    The default key source has only the key attributes. To select keys by a
    secondary attribute of a parent, restrict the parent and use it as the scope.
    Tables match on attributes of the same name, so if the foreign key renames
    attributes, rename them in the scope too, with ``proj()``.

    A scope declared as a class attribute is evaluated when the class is defined;
    a property is evaluated each time the key source is built.

    Overriding ``key_source`` is deprecated: it gives a ``DeprecationWarning``
    when the table is populated, and will become an error in a later release.
    A class cannot have both ``key_scope`` and an overridden ``key_source``.

    Examples
    --------
    ::

        @schema
        class SessionStats(dj.Computed):
            definition = '''
            -> Session
            ---
            n_trials : int32
            '''

            key_scope = Session & "quality = 'good'"

    A batch with at least one member, and no member that lacks its result::

        key_scope = dj.AndList([
            Batch.Member,
            dj.Not(Batch.Member - MemberResult),
        ])
    """

    key_scope: Any = None
    _key_source = None  # cached default key source, without key_scope
    _key_source_parents = None  # cached parents of the default key source, each with its keys
    _key_source_override_warned = False  # set on each class that has been warned about
    _allow_insert = False
    _jobs = None
    _upstream = None  # the upstream cone, built on first use of self.upstream

    def __init_subclass__(cls, **kwargs):
        """
        Reject a class that has both ``key_scope`` and an overridden ``key_source``.

        Raises
        ------
        DataJointError
            If both are defined, in the class itself or in its bases.
        """
        super().__init_subclass__(**kwargs)
        cls._check_scope_or_override()

    @classmethod
    def _check_scope_or_override(cls) -> None:
        """Raise an error if the class has both ``key_scope`` and an overridden ``key_source``."""
        if cls._overrides_key_source() and inspect.getattr_static(cls, "key_scope") is not None:
            raise DataJointError(
                f"{cls.__name__} defines both `key_scope` and `key_source`. "
                "An overridden `key_source` would ignore `key_scope`: remove the `key_source` override."
            )

    @classmethod
    def _overrides_key_source(cls) -> bool:
        """Whether the class replaces the ``key_source`` defined here."""
        # getattr_static: accessing key_source on a table class would instantiate it
        return inspect.getattr_static(cls, "key_source") is not AutoPopulate.__dict__["key_source"]

    @property
    def upstream(self):
        """
        The tables upstream of this table and of its parts, for ``make()`` to read from.

        The cone holds every table upstream of this table or of any of its parts
        through any foreign key, primary or secondary, followed transitively,
        together with the whole group (master and parts) of every master in it
        and what is upstream of those. This table and its parts are not in it.
        The cone does not depend on a key, so ``self.upstream`` works inside and
        outside ``make()``, in every phase of a tripartite ``make()``.

        ``self.upstream[X, key]`` returns ``X`` restricted to its rows among
        those that the rows ``key`` names depend on. ``key`` names rows through
        the foreign keys of this table and of its parts, primary or secondary:
        each foreign key whose attributes ``key`` gives, with values other than
        None, names the row it references, and the read is the upward expansion
        from those rows::

            self.upstream[X, key] == (
                dj.Diagram.expand(P1 & k1, "up") + dj.Diagram.expand(P2 & k2, "up") + ...
            )[X]

        where ``Pi`` is a referenced table and ``ki`` is ``key`` mapped onto
        ``Pi`` through that foreign key, renamed attributes included. ``key`` is
        a dict, typically the ``make()`` key, optionally extended with values of
        this table's secondary foreign-key attributes or of a part's attributes.
        A foreign key that ``key`` does not give in full is left out.

        A plain ``Animal & key`` matches on shared attribute names only: when
        ``key`` holds the session alone and the session references its animal
        through a secondary attribute, it returns every animal.
        ``self.upstream[Animal, key]`` returns the session's animal.

        Two foreign keys to the same table, such as ``pre_session`` and
        ``post_session`` both referencing ``Session``, give the union of both
        rows when ``key`` holds both. To read one, pass a key with only the
        attributes of that reference, as in
        ``self.upstream[Session, {"pre_session": key["pre_session"]}]``.

        The same happens whenever two references that ``key`` gives reach one
        table by routes that do not carry the same attribute values: two
        references to that table; a renamed reference to a table that another
        reference also reaches, as with ``-> Session`` beside
        ``-> Subject.proj(control_id="subject_id")``, where the read of
        ``Subject`` holds the session's subject and the control; and a direct
        reference beside a route through a secondary reference, as with
        ``-> Rig`` beside ``-> Session`` when the session references its own
        rig and ``key`` holds the chosen ``rig_id``. Every row of such a read
        is in the row's lineage, and a key narrowed to the attributes of one
        reference reads that one: ``{"control_id": key["control_id"]}`` for the
        control, ``{"rig_id": key["rig_id"]}`` for the chosen rig. Routes that
        carry the same attribute values through primary keys, such as a
        diamond, reach the same rows. When a table above this one references a
        table twice, no narrowed key separates the two references: restrict
        the result by a value already read.

        ``X`` is a table class, a table without restriction, or the name of an
        attribute, which stands for the one table of the cone that declares it
        itself rather than through a foreign key.

        The key is required. Through DataJoint 2.3, ``self.upstream[X]`` returned
        the rows of the current ``make()`` key; it now raises.

        The result is a query expression, evaluated lazily: every fetch method
        and query operator works on it, and an empty result raises nothing.

        Raises
        ------
        DataJointError
            Without a key; for this table and its parts, which ``make()`` writes; for a table
            outside the cone; for a key that gives no foreign key of this table
            or of its parts in full; and for a table that no foreign key the key
            gives leads to.

        Examples
        --------
        ::

            # Comparison's primary key: -> Session.proj(pre_session="session_id"),
            #                          -> Session.proj(post_session="session_id")
            def make(self, key):
                both = self.upstream[Session, key].to_dicts()  # the two sessions
                pre = {"pre_session": key["pre_session"]}
                date = self.upstream[Session, pre].fetch1("session_date")
                species = self.upstream[Animal, pre].fetch1("species")  # through Session's reference
                rig = self.upstream["rig_name", pre].fetch1("rig_name")  # the table that declares rig_name
                self.insert1({**key, "summary": summarize(both, date, species, rig)})
        """
        if self._upstream is None:
            from .upstream import Upstream

            self._upstream = Upstream(self)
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

    def _check_new_primary_key_attributes(self, primary_key: list[str], fk_attribute_map: dict[str, tuple[str, str]]) -> None:
        """
        Refuse an auto-populated table whose primary key has attributes of its own.

        Called by ``Table.declare`` before a new table is created, so a table
        that already exists in the database loads and works as before. An
        Ingest or Compute table takes its whole primary key from its foreign
        keys: ``make()`` is called once for each of its rows' keys, and a
        ``make()`` that produces several rows per key puts them in a part
        table. Allowed when ``dj.config.jobs.allow_new_pk_fields_in_computed_tables``
        is True.

        Raises
        ------
        DataJointError
            If an attribute of the primary key does not come from a foreign key.
        """
        if self.connection._config.jobs.allow_new_pk_fields_in_computed_tables:
            return
        own = [attr for attr in primary_key if attr not in fk_attribute_map]
        if own:
            names = ", ".join(own)
            raise DataJointError(
                f"Auto-populated table {self.full_table_name} has primary-key attributes that do not come from "
                f"a foreign key: {names}. An Ingest or Compute table (dj.Imported or dj.Computed) takes its "
                f"whole primary key from the tables it references: make() is called once for each key of the "
                f"referenced tables. To store several rows for each key, put them in a part table, with {names} "
                f"in the part's primary key. Or reference a table that holds {names}, or declare this table as "
                f"dj.Entry (dj.Manual). Setting dj.config.jobs.allow_new_pk_fields_in_computed_tables = True "
                f"allows such a table."
            )

    @property
    def key_source(self) -> QueryExpression:
        """
        Query expression yielding keys to be populated.

        Returns the primary key values to be passed sequentially to ``make()``
        when ``populate()`` is called: the join of the parent tables referenced
        from the primary key, restricted by ``key_scope`` if the table declares it.

        Returns
        -------
        QueryExpression
            Expression yielding keys for population.

        Raises
        ------
        DataJointError
            If the primary key references no tables, if a mapping in ``key_scope``
            names an attribute that is not in the key, or if ``key_scope`` contains
            an iterator, such as a generator.

        Notes
        -----
        Do not override this property. To populate a subset of the keys, declare
        ``key_scope``.
        """
        key_source = self._default_key_source()
        scope = self.key_scope
        if scope is None:
            return key_source
        # A mapping restricts only by the attributes it shares with the query. In a scope,
        # that would silently leave out part of the declared condition.
        missing = sorted(_mapping_attributes(scope).difference(key_source.heading.names))
        if missing:
            raise DataJointError(
                f"The key_scope of {type(self).__name__} names {', '.join(f'`{name}`' for name in missing)}, "
                f"not found in the key source, which has only the key attributes: {', '.join(key_source.heading.names)}. "
                "To select keys by another attribute, use a restricted table as the scope, " + _KEY_SCOPE_HINT
            )
        return self._apply_scope(scope)

    def _default_key_source(self) -> QueryExpression:
        """
        Return the join of the parents referenced from the primary key.

        Each parent contributes its primary key, renamed as in the foreign key.

        Raises
        ------
        DataJointError
            If the primary key references no tables.
        """
        if self._key_source is None:
            parents = self.parents(primary=True, as_objects=True, foreign_key_info=True)
            if not parents:
                raise DataJointError("A table must have dependencies from its primary key for auto-populate to work")
            self._key_source_parents = [
                (parent, parent.proj(**{a: ref for a, ref in props["attr_map"].items() if a != ref}))
                for parent, props in parents
            ]
            self._key_source = functools.reduce(operator.mul, (keys for _, keys in self._key_source_parents))
        return self._key_source

    def _apply_scope(self, scope: Any) -> QueryExpression:
        """
        Return ``default_key_source & scope``, restricting the parents before the join where possible.

        ``(Session.proj() * Method.proj()) & (Session & condition)`` makes the server look
        up each selected session again. ``(Session & condition).proj() * Method.proj()``
        has the same rows and does not. A condition that only selects and joins rows of
        some of the parents therefore takes their place. The others restrict the join.
        """
        key_source = self._default_key_source()
        key = key_source.heading.names
        operands = {i: keys for i, (_, keys) in enumerate(self._key_source_parents)}
        conditions = scope if isinstance(scope, AndList) else [scope]
        remaining = AndList()
        replaced = set()
        for condition in conditions:
            query = condition() if inspect.isclass(condition) and issubclass(condition, QueryExpression) else condition
            read = _parents_read(query, self._key_source_parents)
            if (
                read
                and read.isdisjoint(replaced)
                and query.connection is self.connection
                and set(query.primary_key) == {name for i in read for name in self._key_source_parents[i][1].primary_key}
                and not set(key).intersection(query.heading.secondary_attributes)
            ):
                for i in read:
                    del operands[i]
                # A subquery keeps the condition to the columns of these parents, hidden ones included
                operands[min(read)] = query.proj().make_subquery()
                replaced |= read
            else:
                remaining.append(condition)
        if not replaced:
            return key_source & scope
        result = functools.reduce(operator.mul, (operands[i] for i in sorted(operands)))
        result._heading = result.heading.set_primary_key(key)
        return result & remaining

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

    def _checked_key_source(self) -> QueryExpression:
        """
        Return ``key_source`` for use by ``populate()``, ``progress()``, and ``jobs.refresh()``.

        An overridden ``key_source`` is checked to be a query, and the first use of the
        class gives a ``DeprecationWarning``.

        Raises
        ------
        DataJointError
            If the class has both ``key_scope`` and an overridden ``key_source``, or if
            the override is not a query.
        """
        # Checked when the class is defined, and again here: either one may be assigned later.
        self._check_scope_or_override()
        key_source = self.key_source

        # key_source is a QueryExpression subclass -- trigger instantiation
        if inspect.isclass(key_source) and issubclass(key_source, QueryExpression):
            key_source = key_source()

        if not isinstance(key_source, QueryExpression):
            raise DataJointError("Invalid key_source value")

        cls = type(self)
        # vars(cls): a subclass of a class that was warned about gets its own warning
        if cls._overrides_key_source() and not vars(cls).get("_key_source_override_warned"):
            self._warn_key_source_override(key_source)
            cls._key_source_override_warned = True
        return key_source

    def _warn_key_source_override(self, key_source: QueryExpression) -> None:
        """Warn that the class overrides ``key_source``, naming any change to the key."""
        name = type(self).__name__
        message = f"{name} overrides `key_source`. This is deprecated and will become an error in a later release. "
        parents = self.parents(primary=True, foreign_key_info=True)
        if not parents:
            # No default key source, so nothing for a key_scope to restrict
            message += (
                f"A `key_scope` cannot replace this override, because the primary key of {name} references no table. "
                "Redesign the table: form its primary key from foreign keys, "
                "and store multiple rows computed for one key in a part table."
            )
        else:
            message += f"Declare `key_scope` instead: a restriction applied to the default key source, {_KEY_SCOPE_HINT}"
            default_key = {attr for _, props in parents for attr in props["attr_map"]}
            override_key = set(key_source.primary_key)
            changes = [
                f"{verb} {', '.join(f'`{attr}`' for attr in sorted(attrs))}"
                for verb, attrs in (("lacks", default_key - override_key), ("adds", override_key - default_key))
                if attrs
            ]
            if changes:
                message += (
                    " The primary key of this override differs from that of the default key source: "
                    f"it {' and '.join(changes)}. A `key_scope` never changes the key."
                )
        # Attribute the warning to the first caller outside the library: by default,
        # Python shows a DeprecationWarning only if it comes from the user's own script.
        stacklevel = 1
        frame = inspect.currentframe()
        while frame is not None and frame.f_globals.get("__name__", "").split(".")[0] == __name__.split(".")[0]:
            frame = frame.f_back
            stacklevel += 1
        warnings.warn(message, DeprecationWarning, stacklevel=stacklevel)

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
        todo = self._checked_key_source()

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
        status tracking. Pending jobs are taken only for keys in
        ``(key_source & restrictions) - target``, as in direct mode.
        """
        if self.connection.in_transaction:
            raise DataJointError("Populate cannot be called during a transaction.")
        if processes != 1 and not self.connection.adapter.connects_to_server:
            # Worker processes cannot reach a database that lives in this process.
            # processes=None or 0 means one process per CPU.
            raise DataJointError(
                "populate() with the in-memory backend runs in one process only (processes=1): "
                "worker processes cannot reach a database that lives in this process."
            )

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
            # Take only jobs whose keys are still to do: in key_source (narrowed by the
            # caller's restrictions) and not yet in the target. A queued key may have
            # left key_source or been populated since it was queued; refresh() removes
            # such jobs. This is one subquery in the fetch, not a check per key.
            # semantic_check=False is required because the jobs table PK has
            # different lineage than key_source (see jobs.py refresh()).
            pending_query = (
                self.jobs.pending & f"scheduled_time <= {self.connection.adapter.current_timestamp_expr(3)}"
            ).restrict(self._jobs_to_do(restrictions) - self.proj(), semantic_check=False)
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
                gen = make(dict(key), **(make_kwargs or {}))
                fetched_data = next(gen)
                fetch_hash = deepdiff.DeepHash(fetched_data, ignore_iterable_order=False)[fetched_data]
                computed_result = next(gen)  # perform the computation
                # fetch and insert inside a transaction
                self.connection.start_transaction()
                vanished = self._vanished_parent(key)
                if vanished is not None:
                    raise KeyVanished(vanished)
                gen = make(dict(key), **(make_kwargs or {}))  # restart make
                fetched_data = next(gen)
                if (
                    fetch_hash != deepdiff.DeepHash(fetched_data, ignore_iterable_order=False)[fetched_data]
                ):  # raise error if fetched data has changed
                    raise DataJointError("Referential integrity failed! The `make_fetch` data has changed")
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

        ``total`` counts the keys of key_source; ``remaining`` counts those
        that have no matching row in the table yet.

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
        total = len(todo)
        remaining = len(todo - self.proj())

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
