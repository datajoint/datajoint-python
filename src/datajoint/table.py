import collections
import contextlib
import copy
import csv
import inspect
import itertools
import json
import logging
import re
import uuid
import warnings
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas

from . import foreign_key_catalog, provenance
from .condition import AndList, make_condition
from .declare import alter, declare, parse_foreign_key_reference
from .dependencies import extract_master, topo_sort
from .errors import (
    AccessError,
    DataJointError,
    DuplicateError,
    IntegrityError,
    UnknownAttributeError,
)
from .expression import QueryExpression
from .heading import Heading
from .staged_insert import staged_insert1 as _staged_insert1
from .utils import is_camel_case, user_choice

logger = logging.getLogger(__name__.split(".")[0])

_NOT_GIVEN = object()  # an argument that was not passed

# Note: Foreign key error parsing is now handled by adapter methods
# Legacy regexp and query kept for reference but no longer used


def _substitute_database(ddl: str, database: str) -> str:
    """Replace the adapter-inserted schema placeholder in DDL.

    Matches the exact quoted fragment produced by the PostgreSQL adapter for
    enum type qualification (``'"{database}".'`` — see adapters/postgres.py)
    rather than the bare token, and uses ``str.replace`` rather than
    ``str.format``, so braces in user-supplied comments and enum values —
    including a literal ``{database}`` — pass through verbatim.
    """
    return ddl.replace('"{database}".', f'"{database}".')


@dataclass
class ValidationResult:
    """
    Result of table.validate() call.

    Attributes:
        is_valid: True if all rows passed validation
        errors: List of (row_index, field_name, error_message) tuples
        rows_checked: Number of rows that were validated
    """

    is_valid: bool
    errors: list = field(default_factory=list)  # list of (row_index, field_name | None, message)
    rows_checked: int = 0

    def __bool__(self) -> bool:
        """Allow using ValidationResult in boolean context."""
        return self.is_valid

    def raise_if_invalid(self):
        """Raise DataJointError if validation failed."""
        if not self.is_valid:
            raise DataJointError(self.summary())

    def summary(self) -> str:
        """Return formatted error summary."""
        if self.is_valid:
            return f"Validation passed: {self.rows_checked} rows checked"
        lines = [f"Validation failed: {len(self.errors)} error(s) in {self.rows_checked} rows"]
        for row_idx, field_name, message in self.errors[:10]:  # Show first 10 errors
            field_str = f" in field '{field_name}'" if field_name else ""
            lines.append(f"  Row {row_idx}{field_str}: {message}")
        if len(self.errors) > 10:
            lines.append(f"  ... and {len(self.errors) - 10} more errors")
        return "\n".join(lines)


class Table(QueryExpression):
    """
    Table is an abstract class that represents a table in the schema.
    It implements insert and delete methods and inherits query functionality.
    To make it a concrete class, override the abstract properties specifying the connection,
    table name, database, and definition.
    """

    _table_name = None  # must be defined in subclass
    _declaring_foreign_keys = None  # the foreign keys while declare() runs the declaration hook

    # These properties must be set by the schema decorator (schemas.py) at class level
    # or by FreeTable at instance level
    database = None
    declaration_context = None

    @property
    def table_name(self):
        # For UserTable subclasses, table_name is computed by the metaclass.
        # Delegate to the class's table_name if _table_name is not set.
        if self._table_name is None:
            return type(self).table_name
        return self._table_name

    @property
    def class_name(self):
        return self.__class__.__name__

    @property
    def tier(self):
        """
        The table's tier: ``"Lookup"``, ``"Entry"``, ``"Ingest"`` or ``"Compute"``.

        A part table has its master's tier. ``Manual``, ``Imported`` and
        ``Computed`` are aliases of ``Entry``, ``Ingest`` and ``Compute``, so a
        table declared with an old name reports the new one. On a user table
        class it is also available on the class itself, as in ``Session.tier``.
        ``None`` when the table has no tier.
        """
        from .user_tables import UserTable, _tier_of_class, _tier_of_table_name

        if isinstance(self, UserTable):
            return _tier_of_class(type(self))
        return _tier_of_table_name(self._table_name)

    @property
    def heading(self):
        """
        Return the table's heading, or raise a helpful error if not configured.

        Overrides QueryExpression.heading to provide a clear error message
        when the table is not properly associated with an activated schema.
        For the library's base classes (Lookup, Entry, etc.), returns None to
        support introspection (e.g., help()).
        """
        if self._heading is None:
            from .user_tables import _base_tier_classes

            # Don't raise for the library's own base classes -- they're used for
            # introspection. Compared by class, not by name, so a user table
            # named like a tier still gets the error.
            if type(self) in _base_tier_classes:
                return None
            raise DataJointError(
                f"Table `{self.__class__.__name__}` is not properly configured. "
                "Ensure the schema is activated before using the table. "
                "Example: schema.activate('database_name') or schema = dj.Schema('database_name')"
            )
        return self._heading

    @property
    def definition(self):
        raise NotImplementedError("Subclasses of Table must implement the `definition` property")

    def declare(self, context=None):
        """
        Declare the table in the schema based on self.definition.

        Parameters
        ----------
        context : dict, optional
            The context for foreign key resolution. If None, foreign keys are
            not allowed.
        """
        if self.connection.in_transaction:
            raise DataJointError("Cannot declare new tables inside a transaction, e.g. from inside a populate/make call")
        # Validate class name #1150
        class_name = self.class_name
        if "_" in class_name:
            warnings.warn(
                f"Table class name `{class_name}` contains underscores. CamelCase names without underscores are recommended.",
                UserWarning,
                stacklevel=2,
            )
            class_name = class_name.replace("_", "")
        if not is_camel_case(class_name):
            raise DataJointError(
                f"Table class name `{self.class_name}` is invalid. "
                "Class names must be in CamelCase, starting with a capital letter."
            )
        foreign_keys = []
        sql, _external_stores, primary_key, fk_attribute_map, pre_ddl, post_ddl = declare(
            self.full_table_name,
            self.definition,
            context,
            self.connection.adapter,
            config=self.connection._config,
            foreign_keys=foreign_keys,
            enforce_primary_key_defaults=not self.is_declared,
        )

        # Declaration hook for validation (Part overrides it).
        # An override written for the two-argument hook of DataJoint 2.3 still
        # works: it is called without the foreign keys, and the hooks of this
        # library read them from the table while it is being declared.
        self._declaring_foreign_keys = foreign_keys
        try:
            try:
                inspect.signature(self._declare_check).bind(primary_key, fk_attribute_map, foreign_keys)
            except TypeError:
                self._declare_check(primary_key, fk_attribute_map)
            else:
                self._declare_check(primary_key, fk_attribute_map, foreign_keys)
        finally:
            self._declaring_foreign_keys = None
        from .autopopulate import AutoPopulate

        if isinstance(self, AutoPopulate):
            # only a new table is checked: a table already in the database is never declared again
            self._check_primary_foreign_key(primary_key, fk_attribute_map)
            self._check_new_primary_key_attributes(primary_key, fk_attribute_map)

        # A jobs table is declared only for an existing table, so one found under the
        # name of a table not yet declared was left by an earlier table of that name
        # (by a plain DROP TABLE, or by drop() in earlier releases). The new
        # table would inherit its records and skip their keys in populate().
        existed = self.is_declared
        leftover_jobs = _own_jobs_table(self)
        if leftover_jobs is not None and not existed:
            logger.warning(
                f"Dropping jobs table {leftover_jobs.full_table_name}, left by an earlier table "
                f"{self.full_table_name}, before declaring the new one."
            )
            leftover_jobs.drop_quick()

        sql = _substitute_database(sql, self.database)
        recorded_foreign_keys = None
        if self.connection.adapter.records_foreign_keys:
            # The engine does not enforce these foreign keys; DataJoint records and checks them
            sql, recorded_foreign_keys = self.connection.adapter.split_foreign_keys(sql)
            if self.is_declared:
                # CREATE TABLE IF NOT EXISTS leaves the table as it is, and so its records
                recorded_foreign_keys = None
        try:
            # Execute pre-DDL statements (e.g., CREATE TYPE for PostgreSQL enums)
            for ddl in pre_ddl:
                try:
                    self.connection.query(_substitute_database(ddl, self.database))
                except Exception:
                    # Ignore errors (type may already exist)
                    pass
            self.connection.query(sql)
            # Execute post-DDL statements (e.g., COMMENT ON for PostgreSQL)
            for ddl in post_ddl:
                self.connection.query(_substitute_database(ddl, self.database))
            if recorded_foreign_keys is not None:
                foreign_key_catalog.record(self.connection, self.full_table_name, recorded_foreign_keys)
        except AccessError as error:
            # Only suppress if table already exists (idempotent declaration)
            # Otherwise raise - user needs to know about permission issues
            if self.is_declared:
                return
            raise AccessError(
                f"Cannot declare table {self.full_table_name}. "
                f"Check that you have CREATE privilege on schema `{self.database}` "
                f"and REFERENCES privilege on any referenced parent tables. {error}"
            ) from None

        # Populate lineage table for this table's attributes
        self._populate_lineage(primary_key, fk_attribute_map)

        # An auto-populated table's jobs table is declared with it, so running
        # populate() never changes the schema
        if isinstance(self, AutoPopulate):
            from .jobs import declare_jobs_table

            declared = FreeTable(self.connection, self.full_table_name)
            try:
                declare_jobs_table(declared)
            except Exception as error:
                # A table is declared together with its jobs table: one that
                # cannot have a jobs table is not declared either.
                if not existed:
                    declared.drop_quick()
                raise DataJointError(
                    f"Cannot declare {self.full_table_name}: its jobs table cannot be declared: {error}"
                ) from error

    def _declare_check(self, primary_key, fk_attribute_map, foreign_keys=None):
        """
        Hook for declaration-time validation. Subclasses can override.

        Called before the table is created in the database. Override this method
        to add validation logic (e.g., Part checks its foreign keys against its
        master).

        Parameters
        ----------
        primary_key : list
            List of primary key attribute names.
        fk_attribute_map : dict
            Dict mapping child_attr -> (parent_table, parent_attr).
        foreign_keys : list, optional
            One entry per foreign key, with its parent, attribute map, and
            whether it is in the primary key and nullable (see
            :func:`~datajoint.declare.prepare_declare`). An override may leave
            this parameter out, as in DataJoint 2.3; it is then called with the
            first two arguments only.
        """
        pass  # Default: no validation

    def _populate_lineage(self, primary_key, fk_attribute_map):
        """
        Populate the ~lineage table with lineage information for this table's attributes.

        Lineage is stored for:
        - All FK attributes (traced to their origin)
        - Native primary key attributes (lineage = self)

        Parameters
        ----------
        primary_key : list
            List of primary key attribute names.
        fk_attribute_map : dict
            Dict mapping child_attr -> (parent_table, parent_attr).
        """
        from .lineage import (
            ensure_lineage_table,
            get_lineage,
            delete_table_lineages,
            insert_lineages,
        )

        # Ensure the ~lineage table exists
        ensure_lineage_table(self.connection, self.database)

        # Delete any existing lineage entries for this table (for idempotent re-declaration)
        delete_table_lineages(self.connection, self.database, self.table_name)

        entries = []

        # FK attributes: copy lineage from parent (whether in PK or not)
        for attr, (parent_table, parent_attr) in fk_attribute_map.items():
            # Parse parent table name: `schema`.`table` or "schema"."table" -> (schema, table)
            parent_db, parent_tbl = self.connection.adapter.split_full_table_name(parent_table)

            # Get parent's lineage for this attribute
            parent_lineage = get_lineage(self.connection, parent_db, parent_tbl, parent_attr)
            if parent_lineage:
                # Copy parent's lineage
                entries.append((self.table_name, attr, parent_lineage))
            else:
                # Parent doesn't have lineage entry - use parent as origin
                # This can happen for legacy/external schemas without lineage tracking
                lineage = f"{parent_db}.{parent_tbl}.{parent_attr}"
                entries.append((self.table_name, attr, lineage))
                logger.warning(
                    f"Lineage for `{parent_db}`.`{parent_tbl}`.`{parent_attr}` not found "
                    f"(parent schema's ~lineage table may be missing or incomplete). "
                    f"Using it as origin. Once the parent schema's lineage is rebuilt, "
                    f"run schema.rebuild_lineage() on this schema to correct the lineage."
                )

        # Native PK attributes (in PK but not FK): this table is the origin
        for attr in primary_key:
            if attr not in fk_attribute_map:
                lineage = f"{self.database}.{self.table_name}.{attr}"
                entries.append((self.table_name, attr, lineage))

        if entries:
            insert_lineages(self.connection, self.database, entries)

    def _refresh_lineage(self, context=None):
        """
        Re-derive ``~lineage`` rows from the current definition and overwrite them.

        Called by ``@schema`` decoration on every pass — including when the table
        is already declared — so that stale rows from earlier DataJoint versions
        or partial declares do not survive a redeclare. The actual deletion +
        re-insertion happens in ``_populate_lineage``; this method just parses
        the definition to obtain ``primary_key`` and ``fk_attribute_map`` without
        executing any DDL.

        Errors during refresh (e.g. missing write permission on ``~lineage``) are
        logged and swallowed; a stale row is preferable to a failed import.
        """
        try:
            (
                _,
                _,
                primary_key,
                fk_attribute_map,
                _,
                _,
            ) = declare(
                self.full_table_name,
                self.definition,
                context,
                self.connection.adapter,
                config=self.connection._config,
                enforce_primary_key_defaults=False,
            )
            self._populate_lineage(primary_key, fk_attribute_map)
        except Exception as exc:  # noqa: BLE001 — defensive; see docstring
            logger.warning(
                f"Could not refresh lineage for {self.full_table_name}: {exc}. "
                "If you encounter `different lineages` errors, run "
                "`schema.rebuild_lineage()` to rebuild from current FK definitions."
            )

    def alter(self, prompt=True, context=None):
        """
        Alter the table definition from self.definition

        Parameters
        ----------
        prompt : bool, optional
            If True (default), show the ALTER statement and ask for confirmation.
        context : dict, optional
            Namespace that resolves the definition's foreign key references.
            Defaults to the table's declaration context, so the table alters the
            same way wherever this is called from; a table without one uses the
            caller's namespace.

        Raises
        ------
        AccessError
            If the server refuses the change. The table stays as it was.
        DataJointError
            If called inside a transaction, or on the in-memory backend, whose
            schemas are revised by declaring them again. On PostgreSQL, alter()
            runs its statements in a transaction of its own, so that a failure in
            any of them leaves the table as it was.
        """
        if not self.connection.adapter.supports_alter:
            raise DataJointError(
                "alter() is not available on the in-memory backend: declare the schema again with the new definitions."
            )
        if self.connection.in_transaction:
            raise DataJointError("Cannot update table declaration inside a transaction, e.g. from inside a populate/make call")
        if context is None:
            context = self.declaration_context
        if context is None:
            # f_back is alter()'s caller, so this cannot move into a helper
            frame = inspect.currentframe().f_back
            context = dict(frame.f_globals, **frame.f_locals)
            del frame
        old_definition = self._describe(context, strict=True)
        adapter = self.connection.adapter
        sql, _external_stores, pre_ddl = alter(
            self.definition,
            old_definition,
            context,
            adapter,
            full_table_name=self.full_table_name,
        )
        if not sql:
            if prompt:
                logger.warning("Nothing to alter.")
        else:
            # Same two steps declare() performs on its own output: substitute the
            # adapter's schema placeholder, and issue any pre-DDL the attribute
            # types depend on.
            sql = [_substitute_database(statement, self.database) for statement in sql]
            if not prompt or user_choice(";\n".join(sql) + "\n\nExecute?") == "yes":
                try:
                    # The pre-DDL runs before the transaction below: an error
                    # inside it, such as a type that already exists, would abort
                    # the transaction on PostgreSQL. A type created here for an
                    # alter that then fails stays in the schema, unused.
                    for ddl in pre_ddl:
                        try:
                            self.connection.query(_substitute_database(ddl, self.database))
                        except Exception as error:
                            # Enum type names are content hashes shared by every
                            # table in the schema using the same value set, so the
                            # type may already exist. Logged rather than dropped:
                            # a genuine failure surfaces on the ALTER below.
                            logger.debug("pre-DDL skipped (%s): %s", error, ddl)
                    # Where the change takes several statements (PostgreSQL), a
                    # failure in any of them leaves the table as it was.
                    with self.connection.transaction if adapter.supports_transactional_ddl else contextlib.nullcontext():
                        for statement in sql:
                            self.connection.query(statement)
                except AccessError as error:
                    raise AccessError(f"Cannot alter table {self.full_table_name}. {error}") from None
                # reset heading
                self.__class__._heading = Heading(table_info=self.heading.table_info)
                if prompt:
                    logger.info("Table altered")

    def _copy_for_projection(self):
        """
        Return the plain query expression that ``proj()`` modifies.

        A projection of a table is a query, never a table: it has none of the
        table's methods, such as ``insert`` or ``delete``. The fields are copied
        through their properties, so a lazily loaded heading is loaded, and the
        restriction list is a new list, not shared with the table.

        Returns
        -------
        QueryExpression
            A query expression with the table's heading, restriction and limit.
        """
        # Copy every field that QueryExpression declares: a field added there and not
        # copied here would be silently dropped from projections of tables.
        result = QueryExpression()
        result._connection = self.connection
        result._support = [self.full_table_name]
        result._heading = self.heading
        result._original_heading = self._original_heading
        result._restriction = AndList(self.restriction)
        result._restriction_attributes = set(self.restriction_attributes)
        result._restriction_attributes_exact = self._restriction_attributes_exact
        result._joins = list(self._joins)
        result._top = self._top
        result._distinct = self._distinct
        result._keyed = self._keyed
        result._hidden_columns = self._hidden_columns
        return result

    # The heading the table was declared with, set only on a table returned by
    # ``unhide()``, whose own heading shows some hidden attributes.
    _declared_heading = None

    def unhide(self, *names):
        """
        Return this table with hidden attributes made visible.

        A hidden attribute is a column whose name starts with an underscore, such
        as ``_job_start_time``, ``_job_duration`` and ``_job_version`` (job
        metadata), ``_prov`` (Entry provenance) and ``_singleton`` (the key of a
        table that declares none). DataJoint maintains them. They are left out of
        the heading, of every fetch and of every operator, and ``unhide`` is the
        one way to read them or to restrict by them.

        ``unhide`` is not a projection. The result is an instance of the same
        table class that names the same database table and selects the same rows,
        with its restriction kept; only its heading changes. It is a restricted
        table wherever one is accepted: a diagram seed, ``delete()``, and a
        restriction of ``populate()``. An unhidden attribute keeps its name,
        underscore included, and is an ordinary visible attribute: it is fetched,
        shown, restricted by mapping or by string, and kept or renamed by
        ``proj``. Joins match on it like any other attribute, so joining two
        tables that both unhide the same name (two unrelated ``_job_start_time``
        columns) is refused; unhide only the names needed, or rename one side.

        A condition string that names a hidden column of the table is passed to
        the database as written and works: ``Analysis & "_job_version = 'v1'"``
        selects the rows whose ``_job_version`` is ``'v1'``. Writing it on the
        unhidden table states the intent more clearly, as in
        ``Subject.unhide("_prov") & "_prov IS NULL"``.

        ``insert``, ``insert1`` and ``update1`` never write a hidden column, also
        when called on an unhidden table, and ``describe()`` returns the table's
        definition.

        Parameters
        ----------
        *names : str
            The hidden attributes to make visible. With no names, every hidden
            attribute of the table is made visible.

        Returns
        -------
        Table
            An instance of this table's class, restricted like this one.

        Raises
        ------
        DataJointError
            If a name is not a hidden attribute of this table: a visible
            attribute or an attribute the table does not have. Naming an
            attribute that is already unhidden, or naming one twice, is allowed
            and changes nothing.

        Examples
        --------
        >>> Analysis.unhide().to_dicts()  # with _job_start_time, _job_duration, _job_version
        >>> Analysis.unhide("_job_version") & {"_job_version": "a1b2c3d"}
        >>> Subject.unhide("_prov") & {"_prov.source.system": "PyRat"}
        """
        heading = self.heading
        heading.attributes  # load a lazily loaded heading
        hidden = [name for name, attr in heading._attributes.items() if attr.is_hidden]
        if not names:
            names = hidden
        else:
            for name in names:
                if not isinstance(name, str):
                    raise DataJointError(f"unhide() takes attribute names, not {name!r}.")
                if name in hidden or self._is_hidden_column(name):
                    continue  # hidden, or already unhidden: unhiding it again changes nothing
                reason = "it is a visible attribute" if name in heading.names else "the table has no such attribute"
                raise DataJointError(
                    f"Cannot unhide `{name}` in {self.class_name}: {reason}. "
                    f"Hidden attributes: {', '.join(hidden) if hidden else 'none'}."
                )
        unhidden = copy.copy(heading)
        unhidden._attributes = {
            name: attr._replace(is_hidden=False) if name in names else attr for name, attr in heading._attributes.items()
        }
        result = copy.copy(self)
        result._heading = unhidden
        result._declared_heading = self._declared_heading if self._declared_heading is not None else heading
        return result

    def _plain(self):
        """
        This table with its declared heading: the attributes that ``unhide()``
        made visible are hidden again. The restriction is kept.
        """
        if self._declared_heading is None:
            return self
        result = copy.copy(self)
        result._heading = self._declared_heading
        result._declared_heading = None
        return result

    @property
    def _hidden_columns(self):
        """The names of this table's columns that its heading hides."""
        heading = self.heading
        if heading is None:
            return frozenset()
        if heading._attributes is None:
            heading.attributes  # load a lazily loaded heading
        return frozenset(name for name, attr in heading._attributes.items() if attr.is_hidden)

    def _is_hidden_column(self, name):
        """Whether ``name`` is a column of this table that its declared heading hides."""
        heading = self.heading if self._declared_heading is None else self._declared_heading
        if heading._attributes is None:
            heading.attributes  # load a lazily loaded heading
        attr = heading._attributes.get(name)
        return attr is not None and attr.is_hidden

    def _unhide_call(self, name):
        """The call that unhides ``name`` on this table, as a user writes it in an error message."""
        return f'{self.class_name}.unhide("{name}")'

    def _hidden_attribute_error(self, name, operation):
        """The error for a hidden attribute of this table passed to ``operation``."""
        return DataJointError(
            f"`{name}` is a hidden attribute of {self.class_name}. DataJoint maintains hidden "
            f"attributes, and {operation} never writes them. To leave it out of an insert, set "
            f"ignore_extra_fields=True."
        )

    def from_clause(self, fields=None):
        """
        Return the FROM clause of SQL SELECT statements.

        Parameters
        ----------
        fields : list, optional
            Ignored: a table has no subqueries to narrow.

        Returns
        -------
        str
            The full table name for use in SQL FROM clauses.
        """
        return self.full_table_name

    def get_select_fields(self, select_fields=None):
        """
        Return the selected attributes from the SQL SELECT statement.

        Parameters
        ----------
        select_fields : list, optional
            List of attribute names to select. If None, selects all attributes.

        Returns
        -------
        str
            The SQL field selection string.
        """
        return "*" if select_fields is None else self.heading.project(select_fields).as_sql

    def parents(self, primary=None, as_objects=False, foreign_key_info=False):
        """
        Return the list of parent tables.

        Parameters
        ----------
        primary : bool, optional
            If None, then all parents are returned. If True, then only foreign keys
            composed of primary key attributes are considered. If False, return
            foreign keys including at least one secondary attribute.
        as_objects : bool, optional
            If False, return table names. If True, return table objects.
        foreign_key_info : bool, optional
            If True, each element in result also includes foreign key info.

        Returns
        -------
        list
            List of parents as table names or table objects with (optional) foreign
            key information.
        """
        nodes = list(self.connection.dependencies.parents(self.full_table_name, primary))
        if as_objects:
            nodes = [(FreeTable(self.connection, name), props) for name, props in nodes]
        if not foreign_key_info:
            nodes = [name for name, props in nodes]
        return nodes

    def children(self, primary=None, as_objects=False, foreign_key_info=False):
        """
        Return the list of child tables.

        Parameters
        ----------
        primary : bool, optional
            If None, then all children are returned. If True, then only foreign keys
            composed of primary key attributes are considered. If False, return
            foreign keys including at least one secondary attribute.
        as_objects : bool, optional
            If False, return table names. If True, return table objects.
        foreign_key_info : bool, optional
            If True, each element in result also includes foreign key info.

        Returns
        -------
        list
            List of children as table names or table objects with (optional) foreign
            key information.
        """
        nodes = list(self.connection.dependencies.children(self.full_table_name, primary))
        if as_objects:
            nodes = [(FreeTable(self.connection, name), props) for name, props in nodes]
        if not foreign_key_info:
            nodes = [name for name, props in nodes]
        return nodes

    def descendants(self, as_objects=False):
        """
        Return list of descendant tables in topological order.

        Parameters
        ----------
        as_objects : bool, optional
            If False (default), return a list of table names. If True, return a
            list of table objects.

        Returns
        -------
        list
            List of descendant tables in topological order.
        """
        return [
            FreeTable(self.connection, node) if as_objects else node
            for node in self.connection.dependencies.descendants(self.full_table_name)
        ]

    def ancestors(self, as_objects=False):
        """
        Return list of ancestor tables in topological order.

        Parameters
        ----------
        as_objects : bool, optional
            If False (default), return a list of table names. If True, return a
            list of table objects.

        Returns
        -------
        list
            List of ancestor tables in topological order.
        """
        return [
            FreeTable(self.connection, node) if as_objects else node
            for node in self.connection.dependencies.ancestors(self.full_table_name)
        ]

    def parts(self, as_objects=False):
        """
        Return part tables for this master table.

        Parameters
        ----------
        as_objects : bool, optional
            If False (default), the output is a list of full table names. If True,
            return table objects.

        Returns
        -------
        list
            List of part table names or table objects.
        """
        self.connection.dependencies.load(force=False)
        nodes = [node for node in self.connection.dependencies.nodes if node.startswith(self.full_table_name[:-1] + "__")]
        return [FreeTable(self.connection, c) for c in nodes] if as_objects else nodes

    @property
    def _declared_primary_key(self):
        """
        The primary key as declared in the database, hidden attributes included.

        A singleton table's primary key is the hidden ``_singleton``, which
        ``primary_key`` leaves out.
        """
        self.heading.attributes  # load the heading  # noqa: B018
        return [name for name, attr in self.heading._attributes.items() if attr.in_key]

    @property
    def is_declared(self):
        """
        Check if the table is declared in the schema.

        Returns
        -------
        bool
            True if the table is declared in the schema.
        """
        query = self.connection.adapter.get_table_info_sql(self.database, self.table_name)
        return self.connection.query(query).rowcount > 0

    @property
    def full_table_name(self):
        """
        Return the full table name in the schema.

        Returns
        -------
        str
            Full table name in the format `database`.`table_name`.
        """
        if self.database is None or self.table_name is None:
            raise DataJointError(
                f"Class {self.__class__.__name__} is not associated with a schema. "
                "Apply a schema decorator or use schema() to bind it."
            )
        return self.adapter.make_full_table_name(self.database, self.table_name)

    @property
    def adapter(self):
        """Database adapter for backend-agnostic SQL generation."""
        return self.connection.adapter

    def update1(self, row):
        """
        Update one existing entry in the table.

        Caution: In DataJoint the primary modes for data manipulation is to ``insert`` and
        ``delete`` entire records since referential integrity works on the level of records,
        not fields. Therefore, updates are reserved for corrective operations outside of main
        workflow. Use UPDATE methods sparingly with full awareness of potential violations of
        assumptions.

        The primary key attributes must always be provided.

        Parameters
        ----------
        row : dict
            A dict containing the primary key values and the attributes to update.
            Setting an attribute value to None will reset it to the default value (if any).

        Examples
        --------
        >>> table.update1({'id': 1, 'value': 3})  # update value in record with id=1
        >>> table.update1({'id': 1, 'value': None})  # reset value to default
        """
        if self._declared_heading is not None:
            # an unhidden table updates as the table: hidden columns stay unwritable
            return self._plain().update1(row)
        # argument validations
        if not isinstance(row, collections.abc.Mapping):
            raise DataJointError("The argument of update1 must be dict-like.")
        if not set(row).issuperset(self.primary_key):
            raise DataJointError("The argument of update1 must supply all primary key values.")
        hidden = next((k for k in row if self._is_hidden_column(k)), None)
        if hidden is not None:
            raise DataJointError(
                f"`{hidden}` is a hidden attribute of {self.class_name}. DataJoint maintains hidden "
                "attributes, and update1 never writes them."
            )
        try:
            raise DataJointError("Attribute `%s` not found." % next(k for k in row if k not in self.heading.names))
        except StopIteration:
            pass  # ok
        if len(self.restriction):
            raise DataJointError("Update cannot be applied to a restricted table.")
        key = {k: row[k] for k in self.primary_key}
        if len(self & key) != 1:
            raise DataJointError("Update can only be applied to one existing entry.")
        # UPDATE query
        row = [self.__make_placeholder(k, v, row=row) for k, v in row.items() if k not in self.primary_key]
        assignments = ",".join(f"{self.adapter.quote_identifier(r[0])}={r[1]}" for r in row)
        where = make_condition(self, key, set())
        if self.adapter.records_foreign_keys:
            foreign_key_catalog.check_update(self, where, {r[0]: (r[1], r[2]) for r in row})
        query = "UPDATE {table} SET {assignments} WHERE {where}".format(
            table=self.full_table_name,
            assignments=assignments,
            where=where,
        )
        self.connection.query(query, args=list(r[2] for r in row if r[2] is not None))

    def validate(self, rows, *, ignore_extra_fields=False) -> ValidationResult:
        """
        Validate rows without inserting them.

        Validates:
            - Field existence (all fields must be in table heading)
            - Row format (correct number of attributes for positional inserts)
            - Codec validation (type checking via codec.validate())
            - NULL constraints (non-nullable fields must have values)
            - Primary key completeness (all PK fields must be present)
            - UUID format and JSON serializability

        Cannot validate (database-enforced):
            - Foreign key constraints
            - Unique constraints (other than PK)
            - Custom MySQL constraints

        Parameters
        ----------
        rows : iterable
            Same format as insert() - iterable of dicts, tuples, numpy records,
            or a pandas DataFrame.
        ignore_extra_fields : bool, optional
            If True, ignore fields not in the table heading.

        Returns
        -------
        ValidationResult
            Result with is_valid, errors list, and rows_checked count.

        Examples
        --------
        >>> result = table.validate(rows)
        >>> if result:
        ...     table.insert(rows)
        ... else:
        ...     print(result.summary())
        """
        if self._declared_heading is not None:
            return self._plain().validate(rows, ignore_extra_fields=ignore_extra_fields)
        errors = []

        # Convert DataFrame to records
        if isinstance(rows, pandas.DataFrame):
            rows = rows.reset_index(drop=len(rows.index.names) == 1 and not rows.index.names[0]).to_records(index=False)

        # Convert Path (CSV) to list of dicts
        if isinstance(rows, Path):
            with open(rows, newline="") as data_file:
                rows = list(csv.DictReader(data_file, delimiter=","))

        rows = list(rows)  # Materialize iterator
        row_count = len(rows)

        for row_idx, row in enumerate(rows):
            # Validate row format and fields
            row_dict = None
            try:
                if isinstance(row, np.void):  # numpy record
                    fields = list(row.dtype.fields.keys())
                    row_dict = {name: row[name] for name in fields}
                elif isinstance(row, collections.abc.Mapping):
                    fields = list(row.keys())
                    row_dict = dict(row)
                else:  # positional tuple/list
                    if len(row) != len(self.heading):
                        errors.append(
                            (
                                row_idx,
                                None,
                                f"Incorrect number of attributes: {len(row)} given, {len(self.heading)} expected",
                            )
                        )
                        continue
                    fields = list(self.heading.names)
                    row_dict = dict(zip(fields, row))
            except TypeError:
                errors.append((row_idx, None, f"Invalid row type: {type(row).__name__}"))
                continue

            # Check for unknown fields
            if not ignore_extra_fields:
                for field_name in fields:
                    if self._is_hidden_column(field_name):
                        errors.append(
                            (row_idx, field_name, f"Field '{field_name}' is a hidden attribute, which insert never writes")
                        )
                    elif field_name not in self.heading:
                        errors.append((row_idx, field_name, f"Field '{field_name}' not in table heading"))

            # Validate each field value
            for name in self.heading.names:
                if name not in row_dict:
                    # Check if field is required (non-nullable, no default, not autoincrement)
                    attr = self.heading[name]
                    if not attr.nullable and attr.default is None and not attr.autoincrement:
                        errors.append((row_idx, name, f"Required field '{name}' is missing"))
                    continue

                value = row_dict[name]
                attr = self.heading[name]

                # Skip validation for None values on nullable columns
                if value is None:
                    if not attr.nullable and attr.default is None:
                        errors.append((row_idx, name, f"NULL value not allowed for non-nullable field '{name}'"))
                    continue

                # Codec validation
                if attr.codec:
                    try:
                        attr.codec.validate(value)
                    except (TypeError, ValueError) as e:
                        errors.append((row_idx, name, f"Codec validation failed: {e}"))
                        continue

                # UUID validation
                if attr.uuid and not isinstance(value, uuid.UUID):
                    try:
                        uuid.UUID(value)
                    except (AttributeError, TypeError, ValueError):
                        errors.append((row_idx, name, f"Invalid UUID format: {value}"))
                        continue

                # JSON serialization check
                if attr.json:
                    try:
                        json.dumps(value)
                    except (TypeError, ValueError) as e:
                        errors.append((row_idx, name, f"Value not JSON serializable: {e}"))
                        continue

                # Numeric NaN check
                if attr.numeric and value != "" and not isinstance(value, (bool, np.bool_)):
                    try:
                        if np.isnan(float(value)):
                            # NaN is allowed - will be converted to NULL
                            pass
                    except (TypeError, ValueError):
                        # Not a number that can be checked for NaN - let it pass
                        pass

            # Check primary key completeness
            for pk_field in self.primary_key:
                if pk_field not in row_dict or row_dict[pk_field] is None:
                    pk_attr = self.heading[pk_field]
                    if not pk_attr.autoincrement:
                        errors.append((row_idx, pk_field, f"Primary key field '{pk_field}' is missing or NULL"))

        return ValidationResult(is_valid=len(errors) == 0, errors=errors, rows_checked=row_count)

    def insert1(self, row, **kwargs):
        """
        Insert one data record into the table.

        For ``kwargs``, see ``insert()``.

        Parameters
        ----------
        row : numpy.void, dict, or sequence
            A numpy record, a dict-like object, or an ordered sequence to be inserted
            as one row.
        **kwargs
            Additional arguments passed to ``insert()``.

        See Also
        --------
        insert : Insert multiple data records.
        """
        self.insert((row,), **kwargs)

    @property
    def staged_insert1(self):
        """
        Context manager for staged insert with direct object storage writes.

        Use this for large objects like Zarr arrays where copying from local storage
        is inefficient. Allows writing directly to the destination storage before
        finalizing the database insert.

        Example:
            with table.staged_insert1 as staged:
                staged.rec['subject_id'] = 123
                staged.rec['session_id'] = 45

                # Create object storage directly
                z = zarr.open(staged.store('raw_data', '.zarr'), mode='w', shape=(1000, 1000))
                z[:] = data

                # Assign to record
                staged.rec['raw_data'] = z

            # On successful exit: metadata computed, record inserted
            # On exception: storage cleaned up, no record inserted

        Yields:
            StagedInsert: Context for setting record values and getting storage handles
        """
        return _staged_insert1(self._plain())

    def _refuse_shared_files(self, rows: QueryExpression, fields: list[str]) -> None:
        """
        Refuse an insert from a query on other schemas that fills attributes kept in object storage.

        The server copies the stored references, not the files. Garbage collection
        of a schema reads the references in that schema, so rows of one schema can
        share a file, but a file used from another schema could be deleted.

        Raises
        ------
        DataJointError
            If any of the fields is hash-addressed or schema-addressed in this
            table, and the query selects from a table of another schema.
        """
        shared = self._store_backed_fields(fields)
        others = sorted(rows._source_schemas() - {self.database}) if shared else []
        if others:
            raise DataJointError(
                f"Cannot insert into {self.full_table_name} from a query on another schema "
                f"({', '.join(f'`{name}`' for name in others)}): the values of "
                f"{', '.join(f'`{name}`' for name in shared)} are files in object storage, and the new rows would "
                "share the files of that schema. Fetch the rows and insert them instead, so that they get files "
                "of their own. First load the values that are fetched as references, "
                "such as `.load()` for <npy@> and `.read()` or `.download()` for <object@>."
            )

    def insert(
        self,
        rows,
        replace=False,
        skip_duplicates=False,
        ignore_extra_fields=False,
        allow_direct_insert=None,
        chunk_size=None,
    ):
        """
        Insert a collection of rows.

        Parameters
        ----------
        rows : iterable or pathlib.Path
            Either (a) an iterable where an element is a numpy record, a dict-like
            object, a pandas.DataFrame, a polars.DataFrame, a pyarrow.Table, a
            sequence, or a query expression with the same heading as self, or
            (b) a pathlib.Path object specifying a path relative to the current
            directory with a CSV file, the contents of which will be inserted.
            A query expression is inserted on the server. If it selects from another
            schema, it cannot fill an attribute that keeps its values in object
            storage, such as ``<blob@>`` or ``<npy@>``.
        replace : bool, optional
            Removed in DataJoint 2.4. Passing True raises ``DataJointError``
            and writes nothing. To correct rows, delete them, then insert them.
        skip_duplicates : bool, optional
            If True, silently skip rows with duplicate primary key values.
            On **PostgreSQL**, secondary unique constraint violations still
            raise an error even when ``skip_duplicates=True``, because the
            generated ``ON CONFLICT (pk) DO NOTHING`` clause targets only
            the primary key. On **MySQL**, ``ON DUPLICATE KEY UPDATE``
            catches all unique-key conflicts, so secondary unique violations
            are also silently skipped.
        ignore_extra_fields : bool, optional
            If False (default), fields that are not in the heading raise error.
        allow_direct_insert : bool, optional
            Only applies in auto-populated tables and their parts. If False (default),
            insert may only be called from inside the make callback. Elsewhere, an
            insert into the table raises an error, and an insert into one of its
            parts issues a ``FutureWarning``; a later release will raise an error
            for the parts too.
        chunk_size : int, optional
            If set, insert rows in batches of this size. Useful for very large
            inserts to avoid memory issues. Each chunk is a separate transaction.

        Examples
        --------
        >>> Table.insert([
        ...     dict(subject_id=7, species="mouse", date_of_birth="2014-09-01"),
        ...     dict(subject_id=8, species="mouse", date_of_birth="2014-09-02")])

        Large insert with chunking:

        >>> Table.insert(large_dataset, chunk_size=10000)

        Insert never writes a hidden attribute of the table (a name starting with an
        underscore, such as ``_prov``), also when called on an unhidden table: a row
        or source column that names one raises, or is skipped with
        ``ignore_extra_fields=True``. An insert from a table, a restriction of one or
        an unhidden table carries the source rows' ``_prov`` when both tables have it.
        """
        if replace:
            raise DataJointError(
                "insert(replace=True) was removed in DataJoint 2.4. "
                "Delete the rows with delete_quick(), then insert them, in one transaction."
            )
        if self._declared_heading is not None:
            # an unhidden table inserts as the table: hidden columns stay unwritable
            return self._plain().insert(
                rows,
                skip_duplicates=skip_duplicates,
                ignore_extra_fields=ignore_extra_fields,
                allow_direct_insert=allow_direct_insert,
                chunk_size=chunk_size,
            )
        if isinstance(rows, pandas.DataFrame):
            # drop 'extra' synthetic index for 1-field index case -
            # frames with more advanced indices should be prepared by user.
            rows = rows.reset_index(drop=len(rows.index.names) == 1 and not rows.index.names[0]).to_records(index=False)

        # Polars DataFrame -> list of dicts (soft dependency, check by type name)
        if type(rows).__module__.startswith("polars") and type(rows).__name__ == "DataFrame":
            rows = rows.to_dicts()

        # PyArrow Table -> list of dicts (soft dependency, check by type name)
        if type(rows).__module__.startswith("pyarrow") and type(rows).__name__ == "Table":
            rows = rows.to_pylist()

        if isinstance(rows, Path):
            with open(rows, newline="") as data_file:
                rows = list(csv.DictReader(data_file, delimiter=","))

        # prohibit direct inserts into auto-populated tables; warn for their parts
        if not allow_direct_insert and not getattr(self, "_allow_insert", True):
            from .user_tables import Part

            if isinstance(self, Part):
                warnings.warn(
                    f"Inserting into {self._master.__name__}.{type(self).__name__}, a part of an auto-populated table, "
                    "outside its master's make() method is deprecated. Insert part rows in the master's make(), "
                    "or pass allow_direct_insert=True. A later release will raise an error.",
                    FutureWarning,
                    stacklevel=_caller_stacklevel(),
                )
            else:
                raise DataJointError(
                    "Inserts into an auto-populated table can only be done inside "
                    "its make method during a populate call."
                    " To override, set keyword argument allow_direct_insert=True."
                )

        if inspect.isclass(rows) and issubclass(rows, QueryExpression):
            rows = rows()  # instantiate if a class
        if isinstance(rows, QueryExpression):
            # insert from select - chunk_size not applicable.
            if chunk_size is not None:
                raise DataJointError("chunk_size is not supported for QueryExpression inserts")
            if not ignore_extra_fields:
                extra = next((name for name in rows.heading if name not in self.heading), None)
                if extra is not None and self._is_hidden_column(extra):
                    raise self._hidden_attribute_error(extra, "insert")
                if extra is not None:
                    raise DataJointError(
                        f"Attribute {extra} not found. To ignore extra attributes in insert, " "set ignore_extra_fields=True."
                    )
            fields = list(name for name in rows.heading if name in self.heading)
            self._refuse_shared_files(rows, fields)
            # Carry provenance across rather than leaving the copies NULL. A row
            # copied from another table did not originate here, so the source's
            # record is the true one; re-stamping it with this moment would claim
            # an origin that is not where the data came from. The source must be a
            # table, a restriction of one or an unhidden table: those select the
            # source's own rows. A projection, join or other query does not carry it,
            # also when it shows `_prov` because it is built from an unhidden table.
            if (
                isinstance(rows, Table)
                and self._has_prov_attribute()
                and provenance.PROV_ATTRIBUTE in (rows.heading._attributes or {})
            ):
                fields.append(provenance.PROV_ATTRIBUTE)
            quoted_fields = ",".join(self.adapter.quote_identifier(f) for f in fields)

            # Duplicate handling (backend-agnostic)
            if skip_duplicates:
                duplicate = self.adapter.skip_duplicates_clause(self.full_table_name, self._declared_primary_key)
            else:
                duplicate = ""

            select_sql = rows.make_sql(fields)
            query = f"INSERT INTO {self.full_table_name} ({quoted_fields}) {select_sql}{duplicate}"
            store_fields = self._store_backed_fields(fields)
            try:
                if self.adapter.records_foreign_keys:
                    foreign_key_catalog.check_insert_query(self, fields, select_sql)
                if store_fields and self.adapter.connects_to_server:
                    # garbage collection does not run on an in-memory database
                    self._copy_store_references(query, store_fields)
                else:
                    self.connection.query(query)
            except IntegrityError as err:
                raise self._explain_missing_singleton_row(err)
            return

        # Chunked insert mode
        if chunk_size is not None:
            rows_iter = iter(rows)
            while True:
                chunk = list(itertools.islice(rows_iter, chunk_size))
                if not chunk:
                    break
                self._insert_rows(chunk, skip_duplicates, ignore_extra_fields)
            return

        # Single batch insert (original behavior)
        self._insert_rows(rows, skip_duplicates, ignore_extra_fields)

    def _store_backed_fields(self, fields):
        """The fields among ``fields`` whose values reference hash-addressed or schema-addressed store units."""
        attributes = self.heading._attributes or self.heading.attributes
        return [
            name
            for name in fields
            if (attr := attributes.get(name)) is not None and attr.codec and (attr.is_hash_object or attr.is_schema_object)
        ]

    def _copy_store_references(self, query, store_fields):
        """
        Run an ``INSERT ... SELECT`` that copies store references, keeping them safe from garbage collection.

        The copy references store units on the server, from rows that exist when
        it runs. Garbage collection may have labeled those units, and a source
        row may be deleted before the copy commits.

        - PostgreSQL: the copy returns the copied values, and each unit they
          reference has its label cleared and is checked to exist, as for an
          ``<object>`` value given as metadata. Any failure raises and undoes
          the copy, also inside a transaction that the caller goes on to commit.
        - MySQL: InnoDB holds shared locks on the source rows until the copy's
          transaction ends, at ``REPEATABLE READ`` or ``SERIALIZABLE``. The copy
          raises at ``READ COMMITTED`` or ``READ UNCOMMITTED``, where it takes
          no such locks.
        """
        from .gc_lock import check_unit

        connection = self.connection
        if self.adapter.backend == "mysql":
            own_transaction = not connection.in_transaction
            if own_transaction:
                level = str(connection.query("SELECT @@transaction_isolation").fetchone()[0])
            else:
                level = self._mysql_transaction_isolation()
            if level.upper().replace(" ", "-") in ("READ-COMMITTED", "READ-UNCOMMITTED"):
                raise DataJointError(
                    f"Copying store-backed attributes ({', '.join(store_fields)}) with insert(query_expression) "
                    f"requires the REPEATABLE READ or SERIALIZABLE isolation level; the transaction uses {level}. "
                    "At lower levels the copied files are not protected from garbage collection."
                )
            if own_transaction:
                # Run the copy in a transaction at the level just checked: a
                # pending SET TRANSACTION (next transaction only, invisible to
                # @@transaction_isolation) would otherwise apply to it.
                sql_level = level.upper().replace("-", " ")
                if sql_level not in ("REPEATABLE READ", "SERIALIZABLE"):
                    raise DataJointError(f"Unexpected transaction isolation level {level!r}.")
                connection.query(f"SET TRANSACTION ISOLATION LEVEL {sql_level}")
                connection.start_transaction()
            try:
                connection.query(query)
            except BaseException:
                if own_transaction:
                    connection.cancel_transaction()
                raise
            if own_transaction:
                connection.commit_transaction()
            return

        attributes = self.heading._attributes or self.heading.attributes
        returning = ", ".join(self.adapter.quote_identifier(f) for f in store_fields)
        own_transaction = not connection.in_transaction
        if own_transaction:
            connection.start_transaction()
        else:
            connection.query("SAVEPOINT dj_copy_references")
        try:
            copied = connection.query(f"{query} RETURNING {returning}").fetchall()
            units = set()
            for row in copied:
                for name, value in zip(store_fields, row):
                    for path, store in attributes[name].codec.referenced_paths(value):
                        units.add((path, store))
            config = connection._config
            for path, store in sorted(units, key=lambda unit: (unit[0], unit[1] or "")):
                check_unit(connection, path, store, config)
        except BaseException:
            if own_transaction:
                connection.cancel_transaction()
            elif connection.is_connected:
                connection.query("ROLLBACK TO SAVEPOINT dj_copy_references")
            raise
        if own_transaction:
            connection.commit_transaction()
        else:
            connection.query("RELEASE SAVEPOINT dj_copy_references")

    def _mysql_transaction_isolation(self) -> str:
        """
        The isolation level of the MySQL transaction in progress.

        Read from the server's record of the current transaction
        (``performance_schema.events_transactions_current``; InnoDB's own
        ``INNODB_TRX`` is refreshed only every 0.1 s, so it can describe an
        earlier transaction). ``@@transaction_isolation``, the session's level,
        is the fallback when that record cannot be read; it misses a level set
        with ``SET TRANSACTION`` for this transaction only.
        """
        connection = self.connection
        try:
            row = connection.query(
                "SELECT ISOLATION_LEVEL FROM performance_schema.events_transactions_current "
                "WHERE THREAD_ID = PS_CURRENT_THREAD_ID() AND STATE = 'ACTIVE'"
            ).fetchone()
        except DataJointError as err:
            logger.debug(f"Could not read the transaction's isolation level: {err}")
            row = None
        if row is not None and row[0]:
            return str(row[0])
        return str(connection.query("SELECT @@transaction_isolation").fetchone()[0])

    def _insert_rows(self, rows, skip_duplicates, ignore_extra_fields):
        """
        Internal helper to insert a batch of rows.

        Parameters
        ----------
        rows : iterable
            Iterable of rows to insert.
        skip_duplicates : bool
            If True, use ON DUPLICATE KEY UPDATE.
        ignore_extra_fields : bool
            If True, ignore unknown fields.
        """
        # collects the field list from first row (passed by reference)
        field_list = []
        heading_names = frozenset(self.heading.names)  # built once, not once per field of every row
        rows = list(self.__make_row_to_insert(row, field_list, ignore_extra_fields, heading_names) for row in rows)
        self._attach_provenance(rows, field_list)
        if rows:
            try:
                if self.adapter.records_foreign_keys:
                    foreign_key_catalog.check_insert_rows(self, rows)
                # Handle empty field_list (all-defaults insert)
                if field_list:
                    fields_clause = f"({','.join(self.adapter.quote_identifier(f) for f in field_list)})"
                else:
                    fields_clause = "()"

                # Build duplicate clause (backend-agnostic)
                if skip_duplicates:
                    duplicate = self.adapter.skip_duplicates_clause(self.full_table_name, self._declared_primary_key)
                else:
                    duplicate = ""

                if not field_list and self.adapter.backend != "mysql":
                    # PostgreSQL and DuckDB have no empty column list; a row of defaults is
                    # inserted with DEFAULT VALUES, one statement per row.
                    for _ in rows:
                        self.connection.query(f"INSERT INTO {self.from_clause()} DEFAULT VALUES{duplicate}")
                    return
                placeholders = ",".join("(" + ",".join(row["placeholders"]) + ")" for row in rows)
                query = f"INSERT INTO {self.from_clause()}{fields_clause} VALUES {placeholders}{duplicate}"
                self.connection.query(
                    query,
                    args=list(itertools.chain.from_iterable((v for v in r["values"] if v is not None) for r in rows)),
                )
            except UnknownAttributeError as err:
                raise err.suggest("To ignore extra fields in insert, set ignore_extra_fields=True")
            except DuplicateError as err:
                raise err.suggest("To ignore duplicate entries in insert, set skip_duplicates=True")
            except IntegrityError as err:
                raise self._explain_missing_singleton_row(err)

    def _explain_missing_singleton_row(self, err):
        """
        Name the singleton table whose missing row made an insert fail.

        A reference to a singleton table is stored in a hidden attribute that
        inserts never name and that always holds ``true``, so its foreign key
        fails only when the singleton table has no row. The database's message
        names the hidden attribute; this adds which table needs its row. The
        message is read rather than the table, since on PostgreSQL the failed
        statement aborts the enclosing transaction (such as that of ``make()``).
        """
        from .declare import SINGLETON_ATTRIBUTE

        try:
            parents = self.parents(foreign_key_info=True)
        except DataJointError:  # the hint is best effort; the integrity error stands
            return err
        message = str(err)
        missing = [
            name
            for name, props in parents
            if list(props["attr_map"].values()) == [SINGLETON_ATTRIBUTE]
            and any(re.search(rf"\b{re.escape(column)}\b", message) for column in props["attr_map"])
        ]
        if not missing:
            return err
        return err.suggest(
            f"{self.full_table_name} references the singleton table {', '.join(missing)}, which has no row. "
            "Insert its row before inserting rows that reference it."
        )

    def _has_prov_attribute(self):
        """Whether this table carries the hidden extrinsic-provenance attribute."""
        self.heading.attributes  # force lazy load; hidden attributes are filtered out of it
        all_attrs = self.heading._attributes
        return all_attrs is not None and provenance.PROV_ATTRIBUTE in all_attrs

    def _attach_provenance(self, rows, field_list):
        """Append the framework-owned `_prov` value to every row of an insert.

        No author supplies this: the content comes from configuration, from the
        connection, and -- inside a `make()` -- from the ingesting table and key.
        Rows are modified in place, and `field_list` gains the attribute so the
        column list matches.
        """
        if not rows or not self.connection._config.provenance.capture:
            return
        if not self._has_prov_attribute():
            # Declared before capture was enabled.  datajoint.deploy.add_prov_column
            # adds the slot to such a table.
            return
        try:
            payload = provenance.build_payload(self.connection, self.connection._config)
            value = provenance.serialize(payload) if payload is not None else None
        except Exception as error:
            # Recording where a row came from must never stop it being written.
            # `source` is deployment-supplied and typed `dict[str, Any]`, so this
            # is reachable from configuration alone; the validator on that field
            # catches the common case at assignment, and this covers the rest.
            logger.warning(
                f"Provenance not recorded for insert into {self.full_table_name}: " f"{error.__class__.__name__}: {error}"
            )
            return
        if value is None:
            return
        for row in rows:
            row["names"] = list(row["names"]) + [provenance.PROV_ATTRIBUTE]
            row["placeholders"] = list(row["placeholders"]) + ["%s"]
            row["values"] = list(row["values"]) + [value]
        field_list.append(provenance.PROV_ATTRIBUTE)

    def insert_dataframe(self, df, index_as_pk=None, **insert_kwargs):
        """
        Insert DataFrame with explicit index handling.

        This method provides symmetry with to_pandas(): data fetched with to_pandas()
        (which sets primary key as index) can be modified and re-inserted using
        insert_dataframe() without manual index manipulation.

        Parameters
        ----------
        df : pandas.DataFrame
            DataFrame to insert.
        index_as_pk : bool, optional
            How to handle DataFrame index:

            - None (default): Auto-detect. Use index as primary key if index names
              match primary_key columns. Drop if unnamed RangeIndex.
            - True: Treat index as primary key columns. Raises if index names don't
              match table primary key.
            - False: Ignore index entirely (drop it).
        **insert_kwargs
            Passed to insert() - skip_duplicates, ignore_extra_fields,
            allow_direct_insert, chunk_size.

        Examples
        --------
        Round-trip with to_pandas():

        >>> df = table.to_pandas()           # PK becomes index
        >>> df['value'] = df['value'] * 2    # Modify data
        >>> table.insert_dataframe(df)       # Auto-detects index as PK

        Explicit control:

        >>> table.insert_dataframe(df, index_as_pk=True)   # Use index
        >>> table.insert_dataframe(df, index_as_pk=False)  # Ignore index
        """
        if self._declared_heading is not None:
            return self._plain().insert_dataframe(df, index_as_pk=index_as_pk, **insert_kwargs)
        if not isinstance(df, pandas.DataFrame):
            raise DataJointError("insert_dataframe requires a pandas DataFrame")

        # Auto-detect if index should be used as PK
        if index_as_pk is None:
            index_as_pk = self._should_index_be_pk(df)

        # Validate index if using as PK
        if index_as_pk:
            self._validate_index_columns(df)

        # Prepare rows
        if index_as_pk:
            rows = df.reset_index(drop=False).to_records(index=False)
        else:
            rows = df.reset_index(drop=True).to_records(index=False)

        self.insert(rows, **insert_kwargs)

    def _should_index_be_pk(self, df) -> bool:
        """
        Auto-detect if DataFrame index should map to primary key.

        Returns True if:
        - Index has named columns that exactly match the table's primary key
        Returns False if:
        - Index is unnamed RangeIndex (synthetic index)
        - Index names don't match primary key
        """
        # RangeIndex with no name -> False (synthetic index)
        if df.index.names == [None]:
            return False
        # Check if index names match PK columns
        index_names = set(n for n in df.index.names if n is not None)
        return index_names == set(self.primary_key)

    def _validate_index_columns(self, df):
        """Validate that index columns match the table's primary key."""
        index_names = [n for n in df.index.names if n is not None]
        if set(index_names) != set(self.primary_key):
            raise DataJointError(
                f"DataFrame index columns {index_names} do not match "
                f"table primary key {list(self.primary_key)}. "
                f"Use index_as_pk=False to ignore index, or reset_index() first."
            )

    def delete_quick(self, get_count=False):
        """
        Deletes the table without cascading and without user prompt.
        If this table has populated dependent tables, this will fail.
        """
        if self._top is not None:
            # dj.Top is an ORDER BY ... LIMIT, not part of the WHERE clause:
            # delete exactly the rows it selects.
            target = copy.copy(self)
            target._top = None
            return (target & self.keys()).delete_quick(get_count=get_count)
        if self.adapter.records_foreign_keys:
            foreign_key_catalog.check_delete(self)
        query = "DELETE FROM " + self.full_table_name + self.where_clause()
        cursor = self.connection.query(query)
        # Use cursor.rowcount (DB-API 2.0 standard, works for both MySQL and PostgreSQL)
        count = cursor.rowcount if get_count else None
        return count

    def cascade(self, part_integrity: str = "cascade", max_steps: int | None = None):
        """
        The rows that depend on this table's rows: ``dj.Diagram.expand(self, "down")``.

        ``self`` is the table or a restriction of it. Without ``max_steps``, the
        result is the preview of a delete: it loads every schema downstream of the
        table and holds, in each table, the rows that a delete with the same
        ``part_integrity`` removes.

        Args:
            part_integrity: ``"cascade"`` (default) keeps entity instances whole: a
                part row reached brings its master row and the master's other part
                rows. ``"enforce"`` follows foreign keys only and raises if the result
                holds a part row without its master row. ``"ignore"`` follows foreign
                keys only and logs a warning when it does.
            max_steps: The largest number of foreign keys from the seed to a row;
                None (default) for all rows that depend on the seed.

        Returns:
            Diagram: the tables the expansion reaches, each restricted to its rows.
        """
        from .diagram import Diagram

        frame = inspect.currentframe().f_back
        context = dict(frame.f_globals, **frame.f_locals)
        del frame
        return Diagram.expand(Diagram(self, context=context), "down", part_integrity=part_integrity, max_steps=max_steps)

    def trace(self, part_integrity: str = "cascade", max_steps: int | None = None):
        """
        The rows this table's rows depend on: ``dj.Diagram.expand(self, "up")``.

        ``self`` is the table or a restriction of it. The result loads every
        schema upstream of the table and holds, in each table, the rows that the
        seed rows depend on, with the parts of every master it reaches.

        Args:
            part_integrity: ``"cascade"`` (default) keeps entity instances whole.
                ``"enforce"`` follows foreign keys only and raises if the result holds
                a master row without all its part rows. ``"ignore"`` follows foreign
                keys only and logs a warning when it does.
            max_steps: The largest number of foreign keys from the seed to a row;
                None (default) for all rows the seed depends on.

        Returns:
            Diagram: the tables the expansion reaches, each restricted to its rows.
        """
        from .diagram import Diagram

        frame = inspect.currentframe().f_back
        context = dict(frame.f_globals, **frame.f_locals)
        del frame
        return Diagram.expand(Diagram(self, context=context), "up", part_integrity=part_integrity, max_steps=max_steps)

    def delete(
        self,
        transaction: bool = True,
        prompt: bool | None = None,
        part_integrity: str = "cascade",
        verify: dict | None = None,
    ) -> dict[str, int]:
        """
        Delete the selected rows and every row that depends on them.

        ``self.delete(part_integrity=m)`` is ``self.cascade(part_integrity=m).delete()``:
        it deletes exactly the rows that ``self.cascade(part_integrity=m)``
        previews, in one transaction. The cascade is built inside the
        transaction; the delete then reads the keys of every restriction it could
        not evaluate after other tables are deleted from into key lists in client
        memory, runs the ``"enforce"`` check again, and deletes table by table,
        leaves first.

        With ``prompt=True`` (the default while ``safemode=True``), the delete
        logs the number of rows to delete from each table, runs the deletes, and
        then, if any rows matched, asks for confirmation before committing:
        ``yes`` commits; ``no`` or Enter (the default) rolls back; any other
        answer repeats the question. The transaction stays open while the prompt
        waits, so other users' writes and schema changes on the affected tables
        may wait until it is answered.

        For a delete that runs unattended, preview it as a separate step, then
        delete with the counts of the preview, so that the delete rolls back if
        the rows changed in between::

            preview = (MyTable & restriction).cascade()
            counts = preview.counts()  # rows per affected table
            preview.delete(verify=True, prompt=False)
            # or: (MyTable & restriction).delete(verify=counts, prompt=False)

        Args:
            transaction: If `True`, use of the entire delete becomes an atomic transaction.
                This is the default and recommended behavior. Set to `False` if this delete is
                nested within another transaction. With `transaction=False`, no confirmation
                is asked, even when `prompt=True`, and delete does not roll back its own
                deletes: an enclosing transaction, if any, decides whether they are committed.
            prompt: If `True`, show what will be deleted and ask for confirmation before
                committing, with the delete transaction held open until the answer. If `False`,
                delete without confirmation and commit as soon as the deletes finish (inside an
                open transaction, the delete joins it instead). Default is `dj.config['safemode']`.
            part_integrity: Policy for master-part integrity. One of:
                - ``"cascade"`` (default): delete whole entity instances: a part row reached
                  brings its master row and the master's other part rows.
                - ``"enforce"``: follow foreign keys only, and raise before deleting anything
                  if the delete would remove part rows without their master rows.
                - ``"ignore"``: follow foreign keys only; part rows can be deleted while their
                  master rows stay (breaks entity integrity on purpose; logs a warning).
            verify: The expected number of rows deleted from each table, by full table name,
                such as the ``counts()`` of a preview built with the same ``part_integrity``.
                If any count differs, the delete rolls back and raises.

        Returns:
            dict[str, int]: The number of rows deleted from each table the delete
            deleted from, by full table name, as ``Diagram.delete()`` returns: the
            table itself and every table the cascade reached. The table's own count
            is ``result[self.full_table_name]``.

        Raises:
            DataJointError: When `prompt=True`, `transaction=True` and a transaction is already
                open. With `prompt=False`, the delete joins the open transaction instead.
            DataJointError: With part_integrity="enforce", when the delete would remove part rows
                without their master rows.
            DataJointError: When `verify=True`: a table delete builds its own cascade and has no
                earlier counts; pass the counts as a dict.
            ValueError: Invalid part_integrity value.
        """
        from .delete import run_delete

        build, expected = self._delete_arguments(part_integrity, verify, "delete")
        counts = run_delete(self.connection, build, transaction, prompt, expected)
        counts.setdefault(self.full_table_name, 0)
        return counts

    def delete_iter(
        self,
        transaction: bool = True,
        part_integrity: str = "cascade",
        verify: dict | None = None,
    ):
        """
        Delete the selected rows and every row that depends on them, one table at a time.

        It deletes the same rows as ``delete()``, in the same order, without a
        prompt. The caller runs the delete in a ``with`` block, sees the number of
        rows deleted from each table as it goes, and decides whether to keep the
        result: leaving the block commits if the loop ran to its end. Leaving the
        loop with ``break``, an exception, or ``cancel()`` on the result rolls
        everything back. The locks that the deletes take are held until the block
        ends, so other sessions that write to the same rows wait until then. Do not
        declare, alter, or drop tables or schemas in the block: MySQL commits the
        deletes when it runs such a statement.

        Parameters
        ----------
        transaction : bool, optional
            If True (default), delete in a transaction of its own, opened on
            entering the block; raises if a transaction is already open. With
            False, the delete runs in the caller's transaction, if any, and
            neither commits nor rolls back: ``cancel()`` raises, and leaving the
            loop early keeps the rows deleted so far as part of the caller's
            transaction, or deleted for good if there is none.
        part_integrity : str, optional
            As for ``delete()``: ``"cascade"`` (default), ``"enforce"``, or
            ``"ignore"``.
        verify : dict, optional
            The expected number of rows deleted from each table, by full table
            name, as for ``delete()``. If any count differs after the last table,
            the delete rolls back and raises.

        Returns
        -------
        Deletion
            A context manager and iterator. Each step deletes from one table,
            leaves first, and gives its full table name and the number of rows
            deleted; ``rows`` is a dict of these numbers so far.

        Raises
        ------
        DataJointError
            As for ``delete()``, and if a transaction is already open with
            ``transaction=True``.
        ValueError
            Invalid ``part_integrity`` value.

        Examples
        --------
        >>> with (Session & {"subject_id": 1}).delete_iter() as deletion:
        ...     for table, rows in deletion:
        ...         print(f"{rows} rows deleted from {table}")
        ...     if input("Keep the result? ") != "yes":
        ...         deletion.cancel()
        """
        from .delete import Deletion

        build, expected = self._delete_arguments(part_integrity, verify, "delete_iter")
        return Deletion(self.connection, build, transaction, expected)

    def _delete_arguments(self, part_integrity: str, verify, method: str):
        """Check the arguments of a delete; the function that builds its cascade, and the counts to verify or None."""
        if part_integrity not in ("enforce", "ignore", "cascade"):
            raise ValueError(f"part_integrity must be 'enforce', 'ignore', or 'cascade', got {part_integrity!r}")
        if verify is True:
            raise DataJointError(
                f"Table.{method}(verify=True) has no counts to compare with: it builds its own cascade. "
                "Pass the counts of a preview as a dict, as in "
                f"{method}(verify=(Table & cond).cascade().counts()), or delete the preview itself "
                f"with preview.{method}(verify=True)."
            )
        if verify is not None and verify is not False and not isinstance(verify, dict):
            raise DataJointError(f"verify takes a dict of counts, not {verify!r}.")
        from .diagram import Diagram

        def build():
            return Diagram.expand(self, "down", part_integrity=part_integrity)

        return build, dict(verify) if isinstance(verify, dict) else None

    def drop_quick(self):
        """
        Drops the table without cascading to dependent tables and without user prompt.

        An auto-populated table's jobs table (``~~table_name``) is dropped with it,
        unless another table in the schema shares that jobs table: an Ingest
        ``_name`` and a Compute ``__name`` both map to ``~~name``.
        """
        if self.is_declared:
            if self.adapter.records_foreign_keys:
                foreign_key_catalog.check_drop_table(self.connection, self.database, self.table_name)

            # For PostgreSQL, get enum types used by this table before dropping
            # (we need to query this before the table is dropped)
            enum_types_to_drop = []
            adapter = self.connection.adapter
            if hasattr(adapter, "get_table_enum_types_sql"):
                try:
                    enum_query = adapter.get_table_enum_types_sql(self.database, self.table_name)
                    result = self.connection.query(enum_query)
                    enum_types_to_drop = [row[0] for row in result.fetchall()]
                except Exception:
                    pass  # Ignore errors - enum cleanup is best-effort

            try:
                self.connection.query(f"DROP TABLE {self.full_table_name}")
            except AccessError as error:
                raise AccessError(f"Cannot drop table {self.full_table_name}. {error}") from None
            if adapter.records_foreign_keys:
                foreign_key_catalog.forget_table(self.connection, self.database, self.table_name)
            logger.info("Dropped table %s" % self.full_table_name)

            # Remove the table's lineage only once the table is gone: if the server
            # refuses to drop it, the table still needs its lineage.
            from .lineage import delete_table_lineages

            try:
                delete_table_lineages(self.connection, self.database, self.table_name)
            except AccessError as error:
                if self.connection.in_transaction:
                    raise  # PostgreSQL then rolls back the drop too
                logger.warning(
                    f"Dropped table {self.full_table_name}, but its lineage entries remain. {error}. Before declaring "
                    "a table of the same name, run schema.rebuild_lineage() as a user who can change them."
                )

            # For PostgreSQL, clean up enum types after dropping the table. An enum
            # type is named by its values and shared by every column in the schema
            # with the same values (every jobs table's status, for one), so it is
            # dropped only when no column uses it any more.
            if enum_types_to_drop and hasattr(adapter, "drop_enum_type_ddl"):
                for enum_type in enum_types_to_drop:
                    try:
                        if self.connection.query(adapter.enum_type_in_use_sql(enum_type)).fetchone():
                            continue
                        drop_ddl = adapter.drop_enum_type_ddl(enum_type)
                        self.connection.query(drop_ddl)
                        logger.debug("Dropped enum type %s" % enum_type)
                    except Exception:
                        pass  # Ignore errors - enum cleanup is best-effort

            # Drop the jobs table of an auto-populated table, else a table later
            # declared under the same name inherits it
            jobs = _own_jobs_table(self)
            if jobs is not None:
                jobs.drop_quick()
        else:
            logger.info("Nothing to drop: table %s is not declared" % self.full_table_name)

    def drop(self, prompt: bool | None = None, part_integrity=_NOT_GIVEN):
        """
        Drop the table and all tables that reference it, recursively.

        Drop is a schema operation: it removes tables, with their definitions and
        all their rows. Dropping a table drops every table that references it,
        directly or through other tables, and the parts of every master it drops.
        A part can be dropped like any other table, including a part of an
        auto-populated master: its master stays, and so do the master's other parts
        that do not reference it. A part of another master that references a dropped
        table is dropped without its master. The jobs table of each dropped
        auto-populated table is dropped with it.

        The tables are dropped in reverse topological order (leaves first). With
        ``safemode=True`` (the default), drop lists the tables and their row counts
        and asks for confirmation before proceeding.

        Args:
            prompt: If `True`, show what will be dropped and ask for confirmation.
                If `False`, drop without confirmation. Default is `dj.config['safemode']`.
            part_integrity: Not accepted. Through DataJoint 2.3, drop checked part
                integrity; it no longer does, and passing this argument raises
                ``DataJointError``.
        """
        if part_integrity is not _NOT_GIVEN:
            raise DataJointError(
                "drop() no longer checks part integrity and takes no part_integrity argument. "
                "It drops the tables that reference the table and the parts of every master it "
                "drops; a part can be dropped like any other table. Call drop() without part_integrity."
            )
        if self.restriction:
            raise DataJointError(
                "A table with an applied restriction cannot be dropped. " "Call drop() on the unrestricted Table."
            )
        import networkx as nx

        self.connection.dependencies.load_all_downstream()
        graph = self.connection.dependencies
        # The table, its descendants (across schemas), and the parts of every master
        # among them, with their descendants in turn
        dropped = {self.full_table_name}
        while True:
            grown = set(dropped)
            for name in dropped:
                grown |= nx.descendants(graph, name)
            grown |= {node for node in graph.nodes if extract_master(node) in grown}
            if grown == dropped:
                break
            dropped = grown
        order = [FreeTable(self.connection, name) for name in topo_sort(graph.subgraph(dropped))]
        conn = self.connection
        prompt = conn._config["safemode"] if prompt is None else prompt

        do_drop = True
        if prompt:
            for ft in order:
                logger.info("{table} ({count} tuples)".format(table=ft.full_table_name, count=len(ft)))
            do_drop = user_choice("Proceed?", default="no") == "yes"
        if do_drop:
            for ft in reversed(order):
                ft.drop_quick()
            logger.info("Tables dropped. Restart kernel.")

    def describe(self, context=None, printout=False):
        """
        Return the definition string for the query using DataJoint DDL.

        Parameters
        ----------
        context : dict, optional
            The context for foreign key resolution. If None, uses the caller's
            local and global namespace.
        printout : bool, optional
            If True, also log the definition string.

        Returns
        -------
        str
            The definition string for the table in DataJoint DDL format.

        Warns
        -----
        UserWarning
            If a projected foreign key attribute read from the database is not a
            name a definition can hold, such as a column named ``a-b`` by SQL. The
            name is written as is, and ``alter()`` refuses the table.
        """
        if context is None:
            frame = inspect.currentframe().f_back
            context = dict(frame.f_globals, **frame.f_locals)
            del frame
        definition = self._describe(context)
        if printout:
            logger.info("\n" + definition)
        return definition

    def _describe(self, context, strict=False):
        """
        Write the definition for :meth:`describe` and :meth:`alter`.

        A projected foreign key is written as ``Parent.proj(new="old")``: the old
        names are quoted and the new names are not, since keyword names cannot be.
        A new name that the foreign key parser does not read back as itself (a
        column named ``a-b`` or ``x=1`` by SQL, for example) is written as is,
        since no form of the reference holds it. ``alter()`` passes ``strict`` and
        raises for such a name rather than parse a different definition;
        ``describe()`` warns.
        """
        if self._declared_heading is not None:
            # an unhidden table describes as the table it is
            return self._plain()._describe(context, strict=strict)
        if self.full_table_name not in self.connection.dependencies:
            self.connection.dependencies.load()
        parents = self.parents(foreign_key_info=True)
        in_key = True
        table_comment = _one_line(self.heading.table_status["comment"])
        definition = "# " + table_comment + "\n" if table_comment else ""
        attributes_thus_far = set()
        attributes_declared = set()
        unreadable = []  # projected names written as is, which the parser does not read back
        indexes = self.heading.indexes.copy() if self.heading.indexes else {}
        # Hidden attributes are skipped, except one that stores a foreign key:
        # a reference to a singleton table is stored in a hidden attribute.
        fk_attributes = {name for _, fk_props in parents for name in fk_props["attr_map"]}
        self.heading.attributes  # load the heading  # noqa: B018
        for attr in self.heading._attributes.values():
            if attr.is_hidden and attr.name not in fk_attributes:
                continue
            if in_key and not attr.in_key:
                definition += "---\n"
                in_key = False
            attributes_thus_far.add(attr.name)
            do_include = True
            for parent_name, fk_props in parents:
                if attr.name in fk_props["attr_map"]:
                    do_include = False
                    if attributes_thus_far.issuperset(fk_props["attr_map"]):
                        # foreign key properties - collect all options
                        fk_options = []

                        # Check if FK is nullable (any FK attribute has nullable=True)
                        is_nullable = any(self.heading._attributes[attr_name].nullable for attr_name in fk_props["attr_map"])
                        if is_nullable:
                            fk_options.append("nullable")

                        # Check for index properties (unique, etc.)
                        try:
                            index_props = indexes.pop(tuple(fk_props["attr_map"]))
                        except KeyError:
                            pass
                        else:
                            fk_options.extend(k for k, v in index_props.items() if v)

                        # Format options as " [opt1, opt2]" or empty string
                        options_str = " [{}]".format(", ".join(fk_options)) if fk_options else ""

                        if not fk_props["aliased"]:
                            # simple foreign key
                            definition += "->{options} {class_name}\n".format(
                                options=options_str,
                                class_name=_one_line(lookup_class_name(parent_name, context) or parent_name),
                            )
                        else:
                            # projected foreign key; the new names are written as is (the
                            # referenced names are quoted); note those not read back as themselves
                            unreadable.extend(
                                new_name
                                for new_name, ref in fk_props["attr_map"].items()
                                if ref != new_name and not _is_projection_name(new_name)
                            )
                            definition += "->{options} {class_name}.proj({proj_list})\n".format(
                                options=options_str,
                                class_name=_one_line(lookup_class_name(parent_name, context) or parent_name),
                                proj_list=",".join(
                                    "{}={}".format(_one_line(attr), _quoted(ref))
                                    for attr, ref in fk_props["attr_map"].items()
                                    if ref != attr
                                ),
                            )
                            attributes_declared.update(fk_props["attr_map"])
            if do_include:
                attributes_declared.add(attr.name)
                # Use original_type (core type alias) if available, otherwise use type
                display_type = attr.original_type or attr.type
                attr_name = _one_line(attr.name)
                attr_comment = _one_line(attr.comment)
                definition += "%-20s : %-28s %s\n" % (
                    (attr_name if attr.default is None else "%s=%s" % (attr_name, _one_line(str(attr.default)))),
                    "%s%s" % (_one_line(display_type), " auto_increment" if attr.autoincrement else ""),
                    "# " + attr_comment if attr_comment else "",
                )
        # add remaining indexes
        for k, v in indexes.items():
            definition += "{unique}INDEX ({attrs})\n".format(
                unique="UNIQUE " if v["unique"] else "", attrs=", ".join(_one_line(a) for a in k)
            )
        if unreadable:
            names = ", ".join(repr(name) for name in unreadable)
            if len(unreadable) == 1:
                problem = f"the foreign key attribute {names} read from the database is not a name a definition can hold"
            else:
                problem = f"the foreign key attributes {names} read from the database are not names a definition can hold"
            if strict:
                raise DataJointError(f"Cannot alter {self.full_table_name}: {problem}.")
            warnings.warn(
                f"The definition of {self.full_table_name} cannot be read back: {problem}. "
                "describe() writes such a name as is, and alter() refuses this table.",
                UserWarning,
                stacklevel=3,
            )
        return definition

    # --- private helper functions ----
    def __make_placeholder(self, name, value, ignore_extra_fields=False, row=None):
        """
        Return processed value or placeholder for an attribute.

        For a given attribute `name` with `value`, return its processed value or
        value placeholder as a string to be included in the query and the value,
        if any, to be submitted for processing by mysql API.

        In the simplified type system:
        - Codecs handle all custom encoding via type chains
        - UUID values are converted to bytes
        - JSON values are serialized
        - Blob values pass through as bytes
        - Numeric values are stringified

        Parameters
        ----------
        name : str
            Name of attribute to be inserted.
        value : any
            Value of attribute to be inserted.
        ignore_extra_fields : bool, optional
            If True, return None for unknown fields.
        row : dict, optional
            The full row dict (gives codecs the primary key values).

        Returns
        -------
        tuple or None
            A tuple of (name, placeholder, value) or None if the field should be
            ignored.
        """
        if ignore_extra_fields and name not in self.heading:
            return None
        attr = self.heading[name]

        # Apply adapter encoding with type chain support
        if attr.codec:
            from .codecs import _accepts_kwarg, resolve_dtype

            # Skip validation and encoding for None values (nullable columns)
            if value is None:
                return name, "DEFAULT", None

            attr.codec.validate(value)

            # Resolve full type chain
            _, type_chain, resolved_store = resolve_dtype(f"<{attr.codec.name}>", store_name=attr.store)

            context = {
                "schema": self.database,
                "table": self.table_name,
                "field": name,
                "config": self.connection._config,
                # New in 2.4: hash-addressed writes clear garbage collection
                # labels on this connection's clearing session.
                "connection": self.connection,
            }
            # Primary key values from the row, if available
            key = {pk_name: row[pk_name] for pk_name in self.primary_key if pk_name in row} if row is not None else {}

            # Apply encoders from outermost to innermost
            for attr_type in type_chain:
                # store_name is optional: offer it only to encoders that declare
                # it. The check is cached per codec class.
                kwargs = {}
                if _accepts_kwarg(type(attr_type).encode, "store_name"):
                    kwargs["store_name"] = resolved_store
                value = attr_type.encode(value, key=key, context=context, **kwargs)

        # Handle NULL values
        if value is None or (attr.numeric and (value == "" or np.isnan(float(value)))):
            placeholder, value = "DEFAULT", None
        else:
            placeholder = "%s"
            # What the database would store differently from the servers, or accept silently
            value = self.adapter.adapt_insert_value(attr, value)
            # UUID - bytes for MySQL's binary(16), text for a native uuid column
            if attr.uuid:
                if not isinstance(value, uuid.UUID):
                    try:
                        value = uuid.UUID(value)
                    except (AttributeError, TypeError, ValueError):
                        raise DataJointError(f"badly formed UUID value {value} for attribute `{name}`")
                value = value.bytes if self.adapter.backend == "mysql" else str(value)
            # JSON - serialize to string
            elif attr.json:
                value = json.dumps(value)
            # Numeric - convert to string
            elif attr.numeric:
                value = str(int(value) if isinstance(value, (bool, np.bool_)) else value)
            # Native blob - raw bytes only. Anything else is rejected here rather than
            # handed to the driver: PyMySQL has no encoder for objects such as ndarray
            # and falls back to str(value), which stores the text repr of the object
            # (elided in the middle, for a large array) with no error on insert or on
            # fetch. Use <blob> for serialization.
            elif attr.is_blob and attr.codec is None:
                if not isinstance(value, (bytes, bytearray, memoryview)):
                    raise DataJointError(
                        f"Attribute `{name}` is declared as the native binary type "
                        f"`{attr.type}`, which stores raw bytes, but a value of type "
                        f"`{type(value).__name__}` was given. Declare the attribute as "
                        "'<blob>' to store arrays and other Python objects, or pass bytes."
                    )

        return name, placeholder, value

    def __make_row_to_insert(self, row, field_list, ignore_extra_fields, heading_names=None):
        """
        Helper function for insert and update.

        Parameters
        ----------
        row : tuple, dict, or numpy.void
            A row to insert.
        field_list : list
            List to be populated with field names from the first row.
        ignore_extra_fields : bool
            If True, ignore fields not in the heading.
        heading_names : frozenset, optional
            The heading's attribute names, computed once by the caller for all rows.

        Returns
        -------
        dict
            A dict with fields 'names', 'placeholders', 'values'.
        """

        def check_fields(fields):
            """
            Validate that all items in `fields` are valid attributes in the heading.

            Parameters
            ----------
            fields : list
                Field names of a tuple.
            """
            names = heading_names if heading_names is not None else frozenset(self.heading.names)
            if not ignore_extra_fields:
                hidden = next((f for f in fields if self._is_hidden_column(f)), None)
                if hidden is not None:
                    raise self._hidden_attribute_error(hidden, "insert")
                unknown = next((f for f in fields if f not in names), None)
                if unknown is not None:
                    raise DataJointError(
                        f"`{unknown}` is not an attribute of {self.class_name}. To leave it out of "
                        "an insert, set ignore_extra_fields=True."
                    )
            if field_list and set(field_list) != names.intersection(fields):
                raise DataJointError("Attempt to insert rows with different fields.")

        # Convert row to dict for object attribute processing
        row_dict = None
        if isinstance(row, np.void):  # np.array
            check_fields(row.dtype.fields)
            row_dict = {name: row[name] for name in row.dtype.fields}
            attributes = [
                self.__make_placeholder(name, row[name], ignore_extra_fields, row=row_dict)
                for name in self.heading
                if name in row.dtype.fields
            ]
        elif isinstance(row, collections.abc.Mapping):  # dict-based
            check_fields(row)
            row_dict = dict(row)
            attributes = [
                self.__make_placeholder(name, row[name], ignore_extra_fields, row=row_dict)
                for name in self.heading
                if name in row
            ]
        else:  # positional
            warnings.warn(
                "Positional inserts (tuples/lists) are deprecated and will be removed in a future version. "
                "Use dict with explicit field names instead: table.insert1({'field': value, ...})",
                DeprecationWarning,
                stacklevel=4,  # Point to user's insert()/insert1() call
            )
            try:
                if len(row) != len(self.heading):
                    raise DataJointError(
                        "Invalid insert argument. Incorrect number of attributes: {given} given; {expected} expected".format(
                            given=len(row), expected=len(self.heading)
                        )
                    )
            except TypeError:
                raise DataJointError("Datatype %s cannot be inserted" % type(row))
            else:
                row_dict = dict(zip(self.heading.names, row))
                attributes = [
                    self.__make_placeholder(name, value, ignore_extra_fields, row=row_dict)
                    for name, value in zip(self.heading, row)
                ]
        if ignore_extra_fields:
            attributes = [a for a in attributes if a is not None]

        if not attributes:
            # Check if empty insert is allowed (all attributes have defaults)
            required_attrs = [
                attr.name
                for attr in self.heading.attributes.values()
                if not (attr.autoincrement or attr.nullable or attr.default is not None)
            ]
            if required_attrs:
                raise DataJointError(f"Cannot insert empty row. The following attributes require values: {required_attrs}")
            # All attributes have defaults - allow empty insert
            row_to_insert = {"names": (), "placeholders": (), "values": ()}
        else:
            row_to_insert = dict(zip(("names", "placeholders", "values"), zip(*attributes)))
        if not field_list:
            # first row sets the composition of the field list
            field_list.extend(row_to_insert["names"])
        else:
            #  reorder attributes in row_to_insert to match field_list
            order = list(row_to_insert["names"].index(field) for field in field_list)
            row_to_insert["names"] = list(row_to_insert["names"][i] for i in order)
            row_to_insert["placeholders"] = list(row_to_insert["placeholders"][i] for i in order)
            row_to_insert["values"] = list(row_to_insert["values"][i] for i in order)
        return row_to_insert


def _own_jobs_table(table):
    """
    Return the jobs table of ``table`` as a FreeTable, if it exists and is not shared.

    Only a Compute or Ingest table (dj.Computed or dj.Imported) has a jobs table: ``~~`` followed by its
    table name without leading underscores. The tier is read from the table name,
    as ``Schema.jobs`` does, because ``drop()`` reaches each table as a FreeTable.
    An Entry ``result`` and a Compute ``__result`` map to the same ``~~result``,
    which belongs to the Compute table.

    An Ingest ``_result`` and a Compute ``__result`` share ``~~result``, and its
    rows do not record which table they belong to. While the other table is
    declared, the jobs table is not this table's to drop: this returns None.

    Parameters
    ----------
    table : Table
        Any table, declared or not.

    Returns
    -------
    FreeTable or None
        The jobs table, or None if ``table`` is not auto-populated, the jobs table
        is not declared, or another table shares it.
    """
    from .user_tables import Compute, Ingest, _get_tier

    if _get_tier(table.full_table_name) not in (Compute, Ingest):
        return None
    base_name = table.table_name.lstrip("_")
    jobs = FreeTable(table.connection, table.adapter.make_full_table_name(table.database, "~~" + base_name))
    if not jobs.is_declared:
        return None
    namesake = _jobs_table_namesake(table)
    if namesake is not None:
        logger.warning(
            f"Jobs table {jobs.full_table_name} is shared by {table.full_table_name} and "
            f"{namesake.full_table_name}, so it is kept. Its rows do not record which table they belong to."
        )
        return None
    return jobs


def _jobs_table_namesake(table):
    """
    Return the declared table whose jobs table has the same name as that of ``table``.

    An Ingest ``_result`` and a Compute ``__result`` both map to ``~~result``.

    Parameters
    ----------
    table : Table
        A Compute or Ingest table.

    Returns
    -------
    FreeTable or None
        ``__result`` for ``_result`` and ``_result`` for ``__result``, if declared.
    """
    base_name = table.table_name.lstrip("_")
    namesake_name = ("_" if table.table_name.startswith("__") else "__") + base_name
    namesake = FreeTable(table.connection, table.adapter.make_full_table_name(table.database, namesake_name))
    return namesake if namesake.is_declared else None


def _cancel_interrupted_transaction(conn):
    """
    Roll back the transaction that ``delete()`` opened, after an interruption.

    If the rollback fails, as it can when Ctrl-C stopped a query partway, or is
    itself interrupted, the connection is closed instead: the server then
    discards the transaction. Either way the connection is left outside any
    transaction, and the original interruption is what the caller sees.
    """
    try:
        conn.cancel_transaction()
    except BaseException as error:
        logger.warning(
            f"Could not roll back the delete transaction ({error!r}); "
            + ("closing the connection." if conn.adapter.connects_to_server else "rolling back again.")
        )
        _discard_transaction(conn)


def _discard_transaction(conn):
    """
    Close ``conn`` so that the server ends its open transaction, and mark the
    connection as outside any transaction.

    Without the reset, the next query would reconnect and then fail with
    "Connection was lost during a transaction".

    An in-memory database is not closed, which would discard all of it: the
    transaction is rolled back instead.
    """
    if not conn.adapter.connects_to_server:
        try:
            conn.query(conn.adapter.rollback_sql())
        except Exception as error:
            logger.debug(f"Rolling back failed ({error!r}).")
        finally:
            conn._in_transaction = False
        return
    try:
        conn.close()
    except Exception as error:
        # Already closed or broken: the server ends the transaction either way
        logger.debug(f"Closing the connection failed ({error!r}).")
    finally:
        conn._in_transaction = False


def _one_line(text):
    """Return ``text`` with line breaks replaced, so it stays on its line of a definition."""
    return re.sub(r"[\r\n]+", " ", text) if text else text


def _quoted(text):
    """Return ``text`` as a double-quoted string literal on one line."""
    return '"{}"'.format(_one_line(text).replace("\\", "\\\\").replace('"', '\\"'))


def _is_projection_name(name):
    """
    Whether ``name``, written unquoted as a ``.proj()`` keyword argument, is parsed back as itself.

    ``describe()`` writes a projected foreign key as ``Parent.proj(new="old")`` and
    ``alter()`` reads it back with :func:`~datajoint.declare.parse_foreign_key_reference`.
    Any name that parser reads back unchanged is accepted, Python keywords such as
    ``class`` included.
    """
    try:
        steps = parse_foreign_key_reference(f'Parent.proj({name}="")')
    except (ValueError, SyntaxError):
        return False
    return steps == [("name", "Parent"), ("proj", [], {name: ""})]


def _caller_stacklevel() -> int:
    """
    The ``stacklevel`` with which the calling function warns about the line that called DataJoint.

    ``insert`` is called directly, through ``insert1`` or ``insert_dataframe``, or at
    the end of a ``with table.staged_insert1`` block, which ``contextlib`` runs.
    """
    level = 1
    frame = inspect.currentframe().f_back
    while frame.f_back and frame.f_globals.get("__name__", "").split(".")[0] in ("datajoint", "contextlib"):
        frame = frame.f_back
        level += 1
    return level


def lookup_class_name(name, context, depth=3):
    """
    Find a table's class in the context given its full table name.

    Given a table name in the form `schema_name`.`table_name`, find its class in
    the context.

    Parameters
    ----------
    name : str
        Full table name in format `schema_name`.`table_name`.
    context : dict
        Dictionary representing the namespace.
    depth : int, optional
        Search depth into imported modules, helps avoid infinite recursion.

    Returns
    -------
    str or None
        Class name found in the context or None if not found.
    """
    # breadth-first search
    nodes = [dict(context=context, context_name="", depth=depth)]
    while nodes:
        node = nodes.pop(0)
        for member_name, member in node["context"].items():
            # skip IPython's implicit variables
            if not member_name.startswith("_"):
                if inspect.isclass(member) and issubclass(member, Table):
                    if member.full_table_name == name:  # found it!
                        return ".".join([node["context_name"], member_name]).lstrip(".")
                    try:  # look for part tables
                        parts = member.__dict__
                    except AttributeError:
                        pass  # not a UserTable -- cannot have part tables.
                    else:
                        for part in (getattr(member, p) for p in parts if p[0].isupper() and hasattr(member, p)):
                            if inspect.isclass(part) and issubclass(part, Table) and part.full_table_name == name:
                                return ".".join([node["context_name"], member_name, part.__name__]).lstrip(".")
                elif node["depth"] > 0 and inspect.ismodule(member) and member.__name__ != "datajoint":
                    try:
                        nodes.append(
                            dict(
                                context=dict(inspect.getmembers(member)),
                                context_name=node["context_name"] + "." + member_name,
                                depth=node["depth"] - 1,
                            )
                        )
                    except (ImportError, TypeError):
                        pass  # could not inspect module members, skip
    return None


class FreeTable(Table):
    """
    A base table without a dedicated class.

    Each instance is associated with a table specified by full_table_name.

    Parameters
    ----------
    conn : datajoint.Connection
        A DataJoint connection object.
    full_table_name : str
        Full table name in format `database`.`table_name`.
    """

    def __init__(self, conn, full_table_name):
        self.database, self._table_name = conn.adapter.split_full_table_name(full_table_name)
        self._connection = conn
        # the quoted name, so that a join recognizes the table however its name was given
        self._support = [self.full_table_name]
        self._heading = Heading(
            table_info=dict(
                conn=conn,
                database=self.database,
                table_name=self.table_name,
                context=None,
            )
        )

    def _unhide_call(self, name):
        """A FreeTable has no class of its own to name: name the table it is built on, on the default connection."""
        return f'dj.FreeTable(dj.conn(), {self.full_table_name!r}).unhide("{name}")'

    def __repr__(self):
        return f"FreeTable({self.full_table_name})\n" + super().__repr__()
