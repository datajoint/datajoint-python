"""
``self.upstream``: the rows a ``make()`` call may read.

``make(key)`` reads from the upstream cone of the whole row it inserts. Part of
that cone is known before ``make()`` runs: ``U(S_k)``, the rows the new row
references through its primary key, and everything they depend on. The rest
comes from the *made references*, the rows the new row and its parts reference
through other foreign keys, whose values ``make()`` chooses.

At each point of a call, ``make()`` may read the *readable set*
``R = U(S_k) ∪ U(a1) ∪ U(a2) ∪ …``, where ``a1, a2, …`` are the rows of the
made references fixed so far. ``self.upstream[X]`` reads the rows of ``X`` in
``U(S_k)``; ``self.upstream[X, key]`` reads the rows of ``X`` in ``R`` that
match ``key``, and, when ``X`` is the target of a made reference and ``key``
gives a declared key of ``X``, fixes that reference first: it reads the row from
the whole table and adds the rows it depends on to ``R``.
"""

from __future__ import annotations

import collections.abc
import inspect
import logging
from dataclasses import dataclass

from .diagram import Diagram, _load_graph, _schema_of, _traversal_schema
from .errors import DataJointError, UpstreamKeyError
from .expand import node_set

logger = logging.getLogger(__name__.split(".")[0])


class KeyVanished(Exception):
    """
    A row that the key of a ``make()`` call references through its primary key is gone.

    Another session deleted it after the key was reserved, so the key has left
    the key source. ``populate()`` skips the key and records no error.
    """


@dataclass(frozen=True)
class MadeReference:
    """
    A foreign key of the table or of one of its parts outside the primary key's parents.

    Parameters
    ----------
    child : str
        The referencing table: the table itself or one of its parts.
    parent : str
        The referenced table.
    attr_map : tuple of (str, str)
        Each attribute of the child, paired with the parent attribute it references.
    """

    child: str
    parent: str
    attr_map: tuple

    def describe(self, adapter) -> str:
        attributes = ", ".join(c if c == p else f"{c} -> {p}" for c, p in self.attr_map)
        return f"{_short(self.child, adapter)} -> {_short(self.parent, adapter)} ({attributes})"


def _short(full_table_name: str, adapter) -> str:
    """A table name without quotes, as ``schema.table``."""
    schema, table = adapter.split_full_table_name(full_table_name)
    return f"{schema}.{table}"


class Upstream(Diagram):
    """
    The rows a ``make(key)`` call may read: ``self.upstream``.

    As a diagram, it holds the readable set ``R``: ``U(S_k)``, the rows that the
    new row references through its primary key, one for each foreign key in the
    primary key, and every row they depend on, including the parts of every
    ancestor master and the tables reached through them; and the rows that each
    made reference fixed so far depends on. It is built as one upward expansion
    with one seed for each of those rows.

    ``self.upstream[X]`` returns ``X`` restricted to its rows in ``U(S_k)``,
    which do not change during the call. ``self.upstream[X, key]`` returns
    ``X`` restricted to its rows in ``R`` that match ``key``, a dict. Both are
    query expressions: every fetch method and every query operator works on
    them.

    A key is *complete* for ``X`` when it gives a value other than None for
    every attribute of a declared key of ``X``: its primary key or a declared
    unique index. A complete key selects at most one row, and restricts ``X``
    by the attributes of that declared key alone, so a fetched row from another
    table can serve as the key even when it shares other attribute names with
    ``X``. With a complete key, ``self.upstream[X, key]`` reads the database
    when it is called, and raises :class:`~datajoint.errors.UpstreamKeyError`
    when no row matches. Any other key restricts ``X`` by every attribute it
    shares with ``X``, as a dict restriction does.
    When ``X`` is the target of a made reference, a complete key fixes it: the
    row is read from the whole table ``X``, and the rows it depends on join
    ``R`` for the rest of the call. Store that row in the made reference.

    Both forms raise ``DataJointError`` for the table ``make()`` fills and its
    parts, for a table reachable only through made references not fixed yet,
    and for any other table outside the rows they read.
    """

    def __init__(self, table, key) -> None:
        connection = table.connection
        self._owner = table  # the table whose make() call this serves
        self._target = table.full_table_name
        self._key = dict(key)
        self._fixed: list = []  # (table, primary key) of each row a made reference was fixed to
        module = inspect.getmodule(type(table))
        context = dict(vars(module)) if module is not None else {}
        self._init_empty(connection, context)
        adapter = connection.adapter
        # Every table the row and its parts can reference is upstream of the table's schema.
        _load_graph(connection, {_schema_of(self._target, adapter)}, "up")
        schema = _traversal_schema(connection)
        group = schema.whole_group(self._target) if self._target in schema.tables else (self._target,)
        self._own = frozenset(group)
        self._parents = []  # (parent, parent key) for each foreign key in the primary key
        made = []
        for child in group:
            for parent, props in connection.dependencies.parents(child):
                if child == self._target and props["primary"]:
                    parent_key = {p: self._key[c] for c, p in props["attr_map"].items() if c in self._key}
                    self._parents.append((parent, parent_key))
                elif parent not in self._own:
                    made.append(MadeReference(child, parent, tuple(props["attr_map"].items())))
        self._made = tuple(made)
        self._build()
        self._base = dict(self._restrictions)  # U(S_k): what self.upstream[X] reads

    # --- building ------------------------------------------------------------------

    def _build(self) -> None:
        """Expand upward from the primary key's parent rows and the rows fixed so far, in one plan."""
        from .table import FreeTable

        seeds = [(parent, parent_key) for parent, parent_key in self._parents] + list(self._fixed)
        seed = Diagram.__new__(Diagram)
        seed._init_empty(self._connection, self.context)
        seed._closed_down = seed._closed_up = True  # no rows
        for name, restriction in seeds:
            seed = seed + Diagram(FreeTable(self._connection, name) & restriction, context=self.context)
        expanded = Diagram.expand(seed, "up")
        context = self.context
        self._copy_from(expanded)
        self.context = context
        self._up_reason = "it is self.upstream, which holds only what make() may read"

    def _reset(self) -> None:
        """
        Forget the made references fixed so far: ``R`` is ``U(S_k)`` again.

        A tripartite ``make()`` runs ``make_fetch`` again inside the transaction;
        that run fixes its made references again before it reads above them.
        """
        if self._fixed:
            self._fixed = []
            self._build()

    # --- reading -------------------------------------------------------------------

    def _name(self, key) -> tuple:
        """The full table name ``key`` names, among every loaded table, and an instance of its class."""
        from .table import Table

        if isinstance(key, Table) and (key.restriction or key._top is not None):
            raise DataJointError(
                "self.upstream takes a table without restrictions: restrict what it returns instead, "
                "as in self.upstream[X] & condition."
            )
        return self._resolve_table(key, self._connection.dependencies.nodes())

    def _check_open(self) -> None:
        """Raise unless the ``make()`` call that built this object is running and may read."""
        owner = self._owner
        if owner._upstream is not self:
            raise DataJointError(
                "This self.upstream belongs to a make() call that has ended. "
                "Read self.upstream inside the make() call that uses it."
            )
        if owner._upstream_phase == "compute":
            raise DataJointError(
                "self.upstream is not available in make_compute(): make_compute reads nothing from the "
                "database. Read what it needs in make_fetch() with self.upstream and return it."
            )

    def _unfixed_through(self, full_name: str) -> list:
        """The made references through which ``full_name`` can be reached upward."""
        schema = _traversal_schema(self._connection)
        through = []
        for ref in self._made:
            if ref.parent in schema.tables and full_name in node_set(schema, {ref.parent}, "up", "cascade", None):
                through.append(ref)
        return through

    def _refuse(self, full_name: str, operation: str):
        """Raise the error for a table that ``self.upstream`` does not serve."""
        adapter = self._connection.adapter
        name = _short(full_name, adapter)
        target = _short(self._target, adapter)
        if full_name in self._own:
            raise DataJointError(
                f"{operation}: {name} is the table that make() fills, or one of its parts. "
                f"make() writes {target} and its parts and reads nothing from them."
            )
        if full_name in self._restrictions:
            # readable through a fixed made reference, but not in U(S_k)
            raise DataJointError(
                f"{operation}: {name} is readable only through a made reference that make() fixed. "
                f"self.upstream[X] reads the rows that the key's parents depend on; read the rows "
                f"of {name} that a fixed reference depends on with self.upstream[{name}, key], "
                f"where key is a dict such as the fixed row."
            )
        through = self._unfixed_through(full_name)
        if through:
            references = "; ".join(ref.describe(adapter) for ref in through)
            parents = sorted({_short(ref.parent, adapter) for ref in through})
            raise DataJointError(
                f"{operation}: {name} is reachable only through made references whose values "
                f"make() has not fixed yet: {references}. A made reference is a foreign key of "
                f"{target} or of one of its parts outside its primary key, and make() chooses its "
                f"value. Fix the reference first with self.upstream[Y, key], where Y is the "
                f"referenced table ({', '.join(parents)}) and key gives the values of its declared "
                f"primary key or of a declared unique index: it reads that one row and adds the rows "
                f"it depends on to what make() may read. Store the fetched row as the reference's value."
            )
        raise DataJointError(
            f"{operation}: {name} is not upstream of the row that make() inserts into {target}. "
            f"self.upstream holds the rows that the key's parents depend on, and those of the "
            f"made references fixed so far with self.upstream[Y, key]."
        )

    def _instance(self, full_name: str, table):
        """An instance of the table, without restrictions."""
        if table is None:
            from .table import FreeTable

            table = FreeTable(self._connection, full_name)
        return table

    @staticmethod
    def _declared_key(table, key) -> dict | None:
        """
        The values ``key`` gives for a declared key of ``table``, or None if it gives none completely.

        A declared key is the primary key or a declared unique index. Every one of
        its attributes must be in ``key`` with a value other than None: a unique
        index admits any number of rows whose values are NULL.
        """
        declared = [tuple(table.primary_key)] + [
            tuple(columns) for columns, index in (table.heading.indexes or {}).items() if index["unique"]
        ]
        for columns in declared:
            if all(c in key and key[c] is not None for c in columns):
                return {c: key[c] for c in columns}
        return None

    def __getitem__(self, item):
        """
        Return the rows ``make()`` may read from a table.

        Parameters
        ----------
        item : table, or (table, key)
            ``self.upstream[X]`` returns the rows of ``X`` in ``U(S_k)``.
            ``self.upstream[X, key]`` returns the rows of ``X`` in ``R`` that
            match ``key``, a dict; with a complete key for the target of a made
            reference, it fixes that reference first.

        Returns
        -------
        QueryExpression
            ``X`` restricted to those rows.

        Raises
        ------
        UpstreamKeyError
            If ``key`` is complete for ``X`` and selects no row.
        DataJointError
            For the table ``make()`` fills and its parts, for a table reachable
            only through made references not fixed yet, and for a table outside
            ``self.upstream``.
        """
        self._check_open()
        if isinstance(item, tuple):
            if len(item) != 2:
                raise DataJointError(
                    "self.upstream takes a table, self.upstream[X], or a table and a key, self.upstream[X, key]."
                )
            return self._read(*item)
        full_name, table = self._name(item)
        if full_name in self._own or full_name not in self._base:
            self._refuse(full_name, f"self.upstream[{_short(full_name, self._connection.adapter)}]")
        return self._restricted(full_name, table, restriction=self._base[full_name])

    def _read(self, item, key):
        """``self.upstream[X, key]``: the rows of ``X`` in ``R`` that match ``key``."""
        full_name, table = self._name(item)
        adapter = self._connection.adapter
        name = _short(full_name, adapter)
        operation = f"self.upstream[{name}, key]"
        if full_name in self._own:
            self._refuse(full_name, operation)
        if not isinstance(key, collections.abc.Mapping):
            raise DataJointError(
                f"{operation}: key must be a dict of attribute values, such as a fetched row, " f"not {type(key).__name__}."
            )
        instance = self._instance(full_name, table)
        declared = self._declared_key(instance, key)
        complete = declared is not None
        if declared is not None and any(ref.parent == full_name for ref in self._made):
            self._fix(full_name, instance, declared, operation)
        if full_name not in self._restrictions:
            if complete or not any(ref.parent == full_name for ref in self._made):
                self._refuse(full_name, operation)
            raise DataJointError(
                f"{operation}: {name} is the target of a made reference of {_short(self._target, adapter)} "
                f"that make() has not fixed. Fix it with a key that gives the primary key of {name} or one "
                f"of its declared unique indexes: a search by other attributes does not fix it, because its "
                f"result would depend on rows the stored reference does not name."
            )
        result = self._restricted(full_name, table) & (declared if complete else dict(key))
        if complete and not len(result):
            raise UpstreamKeyError(f"{operation}: no row of {name} that make() may read matches {declared}.")
        return result

    def _fix(self, full_name: str, instance, declared: dict, operation: str) -> None:
        """Read the row of a made reference from the whole table, and add the rows it depends on to ``R``."""
        name = _short(full_name, self._connection.adapter)
        rows = (instance & declared).keys()
        if not rows:
            raise UpstreamKeyError(
                f"{operation}: no row of {name} matches {declared}. "
                f"A nullable made reference may store NULL instead, which records the miss."
            )
        row = rows[0]  # a declared key with no NULL value selects one row
        if full_name in self._restrictions and len(self._restricted(full_name) & row):
            return  # already readable: R does not grow
        self._fixed.append((full_name, row))
        self._build()
