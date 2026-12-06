"""
``self.upstream``: the rows a ``make()`` call may read.

``make(key)`` reads from the upstream cone of the whole row it inserts. Part of
that cone is known before ``make()`` runs: the rows the new row references
through its primary key, and everything they depend on. The rest comes from the
*made references*, the rows the new row and its parts reference through other
foreign keys, whose values ``make()`` chooses. A made reference becomes readable
once ``make()`` fixes its value with ``self.upstream.fetch1(X, key)``.
"""

from __future__ import annotations

import inspect
import logging
from dataclasses import dataclass

from .diagram import Diagram, _load_graph, _schema_of, _traversal_schema
from .errors import DataJointError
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

    It is the diagram ``U(S_k)``: the rows that the new row references through
    its primary key, one for each foreign key in the primary key, and every row
    they depend on, including the parts of every ancestor master and the tables
    reached through them. It is built as one upward expansion with one seed for
    each of those rows. Each made reference fixed with :meth:`fetch1` adds the
    rows the fetched row depends on.

    ``self.upstream[T]`` returns ``T`` restricted to the rows it holds. It
    raises ``DataJointError`` for the table ``make()`` fills and its parts, for
    a table reachable only through made references whose values are not fixed
    yet, and for any other table outside it.
    """

    def __init__(self, table, key) -> None:
        connection = table.connection
        self._target = table.full_table_name
        self._key = dict(key)
        self._fixed: list = []  # (table, primary key) of each row fetched by fetch1()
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
        self._check_parents()
        self._build()

    # --- building ------------------------------------------------------------------

    def _check_parents(self) -> None:
        """Raise ``KeyVanished`` if a row the key references through the primary key is gone."""
        from .table import FreeTable

        for parent, parent_key in self._parents:
            if not len(FreeTable(self._connection, parent) & parent_key):
                raise KeyVanished(
                    f"The row of {parent} that the key {self._key} of {self._target} references " f"no longer exists."
                )

    def _build(self) -> None:
        """Expand upward from the primary key's parent rows and the rows fetched so far, in one plan."""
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
        Forget the made references fixed so far.

        A tripartite ``make()`` runs ``make_fetch`` again inside the transaction;
        that run fixes its made references again before it reads above them.
        """
        self._check_parents()
        if self._fixed:
            self._fixed = []
            self._build()

    # --- reading -------------------------------------------------------------------

    def _name(self, key) -> tuple:
        """The full table name ``key`` names, among every loaded table, and an instance of its class."""
        return self._resolve_table(key, self._connection.dependencies.nodes())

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
        through = self._unfixed_through(full_name)
        if through:
            references = "; ".join(ref.describe(adapter) for ref in through)
            parents = sorted({_short(ref.parent, adapter) for ref in through})
            raise DataJointError(
                f"{operation}: {name} is reachable only through made references whose values "
                f"make() has not fixed yet: {references}. A made reference is a foreign key of "
                f"{target} or of one of its parts outside its primary key, and make() chooses its "
                f"value. Fix the reference first with self.upstream.fetch1(X, key), where X is the "
                f"referenced table ({', '.join(parents)}) and key gives the values of its declared "
                f"primary key or of a declared unique key: it fetches that one row and adds the rows "
                f"it depends on to self.upstream. Store the fetched row as the reference's value."
            )
        raise DataJointError(
            f"{operation}: {name} is not upstream of the row that make() inserts into {target}. "
            f"self.upstream holds the rows that the key's parents depend on, and those of the "
            f"made references fixed so far with self.upstream.fetch1()."
        )

    def __getitem__(self, key):
        """
        Return table ``key`` restricted to the rows ``make()`` may read from it.

        Raises
        ------
        DataJointError
            For the table ``make()`` fills and its parts, for a table reachable
            only through made references not fixed yet, and for a table outside
            ``self.upstream``.
        """
        full_name, table = self._name(key)
        if full_name in self._own or full_name not in self._restrictions:
            self._refuse(full_name, f"self.upstream[{_short(full_name, self._connection.adapter)}]")
        return self._restricted(full_name, table)

    def fetch1(self, table, key) -> dict:
        """
        Fetch the row of a made reference by its declared key, and read above it from now on.

        A made reference is a foreign key of the table ``make()`` fills, or of
        one of its parts, outside its primary key; ``make()`` chooses its value.
        ``fetch1`` returns the one row of ``table`` whose declared primary key,
        or a declared unique key, equals ``key``, and adds the rows it depends on
        to ``self.upstream`` for the rest of the call. The fetched row is the one
        to store as the reference's value. A value that ``make()`` computes or
        copies is registered with the same call before reading above it.

        Parameters
        ----------
        table : type, Table, or str
            The table that a made reference points to.
        key : dict
            The values of ``table``'s primary key, or of one of its declared
            unique keys, and of no other attribute.

        Returns
        -------
        dict
            The row.

        Raises
        ------
        DataJointError
            If no made reference points to ``table``, if ``key`` does not give
            exactly a declared key of ``table``, or if no row matches. When no
            row matches, a nullable reference may store NULL instead.
        """
        full_name, instance = self._name(table)
        adapter = self._connection.adapter
        name = _short(full_name, adapter)
        target = _short(self._target, adapter)
        if not any(ref.parent == full_name for ref in self._made):
            targets = ", ".join(sorted({_short(ref.parent, adapter) for ref in self._made})) or "none"
            raise DataJointError(
                f"self.upstream.fetch1({name}, ...): no made reference of {target} points to {name}. "
                f"fetch1() fetches the row of a made reference: a table that {target} or one of its "
                f"parts references outside its primary key (here: {targets}). Read the parents in "
                f"the primary key and their ancestors with self.upstream[T]."
            )
        if instance is None:
            from .table import FreeTable

            instance = FreeTable(self._connection, full_name)
        if not isinstance(key, dict):
            try:
                key = dict(key)
            except (TypeError, ValueError):
                raise DataJointError(
                    f"self.upstream.fetch1({name}, key): key must be a dict of attribute values, " f"not {type(key).__name__}."
                ) from None
        declared = [tuple(instance.primary_key)] + [
            columns for columns, index in (instance.heading.indexes or {}).items() if index["unique"]
        ]
        if not any(set(key) == set(columns) for columns in declared):
            accepted = "; ".join("(" + ", ".join(columns) + ")" for columns in declared)
            raise DataJointError(
                f"self.upstream.fetch1({name}, key): key must give exactly the declared primary key "
                f"of {name} or one of its declared unique keys: {accepted}. Got ({', '.join(key)}). "
                f"Searching a table to choose a reference does not fix it: the result would depend on "
                f"rows the stored reference does not name."
            )
        matched = instance & key
        if not len(matched):
            raise DataJointError(
                f"self.upstream.fetch1({name}, {key}): no row of {name} matches. "
                f"A nullable reference may store NULL instead, which records the miss."
            )
        row = matched.fetch1()
        self._fixed.append((full_name, {k: row[k] for k in instance.primary_key}))
        self._build()
        return row
