"""
``self.upstream``: the tables a table's ``make()`` reads from, and keyed reads of them.

The upstream cone of a table ``T`` holds every table upstream of ``T`` or of any
of its parts through any foreign key, primary or secondary, followed
transitively, together with the whole group (master and parts) of every master
in it and what is upstream of those: the tables of the upward expansion from
``T``'s group, without ``T`` and its parts.

``self.upstream[X, key]`` is ``X`` restricted to its rows in the upward
expansion from the rows that ``key`` names through the foreign keys of ``T`` and
of its parts::

    self.upstream[X, key] == (
        dj.Diagram.expand(P1 & k1, "up") + dj.Diagram.expand(P2 & k2, "up") + ...
    )[X]

where ``P1, P2, ...`` are the tables those foreign keys reference and ``ki`` is
``key`` mapped onto ``Pi`` through the foreign key's attributes. A foreign key
for which ``key`` lacks a value, or gives None, contributes nothing.

The key is required. Through DataJoint 2.3, ``self.upstream[X]`` returned the
rows of the current ``make()`` key; it now raises.
"""

from __future__ import annotations

import collections.abc
import functools
import inspect
import operator
import re

from .diagram import Diagram, _load_graph, _schema_of, _traversal_schema
from .errors import DataJointError
from .expand import node_set
from .table import lookup_class_name
from .utils import to_camel_case

_ATTRIBUTE = re.compile(r"[a-z_][a-z0-9_]*")


class KeyVanished(Exception):
    """
    A row that the key of a ``make()`` call references through its primary key is gone.

    Another session deleted it after the key was reserved, so the key has left
    the key source. ``populate()`` skips the key and records no error.
    """


class Upstream(Diagram):
    """
    The upstream cone of a table: ``self.upstream``.

    As a diagram, it holds every table of the cone, each without restriction.
    The cone does not depend on any key, so ``self.upstream`` works inside and
    outside ``make()`` alike.

    ``self.upstream[X, key]`` returns ``X`` restricted to its rows in the upward
    expansion from the rows that ``key`` names through the foreign keys of the
    table and of its parts. ``X`` is a table class, a table without
    restriction, or the name of an attribute, which stands for the one table of
    the cone that declares it. The key is required: ``self.upstream[X]`` raises.
    """

    def __init__(self, table) -> None:
        connection = table.connection
        # the names the table's classes resolve from: its module and the context it was declared in
        module = inspect.getmodule(type(table))
        context = dict(vars(module)) if module is not None else {}
        declared = getattr(type(table), "declaration_context", None) or {}
        context.update((k, v) for k, v in declared.items() if k not in ("self", "master"))
        self._init_empty(connection, context)
        self._target = table.full_table_name
        _load_graph(connection, {_schema_of(self._target, connection.adapter)}, "up")
        schema = _traversal_schema(connection)
        self._schema = schema
        own = schema.whole_group(self._target) if self._target in schema.tables else (self._target,)
        self._own = frozenset(own)
        self._reach_cache: dict[str, set] = {}  # the tables of the upward expansion from each referenced table
        # the foreign keys of the table and of its parts to tables outside its group
        self._references = [fk for member in own for fk in schema.fks_of(member) if fk.parent not in self._own]
        # the cone: the tables of the upward expansion from the table's group, without the group
        cone = node_set(schema, [t for t in own if t in schema.tables], "up", "cascade", None) - self._own
        self._restrictions = {name: True for name in sorted(cone)}
        self._expanded_nodes = set(cone)
        self._closed_up = True
        self._down_reason = "it is self.upstream, which holds the tables upstream of a table"

    # --- naming --------------------------------------------------------------------

    def _label(self, name: str) -> str:
        """The class name of a table: from the context when it resolves, else from the table name."""
        found = lookup_class_name(name, self.context)
        if found:
            return found
        table = self._connection.adapter.split_full_table_name(name)[1]
        return ".".join(to_camel_case(p) for p in table.lstrip("#_~").split("__"))

    def _table(self, item) -> tuple:
        """The full name of the table of the cone that ``item`` names, and an instance of it."""
        from .table import FreeTable, Table

        if isinstance(item, str) and _ATTRIBUTE.fullmatch(item):
            name, table = self._resolve_table(self._origin(item), ())
        else:
            if isinstance(item, Table) and (item.restriction or item._top is not None):
                raise DataJointError(
                    "self.upstream takes a table without restrictions: restrict what it returns instead, "
                    "as in self.upstream[X, key] & condition."
                )
            name, table = self._resolve_table(item, self._connection.dependencies.nodes())
        if name in self._own:
            raise DataJointError(
                f"self.upstream: {self._label(name)} belongs to {self._label(self._target)}, the table itself "
                f"or one of its parts. make() writes them; self.upstream holds only the tables upstream of them."
            )
        if name not in self._restrictions:
            raise DataJointError(
                f"self.upstream: {self._label(name)} is not upstream of {self._label(self._target)}: "
                f"no foreign key of {self._label(self._target)} or of its parts leads to it."
            )
        return name, table if table is not None else FreeTable(self._connection, name)

    def _origin(self, attribute: str) -> str:
        """
        The one table of the cone that declares ``attribute`` itself, not through a foreign key.

        An attribute with a lineage record originates in the table its lineage
        names. An attribute without one (a secondary attribute that is not a
        foreign key, or any attribute of a schema without lineage records)
        originates in a table that has it and no foreign key that supplies it.
        """
        from .table import FreeTable

        found = []
        for name in self._restrictions:
            heading = FreeTable(self._connection, name).heading
            if attribute not in heading.names:
                continue
            lineage = heading[attribute].lineage if heading.lineage_available else None
            if lineage is not None:
                database, table = self._connection.adapter.split_full_table_name(name)
                declared = lineage == f"{database}.{table}.{attribute}"
            else:
                declared = attribute not in {a for fk in self._schema.fks_of(name) for a in fk.attributes}
            if declared:
                found.append(name)
        if len(found) != 1:
            where = f"upstream of {self._label(self._target)}"
            if not found:
                raise DataJointError(f"self.upstream[{attribute!r}]: no table {where} declares the attribute.")
            raise DataJointError(
                f"self.upstream[{attribute!r}]: several tables {where} declare the attribute: "
                f"{', '.join(self._label(n) for n in found)}. Name the table instead."
            )
        return found[0]

    def _reference(self, fk) -> str:
        """A foreign key of the table or of a part, as ``Analysis -> Session (pre_session -> session_id)``."""
        attributes = ", ".join(c if c == p else f"{c} -> {p}" for c, p in fk.attr_map)
        return f"{self._label(fk.child)} -> {self._label(fk.parent)} ({attributes})"

    # --- reading -------------------------------------------------------------------

    def __getitem__(self, item):
        """
        Return the rows of a table of the cone in the upward expansion from the rows a key names.

        Parameters
        ----------
        item : (X, key)
            ``X`` is a table class, a table without restriction, or an
            attribute name, which stands for the one table of the cone that
            declares that attribute itself. ``key`` is a dict, such as the
            ``make()`` key, optionally extended with values of the table's
            secondary foreign-key attributes or of a part's attributes.

        Returns
        -------
        QueryExpression
            ``X`` restricted to its rows in
            ``(dj.Diagram.expand(P1 & k1, "up") + dj.Diagram.expand(P2 & k2, "up") + ...)``,
            where ``Pi`` is a table that the table or one of its parts references
            and ``ki`` is ``key`` mapped onto ``Pi`` through that foreign key. A
            foreign key contributes only when ``key`` gives a value other than
            None for each of its attributes. The result is evaluated lazily; an
            empty result raises nothing.

        Raises
        ------
        DataJointError
            Without a key, for the table and its parts, for a table outside the
            cone, for a key that gives no foreign key of the table or its parts in full, and for
            a table that no foreign key the key gives leads to.
        """
        if not isinstance(item, tuple):
            label = self._label(self._table(item)[0])
            raise DataJointError(
                f"self.upstream[{label}] needs a key: write self.upstream[{label}, key]. Through DataJoint 2.3, "
                f"self.upstream[{label}] returned only the rows of the current make() key. "
                f"To read all rows of {label}, use the table itself."
            )
        if len(item) != 2:
            raise DataJointError("self.upstream takes a table X and a key: self.upstream[X, key].")
        return self._read(*item)

    def _read(self, item, key):
        """``self.upstream[X, key]``: the rows of ``X`` in the upward expansion from the rows ``key`` names."""
        from .table import FreeTable

        name, table = self._table(item)
        operation = f"self.upstream[{self._label(name)}, key]"
        if not isinstance(key, collections.abc.Mapping):
            raise DataJointError(f"{operation}: key must be a dict of attribute values, not {type(key).__name__}.")
        given = [fk for fk in self._references if all(key.get(c) is not None for c in fk.attributes)]
        target = self._label(self._target)
        if not given:
            listed = "; ".join(self._reference(fk) for fk in self._references)
            raise DataJointError(
                f"{operation}: key gives no foreign key of {target} or of its parts in full. Each reference "
                f"needs a value other than None for each of its attributes: {listed}."
            )
        leading = [fk for fk in given if name in self._reach(fk.parent)]
        if not leading:
            raise DataJointError(self._not_reached(operation, name, key, given))
        # One upward expansion from the union of the seeds, since expansion distributes over union.
        # The seeds whose expansion cannot reach X add nothing to X's rows, so they are left out.
        seeds = [
            Diagram(FreeTable(self._connection, fk.parent) & {p: key[c] for c, p in fk.attr_map}, context=self.context)
            for fk in leading
        ]
        expanded = Diagram.expand(functools.reduce(operator.add, seeds), "up")
        return expanded._restricted(name, table, restriction=expanded._restrictions.get(name, False))

    def _not_reached(self, operation: str, name: str, key, given: list) -> str:
        """Why no reference that ``key`` gives leads to ``name``, and which values to add to ``key``."""
        label, target = self._label(name), self._label(self._target)
        routes = [fk for fk in self._references if fk not in given and name in self._reach(fk.parent)]
        gives = "; ".join(self._reference(fk) for fk in given)
        message = f"{operation}: key gives only {gives}, and {label} is not above {'it' if len(given) == 1 else 'them'}."
        if not routes:
            return message
        missing = [[c for c in fk.attributes if key.get(c) is None] for fk in routes]
        through = "; ".join(f"{self._reference(fk)}, missing {', '.join(m)}" for fk, m in zip(routes, missing))
        example = ", ".join(f'"{c}": ...' for c in missing[0])
        return (
            f"{message} {label} is above {target} only through "
            f"{'this reference' if len(routes) == 1 else 'one of these references'}: {through}. "
            f"A reference outside the key of make() is usually set by make() itself; once its values are known, "
            f"add them to the key: {operation[:-4]}{{**key, {example}}}]."
        )

    def _reach(self, parent: str) -> set:
        """The tables of the upward expansion from a table: those its rows can bring in."""
        if parent not in self._reach_cache:
            known = parent in self._schema.tables
            self._reach_cache[parent] = node_set(self._schema, {parent}, "up", "cascade", None) if known else {parent}
        return self._reach_cache[parent]
