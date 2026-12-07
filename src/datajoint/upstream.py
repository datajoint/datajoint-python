"""
``self.upstream``: the tables a table's ``make()`` reads from, and keyed reads of them.

The upstream cone of a table ``T`` holds every table upstream of ``T`` or of any
of its parts through any foreign key, primary or secondary, followed
transitively, together with the whole group (master and parts) of every master
in it and what is upstream of those. ``T`` and its parts are not in the cone.

``self.upstream[X]`` is the table ``X`` of the cone, without restriction.
``self.upstream[X, key]`` is ``X`` restricted to the rows that ``key`` reaches
along the foreign-key paths from ``T`` or one of its parts to ``X``.
"""

from __future__ import annotations

import collections.abc
import inspect
import re

import networkx as nx

from .diagram import Diagram, _load_graph, _schema_of, _seed_term, _traversal_schema
from .errors import DataJointError
from .expand import step_up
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

    ``self.upstream[X]`` returns ``X`` without restriction.
    ``self.upstream[X, key]`` returns ``X`` restricted to the rows that ``key``
    reaches along the foreign-key paths from the table or one of its parts to
    ``X``; ``self.upstream[X, key, via]`` chooses among several such paths.
    ``X`` is a table class, a table without restriction, or the name of an
    attribute, which stands for the one table of the cone that declares it.
    """

    def __init__(self, table) -> None:
        connection = table.connection
        module = inspect.getmodule(type(table))
        self._init_empty(connection, dict(vars(module)) if module is not None else {})
        self._target = table.full_table_name
        _load_graph(connection, {_schema_of(self._target, connection.adapter)}, "up")
        schema = _traversal_schema(connection)
        self._schema = schema
        own = schema.whole_group(self._target) if self._target in schema.tables else (self._target,)
        self._own = frozenset(own)
        cone, frontier = set(), list(own)
        while frontier:
            for fk in schema.fks_of(frontier.pop()):
                for member in schema.whole_group(fk.parent):
                    if member not in cone and member not in self._own:
                        cone.add(member)
                        frontier.append(member)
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
            name, table = self._origin(item), None
        else:
            if isinstance(item, Table) and (item.restriction or item._top is not None):
                raise DataJointError(
                    "self.upstream takes a table without restrictions: restrict what it returns instead, "
                    "as in self.upstream[X] & condition."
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
        """The one table of the cone that declares ``attribute`` itself, not through a foreign key."""
        from .table import FreeTable

        found = []
        for name in self._restrictions:
            inherited = {a for fk in self._schema.fks_of(name) for a in fk.attributes}
            if attribute not in inherited and attribute in FreeTable(self._connection, name).heading.names:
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

    def _describe(self, route) -> str:
        """A path of foreign keys, as ``T -> Session [pre_session -> session_id] -> Animal``."""
        steps = [self._label(route[0].child)]
        for fk in route:
            renamed = ", ".join(f"{c} -> {p}" for c, p in fk.attr_map if c != p)
            steps.append(f"{self._label(fk.parent)}" + (f" [{renamed}]" if renamed else ""))
        return " -> ".join(steps)

    # --- reading -------------------------------------------------------------------

    def __getitem__(self, item):
        """
        Return a table of the cone, or its rows that a key reaches.

        Parameters
        ----------
        item : X, (X, key), or (X, key, via)
            ``X`` is a table class, a table without restriction, or an
            attribute name, which stands for the one table of the cone that
            declares that attribute itself. ``key`` is a dict, such as the
            ``make()`` key, optionally extended with values of the table's
            secondary foreign-key attributes or of a part's attributes.
            ``via`` is a table of the cone that the path must pass through, an
            attribute of the table or of a part that the path's first foreign
            key must hold, or a tuple of them.

        Returns
        -------
        QueryExpression
            ``X`` without restriction, or restricted to the rows that ``key``
            reaches. It is evaluated lazily; an empty result raises nothing.

        Raises
        ------
        DataJointError
            For the table and its parts, for a table outside the cone, and for
            a key that reaches ``X`` along no foreign-key path or along several.
        """
        if not isinstance(item, tuple):
            return self._table(item)[1]
        if len(item) not in (2, 3):
            raise DataJointError(
                "self.upstream takes a table X, or X and a key, self.upstream[X, key], "
                "or X, a key and a path choice, self.upstream[X, key, via]."
            )
        return self._read(*item)

    def _read(self, item, key, via=()):
        """``self.upstream[X, key, via]``: the rows of ``X`` that ``key`` reaches."""
        name, table = self._table(item)
        operation = f"self.upstream[{self._label(name)}, key]"
        if not isinstance(key, collections.abc.Mapping):
            raise DataJointError(f"{operation}: key must be a dict of attribute values, not {type(key).__name__}.")
        via_attributes, via_tables = set(), set()
        for v in via if isinstance(via, tuple) else (via,):
            if isinstance(v, str) and _ATTRIBUTE.fullmatch(v):
                via_attributes.add(v)
            else:
                via_tables.add(self._table(v)[0])
        schema = self._schema
        # the tables of the cone from which X is upstream, X included
        reach = ({name} | nx.descendants(self._connection.dependencies, name)) & set(self._restrictions)
        # A path is identified by its last dict state (table, values) and the foreign keys after it.
        # paths[t] maps each path that reaches t to (a route, for messages; the sets of via tables it passes).
        paths: dict = collections.defaultdict(dict)
        missing = []
        for start in sorted(self._own):
            for fk in schema.fks_of(start):
                if fk.parent not in reach or not via_attributes <= set(fk.attributes):
                    continue
                lacking = [c for c in fk.attributes if key.get(c) is None]
                if lacking:
                    missing.append((fk, lacking))
                    continue
                state = frozenset((p, key[c]) for c, p in fk.attr_map)
                passes = {frozenset({fk.parent} & via_tables)}
                _add(paths[fk.parent], (fk.parent, state, ()), (fk,), passes)
        # children before parents, so each table's paths are complete before they extend
        for t in reversed(list(nx.topological_sort(self._connection.dependencies.subgraph(reach)))):
            if t == name:
                break
            for (anchor, state, after), (route, passes) in paths[t].items():
                values = dict(state)
                for fk in schema.fks_of(t):
                    if fk.parent not in reach:
                        continue
                    if not after and all(c in values for c in fk.attributes):
                        sig = (fk.parent, frozenset((p, values[c]) for c, p in fk.attr_map), ())
                    else:
                        sig = (anchor, state, after + (fk,))
                    _add(paths[fk.parent], sig, route + (fk,), {s | ({fk.parent} & via_tables) for s in passes})
        found = [(sig, route) for sig, (route, passes) in paths[name].items() if frozenset(via_tables) in passes]
        if not found:
            raise DataJointError(self._no_path(operation, name, missing, via, reach))
        if len(found) > 1:
            listed = "; ".join(f"({i}) {self._describe(route)}" for i, (_, route) in enumerate(found, 1))
            first = [set(route[0].attributes) for _, route in found]
            example = sorted(first[0] - set.intersection(*first))
            raise DataJointError(
                f"{operation}: key reaches {self._label(name)} along {len(found)} foreign-key paths: {listed}. "
                f"Choose one with self.upstream[X, key, via], where via is a table the path passes through, "
                f"or the attribute of {self._label(self._target)} or of its part that the path's first "
                f"foreign key holds" + (f", such as {example[0]!r}." if example else ".")
            )
        (anchor, state, after), _ = found[0]
        if not after:
            return table & dict(state)
        from .table import FreeTable

        term = _seed_term(FreeTable(self._connection, anchor) & dict(state))
        for fk in after:
            term = step_up(schema, fk.child, fk.attr_map, fk.parent, term, schema.is_nullable(fk))
        return self._restricted(name, table, restriction=term)

    def _no_path(self, operation, name, missing, via, reach) -> str:
        """The message for a key that reaches ``name`` along no foreign-key path."""
        target, label = self._label(self._target), self._label(name)
        if not any(fk.parent in reach for start in self._own for fk in self._schema.fks_of(start)):
            master = self._schema.whole_group(name)[0]
            hint = (
                f" Read the rows of {self._label(master)} that key reaches and restrict by them, as in "
                f"self.upstream[{label}] & self.upstream[{self._label(master)}, key].proj()."
                if master != name
                else ""
            )
            return (
                f"{operation}: no foreign-key path leads from {target} or its parts to {label}, which is "
                f"upstream only through the group of an upstream master.{hint}"
            )
        message = f"{operation}: key reaches {label} along no foreign-key path"
        if via:
            message += " that the via argument allows"
        if not missing:
            return message + "."
        needs = "; ".join(
            f"{', '.join(lacking)} (for {self._label(fk.child)} -> {self._label(fk.parent)})" for fk, lacking in missing
        )
        return (
            f"{message}. A path starts with a foreign key of {target} or of one of its parts whose attributes "
            f"key gives in full; key would have to give one of: {needs}."
        )


def _add(paths: dict, sig: tuple, route: tuple, passes: set) -> None:
    """Record a path under its identity; paths that share it are one path."""
    if sig in paths:
        paths[sig][1].update(passes)
    else:
        paths[sig] = (route, set(passes))
