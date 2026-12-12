"""
Executable reference model of ``Diagram.expand``.

An executable copy of the traversal specification, in terms of rows. It holds
rows in plain Python dictionaries, needs no database, and defines the rows the
engine must select:

- ``D(S)``: the smallest set that contains the seed rows ``S`` and is closed
  downward (with each row, the rows that reference it) and entity-closed (with
  each row, its whole entity instance). ``expand(seed, "down")``.
- ``U(S)``: the same upward (with each row, the rows it references).
  ``expand(seed, "up")``.
- ``D1(S)`` and ``U1(S)``: the closures under foreign keys alone, the rows of
  ``part_integrity="enforce"`` and ``"ignore"``.
- The bounded closures ``Dⁿ``, ``Uⁿ``, ``D1ⁿ``, ``U1ⁿ`` of ``max_steps=n``, in
  which the foreign keys inside a master-part group cost no step.
- The table-level node set of each expansion.

Model
-----
- A schema is a list of tables in declaration order and a list of foreign keys.
  A foreign key maps child attributes onto the parent's primary key
  (``attr_map``). Parallel foreign keys between two tables are separate.
- A foreign key with a NULL in any of its attributes references nothing (SQL's
  MATCH SIMPLE). Foreign keys can share attributes, so partial NULLs occur.
- A part belongs to its master through a chain of required (not nullable)
  foreign keys, to the master or to another part of the same master, in the
  primary key or not. Each member of a group has an anchor, the member whose
  primary key it holds: the master for a part that references the master
  directly under its attribute names, or for a part whose chain holds the
  master's key in the primary key of every part along it, or the referenced part
  when that part holds its anchor's key among its secondary attributes. A part
  row's master row is its anchor row's master row. A part that references its
  master directly may also reference another part whose route gives a part as
  the anchor. That reference is off the part's route: it is a step like a
  foreign key to a table outside the group, and a database may name another
  master row through it than through the direct reference. The master and its parts form a group, and
  an entity instance is a master row with the part rows that reach it.
- A database is ``{table: {pk_tuple: row_dict}}``, where ``pk_tuple`` lists the
  primary-key values in the order of ``TableSpec.pk``.
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Callable, Iterable, Mapping

import networkx as nx

Row = tuple  # (table name, primary-key tuple)
DB = dict


@dataclass(frozen=True)
class TableSpec:
    """
    One table of a model schema.

    Parameters
    ----------
    name : str
        Table name. A part is named ``<master>__<part>``.
    pk : tuple[str, ...]
        Primary-key attributes, in order.
    secondary : tuple[str, ...]
        Secondary attributes.
    master : str, optional
        The master's name if the table is a part.
    """

    name: str
    pk: tuple
    secondary: tuple = ()
    master: str | None = None

    @property
    def heading(self) -> tuple:
        return self.pk + self.secondary


@dataclass(frozen=True)
class FK:
    """
    One foreign key.

    Parameters
    ----------
    child, parent : str
        The referencing and the referenced table.
    attr_map : dict[str, str]
        Each child attribute of the foreign key, mapped to the parent primary-key
        attribute it references.
    nullable : bool
        Whether it was declared ``-> [nullable]``.
    """

    child: str
    parent: str
    attr_map: Mapping = field(hash=False)
    nullable: bool = False

    @property
    def renamed(self) -> bool:
        return any(c != p for c, p in self.attr_map.items())


class Schema:
    """
    Tables in declaration order and the foreign keys between them.

    Attributes
    ----------
    nullable : dict[str, frozenset]
        The attributes of each table that can hold NULL: the secondary
        attributes that a nullable foreign key introduces.
    group : dict[str, str]
        For each master with parts in its group, and for each such part, the
        master's name.
    anchor : dict[str, tuple[str, dict[str, str]]]
        For each member of a group, its anchor and, for each attribute of the
        anchor's primary key, the member's attribute that holds it.
    """

    def __init__(self, tables: Iterable[TableSpec], fks: Iterable[FK]) -> None:
        self.tables = tuple(tables)
        self.fks = tuple(fks)
        self._by_name = {t.name: t for t in self.tables}
        self.nullable = {t.name: self._nullable(t) for t in self.tables}
        self.group = {}
        self.anchor = {}
        for t in self.tables:
            parts = [p for p in self.tables if p.master == t.name]
            if parts:
                self._find_chains(t, parts)

    def table(self, name: str) -> TableSpec:
        return self._by_name[name]

    def fks_of(self, child: str) -> list:
        return [fk for fk in self.fks if fk.child == child]

    def is_nullable(self, fk: FK) -> bool:
        return bool(set(fk.attr_map) & self.nullable[fk.child])

    def is_free(self, fk: FK) -> bool:
        """A foreign key inside a group is free when it gives its child's anchor: it lies on the child's route."""
        g = self.group.get(fk.child)
        if g is None or self.group.get(fk.parent) != g:
            return False
        return self.anchor_through(fk, self.anchor) == self.anchor[fk.child]

    def anchor_through(self, fk: FK, anchors: Mapping):
        """The anchor and anchor attributes that ``fk`` gives its child, given the anchor of its parent."""
        by_parent = {p: c for c, p in fk.attr_map.items()}
        anchor, held = anchors[fk.parent]
        if set(held.values()) <= set(self.table(fk.parent).pk):
            return (anchor, {a: by_parent[q] for a, q in held.items()})
        # the parent holds its anchor's key among its secondary attributes
        return (fk.parent, {p: by_parent[p] for p in self.table(fk.parent).pk})

    def members(self, master: str) -> tuple:
        return tuple(t.name for t in self.tables if self.group.get(t.name) == master)

    def by_name_group(self, table: str) -> set:
        """The master and every table named as its part."""
        master = self.table(table).master or table
        return {master} | {t.name for t in self.tables if t.master == master}

    def _nullable(self, table: TableSpec) -> frozenset:
        seen, nullable = set(), set()
        for fk in self.fks_of(table.name):
            for attr in fk.attr_map:
                if attr not in seen:
                    seen.add(attr)
                    if fk.nullable and attr not in table.pk:
                        nullable.add(attr)
        return frozenset(nullable)

    def _find_chains(self, master: TableSpec, parts: list) -> None:
        anchors = {master.name: (master.name, {a: a for a in master.pk})}
        for part in parts:  # declaration order: a referenced sibling comes first
            direct = [
                fk
                for fk in self.fks_of(part.name)
                if fk.parent == master.name and not self.is_nullable(fk) and all(c == p for c, p in fk.attr_map.items())
            ]
            if direct:  # a direct reference to the master, under its attribute names
                anchors[part.name] = (master.name, {a: a for a in master.pk})
                continue
            for fk in self.fks_of(part.name):
                if fk.parent not in anchors or self.is_nullable(fk):
                    continue
                anchors[part.name] = self.anchor_through(fk, anchors)
                break
        if len(anchors) > 1:
            self.anchor.update(anchors)
            self.group.update({name: master.name for name in anchors})

    def quotient(self) -> nx.DiGraph:
        """The graph of groups: each master merged with the parts in its group."""
        q = nx.DiGraph()
        q.add_nodes_from({self.group.get(t.name, t.name) for t in self.tables})
        for fk in self.fks:
            u, v = self.group.get(fk.parent, fk.parent), self.group.get(fk.child, fk.child)
            if u != v:
                q.add_edge(u, v)
        return q


def make_db(schema: Schema, data: Mapping) -> DB:
    """Build a database from rows written as tuples in heading order."""
    db = {t.name: {} for t in schema.tables}
    for name, rows in data.items():
        table = schema.table(name)
        for values in rows:
            row = dict(zip(table.heading, values))
            db[name][tuple(row[a] for a in table.pk)] = row
    return db


def fk_value(schema: Schema, fk: FK, row: Mapping):
    """The parent key a row names through ``fk``; None if any attribute is NULL."""
    by_parent = {p: c for c, p in fk.attr_map.items()}
    value = tuple(row[by_parent[a]] for a in schema.table(fk.parent).pk)
    return None if any(v is None for v in value) else value


class RowGraph:
    """
    The row relations of one database and the closures over them.

    ``child(r)`` are the rows that reference ``r``, ``parent(r)`` the rows ``r``
    references, ``inst(r)`` its entity instance.
    """

    def __init__(self, schema: Schema, db: DB) -> None:
        self.schema = schema
        self.db = db
        self.rows = frozenset((t, k) for t, rows in db.items() for k in rows)
        self._parents = {r: set() for r in self.rows}
        self._children = {r: set() for r in self.rows}
        self._free_parents = {r: set() for r in self.rows}
        self._free_children = {r: set() for r in self.rows}
        for fk in schema.fks:
            for key, row in db[fk.child].items():
                value = fk_value(schema, fk, row)
                if value is not None and value in db[fk.parent]:
                    p, c = (fk.parent, value), (fk.child, key)
                    self._parents[c].add(p)
                    self._children[p].add(c)
                    if schema.is_free(fk):
                        self._free_parents[c].add(p)
                        self._free_children[p].add(c)
        self._master = {}
        instances = defaultdict(set)
        for table in schema.tables:  # declaration order: an anchor comes before the parts it anchors
            if table.name not in schema.group:
                continue
            anchor, held = schema.anchor[table.name]
            for key, row in db[table.name].items():
                anchor_row = (anchor, tuple(row[held[a]] for a in schema.table(anchor).pk))
                m = anchor_row if anchor == table.name else self._master[anchor_row]
                self._master[(table.name, key)] = m
                instances[m].add((table.name, key))
        self._inst = {r: frozenset(instances[m]) for r, m in self._master.items()}

    def child(self, r):
        return self._children[r]

    def parent(self, r):
        return self._parents[r]

    def inst(self, r):
        return self._inst.get(r, frozenset({r}))

    def master(self, r):
        return self._master.get(r)

    def closure(self, seed: Iterable, step: Callable) -> frozenset:
        seen = set(seed)
        queue = deque(seen)
        while queue:
            for s in step(queue.popleft()):
                if s not in seen:
                    seen.add(s)
                    queue.append(s)
        return frozenset(seen)

    def D(self, seed):
        return self.closure(seed, lambda r: self.child(r) | self.inst(r))

    def U(self, seed):
        return self.closure(seed, lambda r: self.parent(r) | self.inst(r))

    def D1(self, seed):
        return self.closure(seed, self.child)

    def U1(self, seed):
        return self.closure(seed, self.parent)

    def in_down(self, rows):
        return self.closure(rows, lambda r: self._free_children[r])

    def in_up(self, rows):
        return self.closure(rows, lambda r: self._free_parents[r])

    def bounded(self, seed, direction: str, part_integrity: str, n: int) -> frozenset:
        """``Dⁿ``, ``Uⁿ`` (``"cascade"``) or ``D1ⁿ``, ``U1ⁿ`` (the other modes)."""
        step = self.child if direction == "down" else self.parent
        if part_integrity == "cascade":

            def complete(rows):
                return frozenset().union(*(self.inst(r) for r in rows)) if rows else frozenset()

        else:
            complete = self.in_down if direction == "down" else self.in_up
        current = frozenset(complete(set(seed)))
        for _ in range(n):
            reached = set().union(*(step(r) for r in current)) if current else set()
            current = current | complete(reached)
        return current

    def expand(self, seed, direction: str, part_integrity: str = "cascade", max_steps=None) -> frozenset:
        """The rows of ``expand(seed, direction, part_integrity, max_steps)``."""
        if max_steps is not None:
            return self.bounded(seed, direction, part_integrity, max_steps)
        if part_integrity == "cascade":
            return self.D(seed) if direction == "down" else self.U(seed)
        return self.D1(seed) if direction == "down" else self.U1(seed)

    def splits(self, rows, direction: str) -> bool:
        """
        Whether ``rows`` split an entity instance the way ``"enforce"`` checks.

        ``"down"``: a part row without its master row. ``"up"``: a master row
        without all its part rows. ``"both"``: either, as a bounded expansion checks.
        """
        rows = set(rows)
        down = any(m not in rows for r, m in self._master.items() if r in rows and r != m)
        up = any(not self._inst[r] <= rows for r in rows if self._master.get(r) == r)
        return {"down": down, "up": up, "both": down or up}[direction]


def node_set(schema: Schema, seeds: Iterable[str], direction: str, part_integrity: str, max_steps=None) -> set:
    """The table-level node set of an expansion, per the specification."""
    seeds = set(seeds)
    cascade = part_integrity == "cascade"
    if max_steps is None:
        if cascade:
            q = schema.quotient()
            start = {schema.group.get(t, t) for t in seeds}
            reached = set(start)
            for s in start:
                reached |= nx.descendants(q, s) if direction == "down" else nx.ancestors(q, s)
            tables = {t.name for t in schema.tables if schema.group.get(t.name, t.name) in reached}
        else:
            g = nx.DiGraph()
            g.add_nodes_from(t.name for t in schema.tables)
            g.add_edges_from((fk.parent, fk.child) for fk in schema.fks)
            tables = set(seeds)
            for s in seeds:
                tables |= nx.descendants(g, s) if direction == "down" else nx.ancestors(g, s)
    else:
        dist = {t: 0 for t in seeds}
        queue = deque(seeds)
        while queue:
            t = queue.popleft()
            moves = []
            if cascade and t in schema.group:
                moves += [(m, 0) for m in schema.members(schema.group[t])]
            for fk in schema.fks:
                if (fk.parent if direction == "down" else fk.child) == t:
                    moves.append((fk.child if direction == "down" else fk.parent, 0 if schema.is_free(fk) else 1))
            for other, cost in moves:
                d = dist[t] + cost
                if d <= max_steps and d < dist.get(other, max_steps + 1):
                    dist[other] = d
                    (queue.appendleft if cost == 0 else queue.append)(other)
        tables = set(dist)
    result = set()
    for t in tables:
        result |= schema.by_name_group(t)
    return result


def rows_by_table(rows: Iterable[Row]) -> dict:
    """``{table: set of pk tuples}``."""
    result = defaultdict(set)
    for t, k in rows:
        result[t].add(k)
    return result
