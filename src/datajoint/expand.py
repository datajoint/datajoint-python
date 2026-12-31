"""
The traversal behind ``Diagram.expand``.

``Diagram.expand(seed, direction)`` selects, in each table it reaches, the rows
that the traversal specification defines: ``D(S)``, the seed rows and every row
that depends on them (``"down"``), or ``U(S)``, the seed rows and every row they
depend on (``"up"``). With ``part_integrity="enforce"`` or ``"ignore"`` it
follows foreign keys alone, which gives ``D1(S)`` and ``U1(S)``.

The rows are computed as restrictions on tables, without reading rows:

1. A **schema description** (:class:`TraversalSchema`) holds the tables, their
   primary keys and nullable attributes, the foreign keys with their attribute
   maps, and the master-part groups with the anchor of each part: the member
   of its group whose key it holds, and the attributes that hold it. It is plain data, built from the connection's
   dependency graph or by hand in tests.
2. The **planner** (:func:`plan`) builds, for each table the expansion can reach,
   a restriction: a tree of terms (:class:`Cond`, :class:`Passed`, :class:`InSub`,
   :class:`Or`, :class:`And`, :class:`IsNotTrue`, or the Booleans ``True`` and
   ``False``). A term refers to another table's restriction by holding the same
   object, so each restriction is defined once and shared, not copied.
3. :func:`compile_term` turns a restriction into an SQL condition.

The restrictions follow two rules. Going down, a parent's restriction is passed
to a child unchanged, renamed through the foreign key, when the foreign key is
required and the restriction reads only the parent's primary key; otherwise the
child is restricted by a subquery over the parent. Going up, a parent is
restricted to the keys that the selected child rows reference, and a step along
a foreign key in the primary key reads those keys straight from the lowest table
it can, skipping the tables in between. A part is lifted to its master and the
master re-expanded to all its parts, so that entity instances stay whole
(``"cascade"``). Restrictions are simplified by Boolean algebra only: a node
whose restriction is ``True`` holds all rows of its table.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Iterable, Mapping

import networkx as nx

from .dependencies import extract_master
from .errors import DataJointError

DIRECTIONS = ("down", "up")
PART_INTEGRITY = ("cascade", "enforce", "ignore")


# =============================================================================
# Schema description
# =============================================================================


@dataclass(frozen=True)
class TableInfo:
    """
    One table of a schema description.

    Parameters
    ----------
    name : str
        Table name: the full table name when built from a connection.
    primary_key : tuple[str, ...]
        Primary-key attributes.
    nullable : frozenset[str]
        Attributes that can hold NULL.
    master : str, optional
        The master's name if the table is named as a part of it.
    """

    name: str
    primary_key: tuple
    nullable: frozenset = frozenset()
    master: str | None = None


@dataclass(frozen=True)
class ForeignKey:
    """
    One foreign key: the child references the parent's primary key.

    Parameters
    ----------
    child : str
        The referencing table.
    parent : str
        The referenced table.
    attr_map : tuple of (str, str)
        Each attribute of the child in the foreign key, paired with the parent's
        primary-key attribute it references.
    """

    child: str
    parent: str
    attr_map: tuple

    @property
    def attributes(self) -> tuple:
        """The child's attributes in the foreign key."""
        return tuple(c for c, _ in self.attr_map)

    @property
    def renamed(self) -> bool:
        """
        True if any attribute has a different name in the child than in the parent.

        A reference to a singleton table, stored in a hidden attribute named after
        the table (``_settings``) and paired with the parent's ``_singleton``, renames
        nothing: the parent has one row, which needs no matching.
        """
        from .declare import SINGLETON_ATTRIBUTE

        return any(c != p for c, p in self.attr_map if p != SINGLETON_ATTRIBUTE)


def anchor_through(parent: str, attr_map, anchors: Mapping, primary_key) -> tuple | None:
    """
    The anchor and anchor attributes that a foreign key to a member of a group gives the referencing part.

    Parameters
    ----------
    parent : str
        The referenced member: the master or another part of the same master.
    attr_map : iterable of (str, str)
        Each attribute of the part, paired with the parent attribute it references.
    anchors : mapping
        The anchor of each known member: ``(anchor, pairs)``, as in
        :attr:`TraversalSchema.anchor`.
    primary_key : callable
        Returns the primary key of a table.

    Returns
    -------
    tuple or None
        ``(anchor, pairs)``: the parent's anchor, with the part's attributes
        that the foreign key pairs with the parent's anchor attributes, when
        these all lie in the parent's primary key; otherwise the parent itself,
        with the part's attributes paired with the parent's primary key. None
        if the parent's anchor is not known.
    """
    if parent not in anchors:
        return None
    anchor, pairs = anchors[parent]
    by_parent = {p: c for c, p in attr_map}
    key = set(primary_key(parent))
    if all(q in key for q, _ in pairs):
        mapped = tuple((by_parent.get(q), a) for q, a in pairs)
        return None if any(c is None for c, _ in mapped) else (anchor, mapped)
    mapped = tuple((by_parent.get(p), p) for p in primary_key(parent))
    return None if any(c is None for c, _ in mapped) else (parent, mapped)


class TraversalSchema:
    """
    The tables, foreign keys, and master-part groups a traversal needs.

    Parameters
    ----------
    tables : iterable of TableInfo
        The tables.
    foreign_keys : iterable of ForeignKey
        The foreign keys between them.

    Attributes
    ----------
    parts : dict[str, tuple[str, ...]]
        For each master, the tables named as its parts, whether or not they have
        a chain of required foreign keys to it.
    group_of : dict[str, str]
        For each table that belongs to a group through a chain of required
        foreign keys, and for each master with such parts, the master's name.
    anchor : dict[str, tuple[str, tuple]]
        For each member of a group, its anchor and anchor attributes: the member
        of the group whose primary key it holds, and the pairs of each of its
        attributes with the anchor's primary-key attribute it holds, in the
        order of the anchor's primary key. The master is its own anchor. A part
        that references its master directly, under the master's attribute
        names, has the master as its anchor. Otherwise, a part whose foreign
        key leads to a member that holds the master's key in its primary key
        has the master as its anchor; a part whose foreign key leads to a part
        that holds its anchor's key among its secondary attributes has that
        part as its anchor, and reaches the master through that part's row.
    carry : dict[str, dict[str, str]]
        For each member of a group whose anchor is the master, the attribute
        that carries each attribute of the master's primary key. The master
        maps its key onto itself.
    off_route : tuple[ForeignKey, ...]
        Foreign keys between two members of one group that do not give the
        child's anchor: they are off the child's route to its master. Each is a
        step, like a foreign key to a table outside the group. A group whose
        master is a singleton table has one entity instance and none.
    stray : tuple[ForeignKey, ...]
        Foreign keys between two members of one group that reach the master by
        another route than the child's anchor, such as a second, renamed
        reference of a part to its master. They link rows of two entity
        instances of the group. Parts declared before DataJoint 2.4 may have
        them; later declarations are refused. A reference to another part
        whose route gives a part as the anchor, not the master, under that
        part's attribute names, from a part that also references its master
        directly is not stray either way: DataJoint 2.4 refuses it at
        declaration too, since nothing keeps the other part's master row the
        same, but in an older part it is read as off the route, a step like a
        foreign key to a table outside the group, and the part's master is the
        one it names directly.
    """

    def __init__(self, tables: Iterable[TableInfo], foreign_keys: Iterable[ForeignKey]) -> None:
        self.tables: dict[str, TableInfo] = {t.name: t for t in tables}
        self.foreign_keys = tuple(fk for fk in foreign_keys if fk.child in self.tables and fk.parent in self.tables)
        self._fks_of = defaultdict(list)
        self._fks_to = defaultdict(list)
        for fk in self.foreign_keys:
            self._fks_of[fk.child].append(fk)
            self._fks_to[fk.parent].append(fk)
        self._position = {name: i for i, name in enumerate(sorted(self.tables))}
        parts = defaultdict(list)
        for t in self.tables.values():
            if t.master is not None and t.master in self.tables:
                parts[t.master].append(t.name)
        self.parts = {m: tuple(sorted(p)) for m, p in parts.items()}
        self.group_of: dict[str, str] = {}
        self.anchor: dict[str, tuple[str, tuple]] = {}
        self.carry: dict[str, dict[str, str]] = {}
        self._direct: set[str] = set()  # parts that reference their master directly, unrenamed
        for master, members in self.parts.items():
            self._find_chains(master, members)
        self.off_route = tuple(fk for fk in self.foreign_keys if self._is_off_route(fk))
        self._off_route = frozenset(self.off_route)
        self.stray = tuple(fk for fk in self.off_route if not self._is_beside_direct(fk))

    @classmethod
    def from_graph(cls, graph: nx.MultiDiGraph, names: Iterable[str] | None = None) -> TraversalSchema:
        """
        Describe the tables of a dependency graph.

        Parameters
        ----------
        graph : networkx.MultiDiGraph
            The connection's dependency graph: one edge per foreign key, parent to
            child, with its ``attr_map``; each node with its ``primary_key`` and
            ``nullable`` attributes.
        names : iterable of str, optional
            The tables to describe; all tables of the graph by default.
        """
        names = set(graph.nodes) if names is None else set(names) & set(graph.nodes)
        tables = []
        for name in names:
            data = graph.nodes[name]
            master = extract_master(name)
            tables.append(
                TableInfo(
                    name,
                    tuple(sorted(data.get("primary_key", ()))),
                    frozenset(data.get("nullable", ())),
                    master if master in names else None,
                )
            )
        fks = [
            ForeignKey(child, parent, tuple(props["attr_map"].items()))
            for parent, child, props in graph.edges(data=True)
            if parent in names and child in names
        ]
        fks.sort(key=lambda fk: (fk.child, fk.parent, fk.attr_map))
        return cls(tables, fks)

    def _find_chains(self, master: str, parts: tuple) -> None:
        """Find the parts that reach ``master`` through required foreign keys, and their anchors."""
        anchors = {master: (master, tuple((a, a) for a in self.tables[master].primary_key))}
        inner = nx.DiGraph()
        inner.add_nodes_from(parts)
        inner.add_edges_from((fk.parent, fk.child) for p in parts for fk in self._fks_of[p] if fk.parent in parts)
        try:
            order = list(nx.lexicographical_topological_sort(inner))
        except nx.NetworkXUnfeasible:  # pragma: no cover - foreign keys form no cycle
            order = list(parts)
        for part in order:
            # a direct reference to the master that keeps the attribute names is the chain when
            # there is one; otherwise a reference that keeps the attribute names
            for fk in sorted(self._fks_of[part], key=lambda fk: (fk.renamed, fk.parent != master)):
                if fk.parent not in anchors or self.is_nullable(fk):
                    continue
                found = anchor_through(fk.parent, fk.attr_map, anchors, self.primary_key)
                if found is not None:
                    anchors[part] = found
                    if fk.parent == master and not fk.renamed:
                        self._direct.add(part)
                    break
        if len(anchors) > 1:
            self.anchor.update(anchors)
            for name, (anchor, pairs) in anchors.items():
                if anchor == master:
                    self.carry[name] = {m: c for c, m in pairs}
            self.group_of.update({name: master for name in anchors})

    # --- facts about tables and foreign keys -------------------------------------

    def fks_of(self, child: str) -> list:
        """The foreign keys of ``child``."""
        return self._fks_of[child]

    def fks_to(self, parent: str) -> list:
        """The foreign keys that reference ``parent``."""
        return self._fks_to[parent]

    def primary_key(self, table: str) -> tuple:
        """The primary key of ``table``."""
        return self.tables[table].primary_key

    def is_nullable(self, fk: ForeignKey) -> bool:
        """True if any attribute of the foreign key can be NULL in the child."""
        return bool(set(fk.attributes) & self.tables[fk.child].nullable)

    def _is_off_route(self, fk: ForeignKey) -> bool:
        """
        True if the foreign key lies inside one group but does not give its child's anchor.

        A singleton master, whose primary key is its hidden ``_singleton``, has one
        entity instance, which every chain of its parts reaches: no foreign key in its
        group is off the route.
        """
        from .declare import SINGLETON_ATTRIBUTE

        group = self.group_of.get(fk.child)
        if group is None or self.group_of.get(fk.parent) != group:
            return False
        if set(self.primary_key(group)) <= {SINGLETON_ATTRIBUTE}:
            return False
        return anchor_through(fk.parent, fk.attr_map, self.anchor, self.primary_key) != self.anchor[fk.child]

    def _is_beside_direct(self, fk: ForeignKey) -> bool:
        """
        True for a foreign key off the route that an older part holds beside a direct reference to its master.

        It references, under its attribute names, a sibling part whose route
        gives a part as the anchor, not the master. DataJoint 2.4 refuses such
        a part at declaration; a traversal reads the foreign key as a step.
        """
        group = self.group_of[fk.child]
        if fk.child not in self._direct or fk.parent == group or fk.renamed:
            return False
        found = anchor_through(fk.parent, fk.attr_map, self.anchor, self.primary_key)
        return found is not None and found[0] != group

    def is_free(self, fk: ForeignKey) -> bool:
        """
        True if the foreign key lies inside one group, on its child's route to the master: it costs no step.

        A foreign key inside a group that is off the child's route, such as an
        older part's reference to a sibling part beside its direct reference to the
        master, is a step like a foreign key to a table outside the group.
        """
        group = self.group_of.get(fk.child)
        return group is not None and self.group_of.get(fk.parent) == group and fk not in self._off_route

    def check_no_stray(self, tables: Iterable[str]) -> None:
        """
        Raise if a group among ``tables`` has a foreign key that links two of its entity instances.

        ``part_integrity="cascade"`` treats each group as one node, which such a
        foreign key would turn into a cycle.
        """
        tables = set(tables)
        for fk in self.stray:
            if fk.child in tables:
                attributes = ", ".join(c if c == p else f"{c} -> {p}" for c, p in fk.attr_map)
                raise DataJointError(
                    f"The part {fk.child} references {fk.parent}, in its own master-part group, "
                    f"by another route to the master than its chain of required foreign keys ({attributes}). "
                    "That foreign key links rows of two entity instances, so "
                    'part_integrity="cascade" cannot keep entity instances whole across it. '
                    "DataJoint 2.4 refuses such a part when it is declared; this one was declared "
                    'earlier. Use part_integrity="enforce" or "ignore", which follow foreign keys '
                    "alone, or declare the part again without that foreign key."
                )

    def members(self, master: str) -> tuple:
        """The master and the parts in its group, master first."""
        return (master,) + tuple(p for p in self.parts.get(master, ()) if self.group_of.get(p) == master)

    def whole_group(self, table: str) -> tuple:
        """
        The table's master-part group by name: the master and every table named as its part.

        A table that is neither a master nor a part is a group of its own.
        """
        master = self.tables[table].master if table in self.tables else None
        master = master or table
        return (master,) + self.parts.get(master, ())

    def whole_groups(self, tables: Iterable[str]) -> set:
        """``tables`` with the whole group of each."""
        result: set = set()
        for t in tables:
            result.update(self.whole_group(t) if t in self.tables else (t,))
        return result

    def quotient_node(self, table: str) -> str:
        """The node of the graph of groups that holds ``table``: its master, or the table."""
        return self.group_of.get(table, table)

    def quotient(self, tables: Iterable[str] | None = None) -> nx.DiGraph:
        """The graph of groups among ``tables``: each master merged with the parts in its group."""
        tables = set(self.tables) if tables is None else set(tables)
        q = nx.DiGraph()
        q.add_nodes_from({self.quotient_node(t) for t in tables})
        for fk in self.foreign_keys:
            if fk.child in tables and fk.parent in tables:
                u, v = self.quotient_node(fk.parent), self.quotient_node(fk.child)
                if u != v:
                    q.add_edge(u, v)
        return q

    def _sort(self, graph: nx.DiGraph) -> list:
        try:
            return list(nx.lexicographical_topological_sort(graph, key=self._position.get))
        except nx.NetworkXUnfeasible:
            cycle = " -> ".join(u for u, _ in nx.find_cycle(graph))
            raise DataJointError(
                f"Cannot traverse tables whose master-part groups depend on each other in a cycle: {cycle}. "
                "Each group is named by its master."
            ) from None

    def table_graph(self, tables: Iterable[str]) -> nx.DiGraph:
        """The foreign-key graph among ``tables``, parent to child."""
        tables = set(tables)
        graph = nx.DiGraph()
        graph.add_nodes_from(tables)
        graph.add_edges_from((fk.parent, fk.child) for fk in self.foreign_keys if fk.parent in tables and fk.child in tables)
        return graph


# =============================================================================
# Terms
# =============================================================================
# A restriction is True, False, or a term. Terms are immutable; a term that uses
# another table's restriction holds that restriction itself, so it is defined
# once and shared.


@dataclass(frozen=True)
class Cond:
    """
    A condition on the rows of one table, as compiled SQL.

    Parameters
    ----------
    table : str
        The table the condition applies to.
    sql : tuple[str, ...]
        Compiled conditions, combined with AND.
    reads : frozenset[str] or None
        The attributes of the table the condition reads; None when unknown, as for
        a string condition, which is never parsed for them.
    renamable : bool
        True if every identifier in ``sql`` names an attribute of the table, so
        the condition can be applied under renamed attributes. False for a string
        condition and for a condition with a subquery.
    held : bool
        True if the condition lists primary keys read when the diagram was built,
        as for a ``dj.Top`` seed. A delete reads such keys into a key list of its
        own, like any restriction it must not evaluate live.
    """

    table: str
    sql: tuple
    reads: frozenset | None = None
    renamable: bool = False
    held: bool = False


@dataclass(frozen=True)
class Passed:
    """
    Another table's restriction, applied under renamed attributes.

    Parameters
    ----------
    term : object
        The restriction of the source table.
    rename : tuple of (str, str)
        Each attribute of the target table, paired with the source attribute it
        stands for.
    """

    term: object
    rename: tuple


@dataclass(frozen=True)
class InSub:
    """
    ``(target_attrs) IN (SELECT source_attrs FROM source WHERE where)``.

    Parameters
    ----------
    target : str
        The table the term restricts.
    target_attrs : tuple[str, ...]
        Its attributes, matched by position.
    source : str
        The table the subquery reads.
    source_attrs : tuple[str, ...]
        The source's attributes, matched by position.
    where : object
        The source's restriction.
    require_set : tuple[str, ...]
        Source attributes that must also be set (not NULL): a skip from a term
        built across a nullable foreign key keeps this requirement.
    names_rows : bool
        True if every value the subquery returns names an existing row of
        ``target``, which lets a later step up skip ``target``.
    """

    target: str
    target_attrs: tuple
    source: str
    source_attrs: tuple
    where: object
    require_set: tuple = ()
    names_rows: bool = False


@dataclass(frozen=True)
class Keys:
    """
    ``(attrs) IN (...)``: rows whose key is among the keys of a delete's key list.

    A delete replaces a restriction that it must not evaluate live by the keys
    the restriction selects, read into a key list in client memory before
    anything is deleted. The term compiles to a marker naming the list and the
    target columns; the delete replaces the marker with the keys, sent as query
    parameters, when it runs each statement. Keeping the keys on the server
    instead is left for a later release (#1798).

    Parameters
    ----------
    table : str
        The table whose keys are listed.
    marker : str
        The name of the key list, unique to one delete.
    attrs : tuple[str, ...]
        The key attributes, in the order of each listed key.
    """

    table: str
    marker: str
    attrs: tuple


@dataclass(frozen=True)
class Or:
    """Rows for which any term holds."""

    terms: tuple


@dataclass(frozen=True)
class And:
    """Rows for which every term holds."""

    terms: tuple


@dataclass(frozen=True)
class IsNotTrue:
    """Rows for which the term is false or NULL: ``(term) IS NOT TRUE``."""

    term: object


def or_(terms: Iterable) -> object:
    """The OR of ``terms``, simplified: True absorbs, False drops out, nested ORs flatten."""
    flat = []
    for t in terms:
        if t is None or t is False:
            continue
        if t is True:
            return True
        for u in t.terms if isinstance(t, Or) else (t,):
            if u not in flat:
                flat.append(u)
    if not flat:
        return False
    return flat[0] if len(flat) == 1 else Or(tuple(flat))


def and_(terms: Iterable) -> object:
    """The AND of ``terms``, simplified: False absorbs, True drops out, nested ANDs flatten."""
    flat = []
    for t in terms:
        if t is True:
            continue
        if t is False:
            return False
        for u in t.terms if isinstance(t, And) else (t,):
            if u not in flat:
                flat.append(u)
    if not flat:
        return True
    return flat[0] if len(flat) == 1 else And(tuple(flat))


def is_not_true(term) -> object:
    """``(term) IS NOT TRUE``, simplified."""
    if term is True:
        return False
    if term is False:
        return True
    return IsNotTrue(term)


def difference(r1, r2) -> object:
    """``r1 AND (r2) IS NOT TRUE``: the rows of the left operand that the right one does not hold."""
    return and_([r1, is_not_true(r2)])


def reads(term) -> frozenset | None:
    """The attributes a restriction reads, on the table it applies to; None when unknown."""
    if term is True or term is False:
        return frozenset()
    if isinstance(term, Cond):
        return term.reads
    if isinstance(term, Passed):
        inner = reads(term.term)
        if inner is None:
            return None
        return frozenset(t for t, s in term.rename if s in inner)
    if isinstance(term, InSub):
        return frozenset(term.target_attrs)
    if isinstance(term, Keys):
        return frozenset(term.attrs)
    if isinstance(term, IsNotTrue):
        return reads(term.term)
    found: frozenset = frozenset()
    for t in term.terms:
        r = reads(t)
        if r is None:
            return None
        found |= r
    return found


def renamable(term) -> bool:
    """True if the restriction can be applied under renamed attributes."""
    if isinstance(term, Cond):
        return term.renamable
    if isinstance(term, (Or, And)):
        return all(renamable(t) for t in term.terms)
    if isinstance(term, IsNotTrue):
        return renamable(term.term)
    return True


def depth(term) -> int:
    """The number of nested subqueries in a restriction (a passed term adds none)."""
    if isinstance(term, Passed):
        return depth(term.term)
    if isinstance(term, InSub):
        return 1 + depth(term.where)
    if isinstance(term, IsNotTrue):
        return depth(term.term)
    if isinstance(term, (Or, And)):
        return max(depth(t) for t in term.terms)
    return 0


def tables_read(term) -> set:
    """
    The tables a restriction's subqueries read, at any depth; None in the set when unknown.

    A condition that lists keys read when the diagram was built counts as unknown
    too, so that a delete reads those keys into a key list of its own.
    """
    found: set = set()

    def visit(t):
        if isinstance(t, Cond):
            if t.held or any(_has_select(s) for s in t.sql):
                found.add(None)  # a subquery in compiled or raw SQL: its tables are not parsed
        elif isinstance(t, Passed):
            visit(t.term)
        elif isinstance(t, InSub):
            found.add(t.source)
            visit(t.where)
        elif isinstance(t, IsNotTrue):
            visit(t.term)
        elif isinstance(t, (Or, And)):
            for u in t.terms:
                visit(u)

    visit(term)
    return found


_SELECT = re.compile(r"\bselect\b", re.IGNORECASE)


def _has_select(sql) -> bool:
    return isinstance(sql, str) and _SELECT.search(sql) is not None


def substitute(term, replace: Mapping[int, object]):
    """
    A copy of ``term`` with each sub-term whose ``id`` is in ``replace`` swapped for its replacement.

    Used to read a restriction from keys materialized for a delete.
    """
    memo: dict = {}

    def visit(t) -> object:
        result: object
        if id(t) in replace:
            return replace[id(t)]
        if t is True or t is False:
            return t
        if id(t) in memo:
            return memo[id(t)]
        if isinstance(t, (Cond, Keys)):
            result = t
        elif isinstance(t, Passed):
            inner = visit(t.term)
            result = t if inner is t.term else _pass(inner, t.rename)
        elif isinstance(t, InSub):
            where = visit(t.where)
            if where is t.where:
                result = t
            elif where is False:
                result = False
            else:
                result = InSub(t.target, t.target_attrs, t.source, t.source_attrs, where, t.require_set, t.names_rows)
        elif isinstance(t, IsNotTrue):
            result = is_not_true(visit(t.term))
        elif isinstance(t, Or):
            result = or_(visit(u) for u in t.terms)
        else:
            result = and_(visit(u) for u in t.terms)
        memo[id(t)] = result
        return result

    return visit(term)


def _pass(term, rename: tuple):
    """``term`` under ``rename``; a renaming of a renamed term is composed into one."""
    if term is True or term is False:
        return term
    if all(t == s for t, s in rename):
        return term
    if isinstance(term, Passed):
        inner = dict(term.rename)
        composed = tuple((t, inner[s]) for t, s in rename if s in inner)
        return _pass(term.term, composed)
    return Passed(term, tuple(rename))


# =============================================================================
# R1 and R2
# =============================================================================


def cross_down(schema: TraversalSchema, fk: ForeignKey, r) -> object:
    """
    R1 down: the term that the parent's restriction ``r`` gives the child across ``fk``.

    The restriction is passed, renamed through the foreign key, when the foreign
    key is required and ``r`` reads only attributes of the parent's primary key;
    otherwise the child is restricted by a subquery over the parent.
    """
    if r is False:
        return False
    nullable = schema.is_nullable(fk)
    if not nullable:
        if r is True:
            return True
        attrs = reads(r)
        if attrs is not None and attrs <= set(schema.primary_key(fk.parent)) and (not fk.renamed or renamable(r)):
            return _pass(r, fk.attr_map)
    return InSub(
        fk.child,
        fk.attributes,
        fk.parent,
        tuple(p for _, p in fk.attr_map),
        r,
        names_rows=False,
    )


def step_up(schema: TraversalSchema, child: str, pairs: tuple, parent: str, r, nullable: bool) -> object:
    """
    A step up from ``child`` to ``parent``: the parent rows that the child rows ``r`` reference.

    ``pairs`` pairs each attribute of the child with the parent's primary-key
    attribute it references. A term of ``r`` that names rows of ``child`` reads the
    parent's key straight from its own subquery when every attribute in ``pairs``
    lies in the child's primary key; the other terms are read from the child,
    together, in one subquery.
    """
    if r is False:
        return False
    child_attrs = tuple(c for c, _ in pairs)
    parent_attrs = tuple(p for _, p in pairs)
    require = child_attrs if nullable else ()
    if r is True:
        return InSub(parent, parent_attrs, child, child_attrs, True, require, names_rows=True)
    can_skip = set(child_attrs) <= set(schema.primary_key(child))
    terms, rest = [], []
    for t in r.terms if isinstance(r, Or) else (r,):
        if can_skip and isinstance(t, InSub) and t.names_rows and t.target == child:
            position = {a: i for i, a in enumerate(t.target_attrs)}
            if all(c in position for c in child_attrs):
                terms.append(
                    InSub(
                        parent,
                        parent_attrs,
                        t.source,
                        tuple(t.source_attrs[position[c]] for c in child_attrs),
                        t.where,
                        t.require_set,
                        names_rows=True,
                    )
                )
                continue
        rest.append(t)
    if rest:
        terms.append(InSub(parent, parent_attrs, child, child_attrs, or_(rest), require, names_rows=True))
    return or_(terms)


def cross_up(schema: TraversalSchema, fk: ForeignKey, r) -> object:
    """R1 up: the parent rows that the child rows ``r`` reference through ``fk``."""
    return step_up(schema, fk.child, fk.attr_map, fk.parent, r, schema.is_nullable(fk))


def lift(schema: TraversalSchema, part: str, r) -> object:
    """
    R2's lift: the master rows of the part rows ``r``.

    A part whose anchor is another part is lifted to its anchor's rows first,
    and those to the master, one step per anchor.
    """
    anchor, pairs = schema.anchor[part]
    up = step_up(schema, part, pairs, anchor, r, False)
    return up if anchor == schema.group_of[part] else lift(schema, anchor, up)


def reexpand(schema: TraversalSchema, part: str, r) -> object:
    """R2's re-expansion: every row of ``part`` whose master the restriction ``r`` selects."""
    if r is True or r is False:
        return r
    master = schema.group_of[part]
    anchor, pairs = schema.anchor[part]
    if anchor != master:
        # the rows whose anchor row is in the selected entity instances
        within = reexpand(schema, anchor, r)
        return InSub(part, tuple(c for c, _ in pairs), anchor, tuple(a for _, a in pairs), within, names_rows=False)
    carry = schema.carry[part]
    key = schema.primary_key(master)
    rename = tuple((carry[m], m) for m in key)
    attrs = reads(r)
    if attrs is not None and attrs <= set(key) and (all(a == m for a, m in rename) or renamable(r)):
        return _pass(r, rename)
    return InSub(part, tuple(carry[m] for m in key), master, key, r, names_rows=False)


# =============================================================================
# Node sets
# =============================================================================


def node_set(schema: TraversalSchema, seeds: Iterable[str], direction: str, part_integrity: str, max_steps: int | None) -> set:
    """
    The nodes of an expanded diagram: the tables that can hold rows of the expansion.

    Parameters
    ----------
    seeds : iterable of str
        The tables whose restriction is not False in the seed.
    """
    seeds = set(seeds)
    cascade = part_integrity == "cascade"
    if max_steps is None:
        if cascade:
            q = schema.quotient()
            start = {schema.quotient_node(t) for t in seeds}
            reached = set(start)
            for node in start:
                reached |= nx.descendants(q, node) if direction == "down" else nx.ancestors(q, node)
            tables = {t for t in schema.tables if schema.quotient_node(t) in reached}
        else:
            graph = schema.table_graph(schema.tables)
            tables = set(seeds)
            for t in seeds:
                tables |= nx.descendants(graph, t) if direction == "down" else nx.ancestors(graph, t)
        return schema.whole_groups(tables)
    return schema.whole_groups(_distances(schema, seeds, direction, cascade, max_steps))


def _distances(schema: TraversalSchema, seeds: set, direction: str, cascade: bool, bound: int) -> dict:
    """The tables within ``bound`` steps of ``seeds``, with their distance (0-1 breadth-first search)."""
    from collections import deque

    dist = {t: 0 for t in seeds}
    queue = deque(seeds)
    while queue:
        t = queue.popleft()
        moves = []
        if cascade and t in schema.group_of:
            moves += [(m, 0) for m in schema.members(schema.group_of[t])]
        for fk in schema.fks_to(t) if direction == "down" else schema.fks_of(t):
            other = fk.child if direction == "down" else fk.parent
            moves.append((other, 0 if schema.is_free(fk) else 1))
        for other, cost in moves:
            d = dist[t] + cost
            if d <= bound and d < dist.get(other, bound + 1):
                dist[other] = d
                if cost:
                    queue.append(other)
                else:
                    queue.appendleft(other)
    return dist


# =============================================================================
# The planner
# =============================================================================


def plan(
    schema: TraversalSchema,
    seeds: Mapping[str, object],
    direction: str,
    part_integrity: str = "cascade",
    max_steps: int | None = None,
    origins: Iterable[str] = (),
) -> dict:
    """
    The restrictions of ``expand(seed, direction)``, one per node.

    Parameters
    ----------
    schema : TraversalSchema
        The schema; its graph of groups must be acyclic.
    seeds : mapping
        The seed term of each seed table: the restriction of a restricted table,
        or the restrictions of a seed diagram's nodes. A table whose restriction
        is False holds no rows and seeds nothing, but stays a node.
    direction : {"down", "up"}
        The direction of travel.
    part_integrity : {"cascade", "enforce", "ignore"}
        With ``"cascade"``, each part reached is lifted to its master and the
        master re-expanded to all its parts. The other modes follow foreign keys
        alone.
    max_steps : int or None
        The largest number of steps from the seed; None for the closure.
    origins : iterable of str, optional
        Tables whose node sets are included even if their restriction is False:
        the table of a restricted-table seed, whose nodes are present also when it
        selects no rows.

    Returns
    -------
    dict[str, object]
        For each node, its restriction.
    """
    seeds = {t: r for t, r in seeds.items() if t in schema.tables}
    active = {t for t, r in seeds.items() if r is not False}
    nodes = node_set(schema, active | (set(origins) & set(schema.tables)), direction, part_integrity, max_steps)
    nodes |= set(seeds)
    cascade = part_integrity == "cascade"
    if cascade:
        schema.check_no_stray(nodes)
    if max_steps is not None and max_steps < _longest_path(schema, active, nodes, direction, cascade):
        restrictions = _bounded_pass(schema, seeds, direction, cascade, nodes, max_steps)
    elif cascade:
        restrictions = _group_pass(schema, seeds, direction, nodes)
    else:
        restrictions = _table_pass(schema, seeds, direction, nodes)
    return {t: restrictions.get(t, False) for t in nodes}


def _incoming(schema, table, direction, restrictions, skip_group=None):
    """R1 terms into ``table`` from its neighbors on the incoming side whose restrictions are known."""
    terms = []
    if direction == "down":
        for fk in schema.fks_of(table):
            if fk.parent in restrictions and not (skip_group and schema.group_of.get(fk.parent) == skip_group):
                terms.append(cross_down(schema, fk, restrictions[fk.parent]))
    else:
        for fk in schema.fks_to(table):
            if fk.child in restrictions and not (skip_group and schema.group_of.get(fk.child) == skip_group):
                terms.append(cross_up(schema, fk, restrictions[fk.child]))
    return terms


def _group_pass(schema, seeds, direction, nodes) -> dict:
    """One pass over the graph of groups (``"cascade"``)."""
    order = schema._sort(schema.quotient(nodes))
    if direction == "up":
        order.reverse()
    restrictions: dict = {}
    for q in order:
        members = schema.members(q) if q in schema.parts else (q,)
        if len(members) == 1:
            restrictions[q] = or_([seeds.get(q)] + _incoming(schema, q, direction, restrictions))
            continue
        terms = [seeds.get(q)] + _incoming(schema, q, direction, restrictions, skip_group=q)
        for part in members[1:]:
            part_terms = or_([seeds.get(part)] + _incoming(schema, part, direction, restrictions, skip_group=q))
            terms.append(lift(schema, part, part_terms))
        restrictions[q] = or_(terms)
        for part in members[1:]:
            restrictions[part] = reexpand(schema, part, restrictions[q])
    return restrictions


def _table_pass(schema, seeds, direction, nodes) -> dict:
    """One pass over the foreign-key graph (``"enforce"`` and ``"ignore"``)."""
    order = schema._sort(schema.table_graph(nodes))
    if direction == "up":
        order.reverse()
    restrictions: dict = {}
    for t in order:
        restrictions[t] = or_([seeds.get(t)] + _incoming(schema, t, direction, restrictions))
    return restrictions


def _longest_path(schema, seeds, nodes, direction, cascade) -> int:
    """The largest number of steps any row of the expansion can be from the seed."""
    if cascade:
        graph = schema.quotient(nodes)
        start = {schema.quotient_node(t) for t in seeds}
        weight = {e: 1 for e in graph.edges}
    else:
        graph = schema.table_graph(nodes)
        start = set(seeds)
        weight = {}
        for fk in schema.foreign_keys:
            if (fk.parent, fk.child) in graph.edges:
                cost = 0 if schema.is_free(fk) else 1
                weight[(fk.parent, fk.child)] = max(weight.get((fk.parent, fk.child), 0), cost)
    if direction == "up":
        graph = graph.reverse()
        weight = {(v, u): w for (u, v), w in weight.items()}
    longest: dict = {}
    for n in nx.topological_sort(graph):
        best = 0 if n in start else None
        for p in graph.predecessors(n):
            if longest.get(p) is not None:
                candidate = longest[p] + weight[(p, n)]
                best = candidate if best is None else max(best, candidate)
        longest[n] = best
    return max((v for v in longest.values() if v is not None), default=0)


def _bounded_pass(schema, seeds, direction, cascade, nodes, max_steps) -> dict:
    """A bounded expansion: the restriction of each table after each step, up to ``max_steps``."""
    graph_order = schema._sort(schema.table_graph(nodes))
    if direction == "up":
        graph_order.reverse()
    groups = sorted({schema.group_of[t] for t in nodes if t in schema.group_of})

    def close(raw: dict) -> dict:
        # The foreign keys inside a group cost no step: complete each group.
        result = {}
        if cascade:
            for t in nodes:
                if t not in schema.group_of:
                    result[t] = or_(raw.get(t, ()))
            for master in groups:
                members = schema.members(master)
                terms = list(raw.get(master, ()))
                for part in members[1:]:
                    terms.append(lift(schema, part, or_(raw.get(part, ()))))
                result[master] = or_(terms)
                for part in members[1:]:
                    result[part] = reexpand(schema, part, result[master])
            return result
        for t in nodes:
            result[t] = or_(raw.get(t, ()))
        for t in graph_order:  # free foreign keys, in the direction of travel, as often as they lead
            if t not in schema.group_of:
                continue
            terms = [result[t]]
            if direction == "down":
                terms += [cross_down(schema, fk, result[fk.parent]) for fk in schema.fks_of(t) if schema.is_free(fk)]
            else:
                terms += [cross_up(schema, fk, result[fk.child]) for fk in schema.fks_to(t) if schema.is_free(fk)]
            result[t] = or_(terms)
        return result

    base = {t: [r] for t, r in seeds.items()}
    restrictions = close(base)
    for _ in range(max_steps):
        raw = {t: list(base.get(t, ())) for t in nodes}
        for t in nodes:
            if direction == "down":
                for fk in schema.fks_of(t):
                    if fk.parent in nodes and not schema.is_free(fk):
                        raw[t].append(cross_down(schema, fk, restrictions[fk.parent]))
            else:
                for fk in schema.fks_to(t):
                    if fk.child in nodes and not schema.is_free(fk):
                        raw[t].append(cross_up(schema, fk, restrictions[fk.child]))
        restrictions = close(raw)
    return restrictions


# =============================================================================
# Compilation
# =============================================================================


def compile_term(term, adapter, names: Mapping[str, str] | None = None) -> str:
    """
    Compile a restriction to an SQL condition on the rows of the table it applies to.

    Parameters
    ----------
    term : object
        A restriction other than True and False.
    adapter : DatabaseAdapter
        The connection's adapter, for quoting.
    names : mapping, optional
        For a term passed under renamed attributes: each attribute of the term's
        own table, mapped to the column it stands for in the table it restricts.
    """
    quote = adapter.quote_identifier
    names = dict(names or {})

    def name(a):
        return quote(names.get(a, a))

    if term is True:
        return "TRUE"
    if term is False:
        return "FALSE"
    if isinstance(term, Cond):
        sql = " AND ".join(f"({s})" for s in term.sql)
        if names and any(k != v for k, v in names.items()):
            sql = _rename_identifiers(sql, names, adapter)
        return sql
    if isinstance(term, Passed):
        inner = {s: names.get(t, t) for t, s in term.rename}
        return compile_term(term.term, adapter, inner)
    if isinstance(term, InSub):
        where = [] if term.where is True else [compile_term(term.where, adapter)]
        where += [f"{quote(a)} IS NOT NULL" for a in term.require_set]
        clause = f" WHERE {' AND '.join(f'({w})' for w in where)}" if where else ""
        targets = ", ".join(name(a) for a in term.target_attrs)
        sources = ", ".join(quote(a) for a in term.source_attrs)
        return f"({targets}) IN (SELECT {sources} FROM {term.source}{clause})"
    if isinstance(term, Keys):
        # a marker that the delete replaces with the listed keys, as query parameters
        targets = ", ".join(name(a) for a in term.attrs)
        return f"/*{term.marker}*/({targets})"
    if isinstance(term, IsNotTrue):
        return f"({compile_term(term.term, adapter, names)}) IS NOT TRUE"
    joiner = " OR " if isinstance(term, Or) else " AND "
    return joiner.join(f"({compile_term(t, adapter, names)})" for t in term.terms)


def _rename_identifiers(sql: str, names: Mapping[str, str], adapter) -> str:
    """Rename the quoted identifiers in a condition compiled from structured parts (dicts, keys)."""
    from .condition import _QUOTED_TEXT

    backend = adapter.backend
    pattern = _QUOTED_TEXT.get(backend, _QUOTED_TEXT["mysql"])
    quote_char = "`" if backend == "mysql" else '"'

    def replace(match):
        identifier = match.group("identifier")
        if identifier is None:
            return match.group(0)
        inner = identifier[1:-1].replace(quote_char * 2, quote_char)
        return adapter.quote_identifier(names.get(inner, inner))

    return pattern.sub(replace, sql)
