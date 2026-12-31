"""
Diagram for DataJoint schemas.

This module provides the Diagram class: a set of tables from the dependency
graph, each holding a set of rows. Diagrams are built from tables, schemas, and
modules, expanded along foreign keys with ``Diagram.expand``, combined table by
table with ``+``, ``*``, and ``-``, and inspected with ``counts()``, indexing,
and iteration. Every diagram on a connection shares the connection's dependency
graph; a diagram holds one mapping from each of its tables to the condition that
selects its rows (see ``datajoint.expand``).

``Diagram.delete()`` deletes the rows of a diagram that is closed downward, such
as a cascade; ``Table.delete()`` is ``self.cascade().delete()``, and
``delete_iter()`` runs the same delete one table at a time (see
``datajoint.delete``). ``Table.drop()`` is a schema operation and builds no
diagram.

Visualization methods (draw, make_dot, make_svg, etc.) require matplotlib and
pygraphviz. All other methods are always available.
"""

from __future__ import annotations

import copy
import functools
import html
import inspect
import io
import itertools
import logging
import numbers
import re
import warnings

import networkx as nx

from .condition import AndList, make_condition, quoted_identifiers, strip_literals
from .dependencies import extract_master, topo_sort
from .errors import DataJointError
from .expand import (
    DIRECTIONS,
    PART_INTEGRITY,
    Cond,
    TraversalSchema,
    and_,
    compile_term,
    difference,
    is_not_true,
    lift,
    or_,
    plan,
    reads,
    reexpand,
    _incoming,
    tables_read,
)
from .expression import QueryExpression
from .table import Table, lookup_class_name
from .user_tables import Compute, Entry, Ingest, Lookup, Part, _get_tier

try:
    from matplotlib import pyplot as plt

    plot_active = True
except ImportError:
    plot_active = False

try:
    from networkx.drawing.nx_pydot import pydot_layout

    diagram_active = True
except ImportError:
    diagram_active = False


logger = logging.getLogger(__name__.split(".")[0])


# Structural node attributes per tier — shape, sizing, and whether the box has
# rounded corners. These are theme-independent; only the colors change with the
# theme. `_scale` matches the historical 1.2 scaling factor for fonts and boxes.
_scale = 1.2
_TIER_STRUCTURE = {
    None: dict(shape="circle", fontsize=round(_scale * 8), size=0.4 * _scale, fixed=False, rounded=False),
    Entry: dict(shape="box", fontsize=round(_scale * 10), size=0.4 * _scale, fixed=False, rounded=True),
    Lookup: dict(shape="box", fontsize=round(_scale * 10), size=0.4 * _scale, fixed=False, rounded=True),
    Compute: dict(shape="ellipse", fontsize=round(_scale * 10), size=0.4 * _scale, fixed=False, rounded=False),
    Ingest: dict(shape="ellipse", fontsize=round(_scale * 10), size=0.4 * _scale, fixed=False, rounded=False),
    # A part inherits its master's tier and so has no tier-shape of its own;
    # historically it was drawn boxless. It nonetheless gets a neutral subtle box
    # (not a tier shape) so that on the platform each part is a clickable target
    # that opens the table. Keep the box for that reason.
    Part: dict(shape="box", fontsize=round(_scale * 8), size=0.1 * _scale, fixed=False, rounded=True),
    "collapsed": dict(shape="box3d", fontsize=round(_scale * 10), size=0.5 * _scale, fixed=False, rounded=False),
}

# Color themes (#1532). Each tier gets a (fill, stroke, text) triple. Edge colors
# share a single alpha so a renamed (amber) edge sits at the same visual density
# as ordinary edges, differing only in hue.
_DIAGRAM_THEMES = {
    "light": dict(
        bg=None,
        palette={
            None: ("#FFFDE7", "#C9BC5B", "#6B6420"),
            Entry: ("#E8F0E9", "#3E7A52", "#28513A"),
            Lookup: ("#F0F0F1", "#808285", "#5A5C5F"),
            Compute: ("#FFEDE5", "#FF5113", "#B23200"),
            Ingest: ("#E0F4FC", "#00A0DF", "#00537A"),
            # Part text is #55585C rather than Lookup's #5A5C5F only so every
            # light color maps to exactly one role (the adaptive block requires
            # a collision-free mapping); visually identical.
            Part: ("#FFFFFF", "#B9BBBE", "#55585C"),
            "collapsed": ("#EDEEF0", "#808890", "#404040"),
        },
        # Edges and titles are brand navy. The schema-cluster frame is #171D3A —
        # one step off navy for the same collision-free reason (edge and frame
        # are both strokes and need distinct dark counterparts).
        edge="#171C39",
        edge_renamed="#C77D3A",
        edge_alpha="9E",
        schema_cluster=("#171D3A", "#171C39"),
        entity_fill="#F3F5F8",
    ),
    "dark": dict(
        bg="#161A21",
        palette={
            None: ("#3A3620", "#C9BC5B", "#EBE3A0"),
            Entry: ("#16281F", "#6BBF94", "#BCE6CF"),
            Lookup: ("#242832", "#9DA0A4", "#C9CFD9"),
            Compute: ("#331B12", "#FF7A47", "#FFC7AE"),
            Ingest: ("#0F2433", "#33B8E8", "#BEE7F9"),
            Part: ("#1E232C", "#8F959D", "#C8CED8"),
            "collapsed": ("#242730", "#8890A0", "#C7CDD6"),
        },
        edge="#AEB6C2",
        edge_renamed="#D68C4A",
        edge_alpha="C0",
        schema_cluster=("#606875", "#8A93A1"),
        entity_fill="#2A313D",
    ),
}


def _adaptive_style_block() -> str:
    """
    Build a ``<style>`` block that adapts a light-rendered diagram SVG to the
    viewer's dark mode via ``@media (prefers-color-scheme: dark)`` (#1532).

    The two palettes are collision-free — every light color maps to exactly one
    role — so a per-color attribute-selector override is unambiguous. Graphviz
    emits lowercase hex, so selectors are lowercased.
    """
    light, dark = _DIAGRAM_THEMES["light"], _DIAGRAM_THEMES["dark"]
    dark_edge_opacity = round(int(dark["edge_alpha"], 16) / 255, 3)
    rules = [
        f"svg {{ background-color: {dark['bg']}; }}",
        f'polygon[fill="white"] {{ fill: {dark["bg"]}; }}',  # graph canvas
    ]

    def fill_rule(light_hex, dark_hex):
        return f'[fill="{light_hex.lower()}"] {{ fill: {dark_hex}; }}'

    def stroke_rule(light_hex, dark_hex, opacity=None):
        extra = f" stroke-opacity: {opacity};" if opacity is not None else ""
        return f'[stroke="{light_hex.lower()}"] {{ stroke: {dark_hex};{extra} }}'

    for tier, (lf, ls, lt) in light["palette"].items():
        df, ds, dt = dark["palette"][tier]
        rules += [fill_rule(lf, df), stroke_rule(ls, ds), fill_rule(lt, dt)]
    # edges (share the theme alpha)
    rules += [
        stroke_rule(light["edge"], dark["edge"], dark_edge_opacity),
        stroke_rule(light["edge_renamed"], dark["edge_renamed"], dark_edge_opacity),
    ]
    # entity cluster fill + (borderless) stroke, and schema cluster border/label
    rules += [
        fill_rule(light["entity_fill"], dark["entity_fill"]),
        stroke_rule(light["entity_fill"], dark["entity_fill"]),
        stroke_rule(light["schema_cluster"][0], dark["schema_cluster"][0]),
        fill_rule(light["schema_cluster"][1], dark["schema_cluster"][1]),
    ]
    body = "\n".join("  " + r for r in rules)
    return "<style>\n@media (prefers-color-scheme: dark) {\n" + body + "\n}\n</style>"


def _escape_backslashes(text: str) -> str:
    """Double the backslashes of ``text``: pydot leaves them as they are when it quotes a value."""
    return text.replace("\\", "\\\\")


def _quote_node(name: str) -> str:
    """Quote a node name for the DOT source."""
    return '"' + _escape_backslashes(name).replace('"', '\\"') + '"'


def _unquote_node(quoted: str) -> str:
    """The node name that :func:`_quote_node` quoted."""
    return re.sub(r"\\(.)", r"\1", quoted[1:-1])


def _has_subquery(condition, backend="mysql"):
    """Whether a compiled restriction condition contains a subquery."""
    if not isinstance(condition, str):
        return False
    text = strip_literals(condition, backend)  # string literals, read with the backend's rules
    text, _ = quoted_identifiers(text, backend)
    return re.search(r"\bselect\b", text, re.IGNORECASE) is not None


def _require_table(arg, operation):
    """
    Raise if ``arg`` is a query expression that is not a table.

    A table, a table class, and a restriction of a table (``Session & cond``,
    ``Session - cond``, ``Session & cond & dj.Top(...)``) name a node of the
    dependency graph. A projection, join, aggregation, union or ``dj.U``
    expression is a query, not a table, and names none. So is a restriction
    applied after ``dj.Top`` (``Session & dj.Top(...) & cond``): the limit must
    be applied first, so the result is a query that selects from the limited
    table.

    Parameters
    ----------
    arg : object
        The argument to check.
    operation : str
        The operation, for the error message, such as ``"dj.Diagram()"``.

    Raises
    ------
    DataJointError
        If ``arg`` is a query expression that is not a table.
    """
    from .expression import U

    if isinstance(arg, U):
        raise DataJointError(
            f"{operation} takes a table or a restriction of one, not a dj.U expression. A dj.U "
            'expression can appear inside the restriction, as in `Session & (dj.U("subject_id") & cond)`.'
        )
    if not isinstance(arg, QueryExpression) or isinstance(arg, Table):
        return
    if len(arg.support) == 1 and isinstance(arg.support[0], Table) and arg.support[0]._top is not None:
        raise DataJointError(
            f"{operation} takes a table or a restriction of one, not a query. A restriction "
            f"applied after dj.Top makes a query that selects from the limited table: "
            f"apply dj.Top after the other restrictions, as in `Table & cond & dj.Top(...)`."
        )
    raise DataJointError(
        f"{operation} takes a table or a restriction of one, not a projection, join, "
        f"aggregation, union or other query. Restrict the table itself: write "
        f"`Session & cond` instead of `Session.proj(...) & cond`, and "
        f"`Session & (Subject & cond)` instead of `(Session * Subject) & cond`."
    )


def _seed_term(table_expr):
    """
    The restriction of a restricted table, as a seed term.

    The engine builds the seed's node from the seed expression's own compiled
    conditions, without rewriting them. A ``dj.Top`` seed is replaced by the
    primary keys it selects, read when the diagram is built.

    The attributes a condition reads are known for structured conditions (dicts,
    restrictions by query expressions, keys). A string condition is not parsed for
    them, so a seed with one reads attributes that are unknown, and is never
    passed to a child unchanged.

    An unhidden table (``T.unhide(...) & cond``) is a restriction of its table: its
    conditions may name the attributes it unhides, which are columns of the table,
    and they are applied as written. The keys of a ``dj.Top`` seed are read with the
    table's declared heading. A condition on a hidden attribute is not passed to a
    child, which has its own column of that name; the child is restricted by the
    selected rows.
    """
    from .table import FreeTable

    if isinstance(table_expr, Table):
        table_expr = table_expr._plain()
    name = table_expr.full_table_name
    if table_expr._top is not None:
        keys = table_expr.keys()
        if not keys:
            return False
        sql = make_condition(FreeTable(table_expr.connection, name), keys, set())
        if sql is True or sql is False:
            return sql
        return Cond(name, (sql,), frozenset(table_expr.primary_key), True, held=True)
    items = list(table_expr.restriction)
    if any(c is False for c in items):
        return False
    items = [c for c in items if c is not True]
    if not items:
        return True
    backend = table_expr.connection.adapter.backend
    exact = table_expr._restriction_attributes_exact
    attributes = frozenset(table_expr.restriction_attributes) if exact else None
    subquery = any(_has_subquery(c, backend) for c in items)
    return Cond(name, tuple(str(c) for c in items), attributes, exact and not subquery)


def _traversal_schema(connection) -> TraversalSchema:
    """The schema description of the connection's dependency graph, built once per load."""
    dependencies = connection.dependencies
    cached = getattr(dependencies, "_traversal_schema", None)
    if cached is None:
        cached = TraversalSchema.from_graph(dependencies)
        dependencies._traversal_schema = cached
    return cached


def _schema_of(full_table_name: str, adapter) -> str:
    return adapter.split_full_table_name(full_table_name)[0]


def _load_graph(connection, schema_names=(), direction=None, max_rounds=None) -> None:
    """
    Load the connection's dependency graph, without dropping any schema already loaded.

    Every diagram on a connection shares one graph. Loading adds the activated
    schemas, ``schema_names``, and, with ``direction``, every schema reachable
    from them through foreign keys in that direction ("down" or "up"), or, with
    ``max_rounds``, every schema within that many foreign keys of them: a
    bounded expansion loads only the schemas its steps can reach.
    """
    dependencies = connection.dependencies
    adapter = connection.adapter
    known = set(connection.schemas) | set(schema_names)
    if dependencies._loaded:
        known |= dependencies._loaded_schemas
    if direction is not None and known:
        find = adapter.find_downstream_schemas_sql if direction == "down" else adapter.find_upstream_schemas_sql
        rounds = 0
        while max_rounds is None or rounds < max_rounds:
            rounds += 1
            listed = ", ".join(adapter.quote_string(s) for s in known)
            new = {row[0] for row in connection.query(find(listed))} - known
            if not new:
                break
            known |= new
    if dependencies._loaded and known <= dependencies._loaded_schemas:
        return
    dependencies.load(force=True, schema_names=known)


_EXPAND_FOR_NUMBER = {
    "+": 'dj.Diagram.expand(<diagram>, "down", max_steps={n})',
    "-": 'dj.Diagram.expand(<diagram>, "up", max_steps={n})',
}


def _refuse_number(arg, operation: str) -> None:
    """
    Numbers are never operands of a diagram operator, nor sources of a diagram.

    Parameters
    ----------
    arg : object
        The operand or source.
    operation : str
        An operator (``"+"``, ``"-"``, ``"*"``), or the name of the call that
        received ``arg``, such as ``"dj.Diagram()"``.
    """
    if not isinstance(arg, numbers.Number) or isinstance(arg, QueryExpression):
        return
    if operation not in ("+", "-", "*"):
        raise DataJointError(
            f"{operation} takes a table, a restricted table, a schema, a module, or a diagram, " f"not the number {arg!r}."
        )
    if operation in _EXPAND_FOR_NUMBER and isinstance(arg, numbers.Integral) and not isinstance(arg, bool) and arg >= 0:
        replacement = _EXPAND_FOR_NUMBER[operation].format(n=arg)
        raise DataJointError(f"Diagram {operation} {arg!r} is removed in DataJoint 2.4. Use {replacement}.")
    raise DataJointError(
        f"Diagram {operation} {arg!r} is not defined: a number is never an operand of a diagram "
        "operator. + is the union, * the intersection, and - the difference of two diagrams."
    )


class _ClassOnly:
    """A method that is called on the class only; calling it on an instance raises."""

    def __init__(self, function, message):
        self.function = function
        self.message = message
        functools.update_wrapper(self, function)

    def __get__(self, instance, owner):
        if instance is not None:

            def refuse(*args, **kwargs):
                raise DataJointError(self.message)

            return refuse
        return self.function.__get__(owner, owner)


def _removed(message):
    """A method removed in 2.4: calling it raises with the replacement."""

    def removed(*args, **kwargs):
        raise DataJointError(message)

    return staticmethod(removed)


class _Gone:
    """A method that no longer exists: reading it raises ``AttributeError``, with the replacement."""

    def __init__(self, message):
        self.message = message

    def __set_name__(self, owner, name):
        self.name = name

    def __get__(self, instance, owner):
        raise AttributeError(self.message, name=self.name, obj=owner if instance is None else instance)


_BUILT_BY_CONSTRUCTOR = "it was built by dj.Diagram(), which follows no foreign keys"


def _operand_reasons(kind, left_reason, left_closed, right_reason, right_closed) -> str:
    """Why a ``+`` or ``*`` of two diagrams lacks a closure property: each operand's reason, in order."""
    reasons = []
    if not left_closed:
        reasons.append(f"its left operand is not closed {kind} ({left_reason})")
    if not right_closed:
        reasons.append(f"its right operand is not closed {kind} ({right_reason})")
    return " and ".join(reasons)


def _difference_reason(left, right, kind, other_kind) -> str:
    """Why ``left - right`` is not closed ``kind`` ("downward" or "upward")."""
    left_closed, left_reason = (
        (left._closed_down, left._down_reason) if kind == "downward" else (left._closed_up, left._up_reason)
    )
    right_closed, right_reason = (
        (right._closed_up, right._up_reason) if kind == "downward" else (right._closed_down, right._down_reason)
    )
    reasons = []
    if not left_closed:
        reasons.append(f"its left operand is not closed {kind} ({left_reason})")
    if not right_closed:
        reasons.append(f"its right operand is not closed {other_kind} ({right_reason})")
    return " and ".join(reasons)


class _Enforced:
    """
    An expansion built with ``part_integrity="enforce"``, kept for the check a delete runs again.

    Parameters
    ----------
    direction : str
        "down" or "up".
    restrictions : dict
        The expansion's restriction of each of its nodes.
    seeds : dict
        The restrictions of its seed.
    """

    def __init__(self, direction, restrictions, seeds) -> None:
        self.direction = direction
        self.restrictions = restrictions
        self.seeds = seeds


def _narrow_down(schema, record, narrowed) -> dict:
    """
    The restrictions of a downward expansion with some nodes replaced, and the nodes below them recomputed.

    Parameters
    ----------
    schema : TraversalSchema
        The schema description.
    record : _Enforced
        The expansion: its restriction of each node and its seed.
    narrowed : dict
        The new restriction of some of its nodes.

    Returns
    -------
    dict
        The restriction of each node: the new one for a node in ``narrowed``,
        the one built again from its parents for a node below one, and the
        expansion's own otherwise (the same object).
    """
    r = record.restrictions
    nodes = [t for t in r if t in schema.tables]
    result: dict = {}
    changed: set = set()
    for t in schema._sort(schema.table_graph(nodes)):
        if t in narrowed:
            result[t] = narrowed[t]
            changed.add(t)
        elif any(fk.parent in changed for fk in schema.fks_of(t)):
            result[t] = or_([record.seeds.get(t)] + _incoming(schema, t, "down", result))
            changed.add(t)
        else:
            result[t] = r[t]
    return result


def _where(restriction, adapter) -> str:
    """A WHERE clause for a restriction, empty for one that holds all rows."""
    if restriction is True:
        return ""
    return f" WHERE {compile_term(restriction, adapter)}"


class Diagram:  # noqa: C901
    """
    A set of tables from the dependency graph, each holding a set of rows.

    A diagram is a value. Its nodes are tables of the connection's dependency
    graph, and each node holds the rows its restriction selects. A table that is
    not a node holds no rows. A part is never a node without its master.

    Parameters
    ----------
    source : Table, Schema, module, or Diagram
        A restricted table, such as ``Session & key``, gives a diagram whose node
        ``Session`` holds the rows the restriction selects; a table alone is
        ``Session & True`` and holds all rows. The diagram includes the table's
        whole master-part group, whose other tables hold no rows. A schema or a
        module gives all its tables, each holding all rows. A diagram gives a
        copy. Any other query expression (a projection, a join, an aggregation, a
        union) raises ``DataJointError``.
    context : dict, optional
        Namespace for resolving table class names. If None, uses the caller's
        frame globals and locals.

    Notes
    -----
    Operators combine diagrams table by table:

    - ``d1 + d2``: the nodes of either; each node holds the rows either holds.
    - ``d1 * d2``: the nodes of both; each node holds the rows both hold.
    - ``d1 - d2``: the nodes of ``d1``; each node holds the rows of ``d1`` that
      ``d2`` does not hold. No node is removed.

    In ``d + X`` and ``d - X``, ``X`` is anything the constructor accepts.
    ``dj.Diagram.expand(seed, "down" | "up")`` follows foreign keys from a seed;
    ``remove()`` and ``prune()`` take tables out of a diagram. Only ``delete()``
    and ``delete_iter()`` change data, and only on a diagram that is closed downward.

    Layout direction is controlled via ``dj.config.display.diagram_direction``
    (default ``"TB"``). Use ``dj.config.override()`` to change temporarily::

        with dj.config.override(display__diagram_direction="LR"):
            dj.Diagram(schema).draw()
    """

    def __init__(self, source, context=None) -> None:
        if isinstance(source, Diagram):
            self._copy_from(source)
            return

        if context is None:
            frame = inspect.currentframe().f_back
            context = dict(frame.f_globals, **frame.f_locals)
            del frame
        _refuse_number(source, "dj.Diagram()")
        _require_table(source, "dj.Diagram()")
        if inspect.isclass(source) and issubclass(source, Table):
            source = source()

        try:
            connection = source.connection
        except AttributeError:
            try:
                connection = source.schema.connection
            except AttributeError:
                raise DataJointError("Could not find database connection in %s" % repr(source))

        self._init_empty(connection, context)
        if isinstance(source, Table):
            name = source.full_table_name
            _load_graph(connection, [_schema_of(name, connection.adapter)])
            schema = _traversal_schema(connection)
            group = schema.whole_group(name) if name in schema.tables else (name,)
            for table in group:
                self._restrictions[table] = False
            self._restrictions[name] = _seed_term(source)
            self._seed_table = name
        else:
            try:
                database = source.database
            except AttributeError:
                try:
                    database = source.schema.database
                except AttributeError:
                    raise DataJointError("Cannot plot Diagram for %s" % repr(source))
            _load_graph(connection, [database])
            for node in sorted(connection.dependencies.nodes()):
                if _schema_of(node, connection.adapter) == database:
                    self._restrictions[node] = True
        self._expanded_nodes = set(self._restrictions)

    def _init_empty(self, connection, context) -> None:
        self._connection = connection
        self.context = context
        self._restrictions = {}
        self._expanded_nodes = set()
        self._closed_down = False
        self._closed_up = False
        self._down_reason = _BUILT_BY_CONSTRUCTOR  # why the diagram is not closed downward
        self._up_reason = _BUILT_BY_CONSTRUCTOR  # why it is not closed upward
        self._enforced = []  # the "enforce" expansions in its plan
        self._last_counts = None
        self._seed_table = None  # the table of a diagram built from one restricted table

    def _copy_from(self, source) -> None:
        self._connection = source._connection
        self.context = source.context
        self._restrictions = dict(source._restrictions)
        self._expanded_nodes = set(source._expanded_nodes)
        self._closed_down = source._closed_down
        self._closed_up = source._closed_up
        self._down_reason = source._down_reason
        self._up_reason = source._up_reason
        self._enforced = list(source._enforced)
        self._last_counts = None if source._last_counts is None else dict(source._last_counts)
        self._seed_table = source._seed_table

    def _new(self, context=None) -> "Diagram":
        result = Diagram.__new__(Diagram)
        result._init_empty(self._connection, self.context if context is None else context)
        return result

    @classmethod
    def from_sequence(cls, sequence) -> "Diagram":
        """
        Create combined Diagram from a sequence of sources.

        Parameters
        ----------
        sequence : iterable
            Sequence of table objects, classes, or schemas.

        Returns
        -------
        Diagram
            Union of diagrams: ``Diagram(arg1) + ... + Diagram(argn)``.
        """
        return functools.reduce(lambda x, y: x + y, map(Diagram, sequence))

    # --- what a diagram holds ----------------------------------------------------

    @property
    def tables(self) -> tuple:
        """The tables in the diagram, its nodes, as full table names in topological order."""
        return tuple(self._order())

    def is_closed(self, direction: str) -> bool:
        """
        Whether the diagram is closed downward or upward.

        A diagram closed downward holds, with each row, the rows that reference it,
        so deleting its rows leaves no reference to a deleted row. ``delete()``
        accepts only such diagrams. A diagram closed upward holds, with each row,
        the rows it references, so every foreign key resolves within the diagram.

        The answer follows from how the diagram was built, and no rows are read.
        False means that closure is not guaranteed: the rows may happen to be
        closed. ``delete()`` can still refuse a diagram closed downward for
        another reason, such as ``part_integrity="enforce"`` or ``verify``.

        The answer assumes a schema that follows the declaration rules of 2.4. A part
        declared before 2.4 can have a foreign key to another part of its master that
        these rules refuse; an expansion with ``part_integrity="cascade"`` may then
        leave out a row that this foreign key connects to another master row.

        Parameters
        ----------
        direction : {"down", "up"}
            As in ``Diagram.expand()``.

        Returns
        -------
        bool
            True if the diagram is closed in this direction.

        Examples
        --------
        >>> (Session & key).cascade().is_closed("down")
        True
        >>> (Session & key).trace().is_closed("up")
        True
        >>> (Session & key).cascade().prune().is_closed("down")
        False
        """
        if direction not in DIRECTIONS:
            raise ValueError(f'direction must be "down" or "up", not {direction!r}')
        return self._closed_down if direction == "down" else self._closed_up

    @property
    def _graph(self):
        """The connection's dependency graph, with every node of this diagram loaded."""
        dependencies = self._connection.dependencies
        missing = [t for t in self._restrictions if t not in dependencies]
        if missing:
            _load_graph(self._connection, {_schema_of(t, self._connection.adapter) for t in missing})
        return dependencies

    def _order(self, names=None) -> list:
        names = set(self._restrictions if names is None else names)
        graph = self._graph
        present = [n for n in names if n in graph]
        order = topo_sort(graph.subgraph(present))
        return order + sorted(names - set(present))

    def collapse(self) -> "Diagram":
        """
        Mark all nodes in this diagram as collapsed.

        Collapsed nodes are shown as a single node per schema. When combined
        with other diagrams using ``+``, expanded nodes win: if a node is
        expanded in either operand, it remains expanded in the result.
        Collapsing is a display preference: it never changes the diagram's
        tables, rows, counts, or what a delete or an export of it would include.

        Returns
        -------
        Diagram
            A copy of this diagram with all nodes collapsed.

        Examples
        --------
        >>> # Show schema1 expanded, schema2 collapsed into single nodes
        >>> dj.Diagram(schema1) + dj.Diagram(schema2).collapse()

        >>> # Expand one table from collapsed schema
        >>> dj.Diagram(schema).collapse() + dj.Diagram(SingleTable)
        """
        result = Diagram(self)
        result._expanded_nodes = set()
        return result

    # --- operators -----------------------------------------------------------------

    def _operand(self, arg, operator: str) -> "Diagram":
        _refuse_number(arg, operator)
        if isinstance(arg, Diagram):
            if arg._connection is not self._connection:
                raise DataJointError("Cannot combine diagrams built on different connections.")
            return arg
        return Diagram(arg, context=self.context)

    def __add__(self, arg) -> "Diagram":
        """
        Union: the nodes of either operand; a node of both holds the rows either holds.

        ``d + X``, for a table, a restricted table, a schema, or a module, is
        ``d + dj.Diagram(X)``.
        """
        other = self._operand(arg, "+")
        result = self._new({**self.context, **other.context})
        for table in list(self._restrictions) + [t for t in other._restrictions if t not in self._restrictions]:
            result._restrictions[table] = or_([self._restrictions.get(table, False), other._restrictions.get(table, False)])
        result._expanded_nodes = self._expanded_nodes | other._expanded_nodes
        result._combine_closure(self, other)
        return result

    def _combine_closure(self, left, right) -> None:
        """The closure flags of ``left + right`` and ``left * right``: closed when both operands are."""
        self._closed_down = left._closed_down and right._closed_down
        self._closed_up = left._closed_up and right._closed_up
        self._down_reason = _operand_reasons(
            "downward", left._down_reason, left._closed_down, right._down_reason, right._closed_down
        )
        self._up_reason = _operand_reasons("upward", left._up_reason, left._closed_up, right._up_reason, right._closed_up)
        self._enforced = left._enforced + right._enforced

    def __mul__(self, arg) -> "Diagram":
        """Intersection: the nodes of both operands; each holds the rows both hold."""
        other = self._operand(arg, "*")
        result = self._new({**self.context, **other.context})
        for table, r in self._restrictions.items():
            if table in other._restrictions:
                result._restrictions[table] = and_([r, other._restrictions[table]])
        result._expanded_nodes = (self._expanded_nodes | other._expanded_nodes) & set(result._restrictions)
        result._combine_closure(self, other)
        return result

    def __sub__(self, arg) -> "Diagram":
        """
        Difference: the nodes of the left operand, each holding its rows that the right one does not hold.

        The restriction of each node is ``r1 AND (r2) IS NOT TRUE``, which removes
        rows by membership: a NULL in a column that ``r2`` tests neither keeps nor
        removes a row. ``-`` never removes a node; use ``remove()`` or ``prune()``.
        """
        other = self._operand(arg, "-")
        result = self._new()
        for table, r in self._restrictions.items():
            result._restrictions[table] = difference(r, other._restrictions.get(table, False))
        result._expanded_nodes = set(self._expanded_nodes)
        result._closed_down = self._closed_down and other._closed_up
        result._closed_up = self._closed_up and other._closed_down
        result._down_reason = _difference_reason(self, other, "downward", "upward")
        result._up_reason = _difference_reason(self, other, "upward", "downward")
        result._enforced = self._enforced + other._enforced
        return result

    def remove(self, arg) -> "Diagram":
        """
        Take whole master-part groups out of the diagram.

        Parameters
        ----------
        arg : Table, Schema, module, or Diagram
            A table with no restriction, a schema, a module, or another diagram,
            whatever rows it holds. The whole group (the master and all its parts)
            of each of its tables is removed. A table that is not a node removes
            nothing.

        Returns
        -------
        Diagram
            A new diagram without the removed groups. No data is deleted.

        Raises
        ------
        DataJointError
            If ``arg`` is a table with a restriction: ``remove()`` acts on whole
            tables. To take rows out of a node, use ``d - (Table & cond)``.
        """
        _refuse_number(arg, "Diagram.remove()")
        if isinstance(arg, Diagram):
            names = set(arg._restrictions)
        else:
            if inspect.isclass(arg) and issubclass(arg, Table):
                arg = arg()
            if isinstance(arg, QueryExpression) and (arg.restriction or getattr(arg, "_top", None) is not None):
                if not isinstance(arg, Table):
                    _require_table(arg, "Diagram.remove()")
                raise DataJointError(
                    "Diagram.remove() takes whole tables, not a table with a restriction. "
                    "To take some rows out of a node, use the difference, d - (Table & cond)."
                )
            names = set(self._operand(arg, "remove")._restrictions)
        schema = _traversal_schema(self._connection)
        removed = schema.whole_groups(names) & set(self._restrictions)
        result = Diagram(self)
        result._last_counts = None
        for table in removed:
            del result._restrictions[table]
        result._expanded_nodes &= set(result._restrictions)
        if removed:
            result._closed_down = result._closed_up = False
            result._down_reason = result._up_reason = "it was built by remove(), which takes tables out of the diagram"
        return result

    def prune(self) -> "Diagram":
        """
        Remove every node that holds no rows.

        A master that holds no rows stays when one of its parts holds rows, so
        that a part never appears without its master. Empty parts are removed.
        The rows are counted in one transaction; no data is changed. The result
        is neither closed downward nor closed upward, whatever it removes.

        Returns
        -------
        Diagram
            A new diagram without the empty nodes.
        """
        counts = self.counts()
        result = Diagram(self)
        result._last_counts = None
        keep = {t for t, n in counts.items() if n}
        for table in list(result._restrictions):
            if table in keep:
                continue
            parts = [p for p in result._restrictions if extract_master(p) == table]
            if any(p in keep for p in parts):
                continue
            del result._restrictions[table]
        result._expanded_nodes &= set(result._restrictions)
        result._closed_down = result._closed_up = False
        result._down_reason = result._up_reason = (
            "it was built by prune(), which takes out the tables that hold no rows, and a table empty "
            "now can gain rows before the delete runs"
        )
        return result

    # --- expansion -----------------------------------------------------------------

    def _expand(cls, seed, direction, part_integrity="cascade", max_steps=None) -> "Diagram":
        """
        Expand a seed along foreign keys: ``dj.Diagram.expand(seed, direction)``.

        Parameters
        ----------
        seed : Table or Diagram
            A restricted table (a table alone is ``T & True``), or a diagram whose
            every node's rows are seeds.
        direction : str
            ``"down"``: the seed rows and every row that depends on them (delete,
            impact analysis). ``"up"``: the seed rows and every row they depend on
            (the inputs of ``make()``, lineage).
        part_integrity : str, optional
            ``"cascade"`` (default) keeps entity instances whole: a part row
            reached brings its master row and the master's other part rows.
            ``"enforce"`` follows foreign keys only and raises if the result
            would split an entity instance (down: a part row without its master
            row; up: a master row without all its part rows). ``"ignore"``
            follows foreign keys only and logs a warning when the result splits
            an entity instance.
        max_steps : int, optional
            The largest number of foreign keys from the seed to a row. Foreign
            keys between a master and its parts cost no step. None (default)
            gives the full closure.

        Returns
        -------
        Diagram
            The tables the expansion can reach, each holding its rows in the
            expansion. A downward expansion without ``max_steps`` is closed
            downward; an upward one is closed upward.

        Examples
        --------
        >>> dj.Diagram.expand(Subject & {"subject_id": 1}, "down").counts()
        >>> dj.Diagram.expand(Session & key, "up")[Subject]
        >>> # the rows that depend on the seed and everything those rows depend on
        >>> dj.Diagram.expand(dj.Diagram.expand(seed, "down"), "up")
        """
        if direction == "both":
            raise DataJointError(
                'expand() takes direction "down" or "up". For the rows that depend on the seed '
                "together with everything they depend on, write "
                'dj.Diagram.expand(dj.Diagram.expand(seed, "down"), "up").'
            )
        if direction not in DIRECTIONS:
            raise ValueError(f'direction must be "down" or "up", not {direction!r}')
        if part_integrity not in PART_INTEGRITY:
            raise ValueError(f"part_integrity must be 'cascade', 'enforce', or 'ignore', got {part_integrity!r}")
        if max_steps is not None and (
            isinstance(max_steps, bool) or not isinstance(max_steps, numbers.Integral) or max_steps < 0
        ):
            raise ValueError(f"max_steps must be None or an integer of at least 0, got {max_steps!r}")
        if isinstance(seed, Diagram):
            source = seed
        else:
            _refuse_number(seed, "dj.Diagram.expand()")
            _require_table(seed, "dj.Diagram.expand()")
            frame = inspect.currentframe().f_back
            context = dict(frame.f_globals, **frame.f_locals)
            del frame
            source = Diagram(seed, context=context)
        # A diagram built from one restricted table expands from that table, also when it selects no rows.
        origins = [source._seed_table] if source._seed_table in source._restrictions else []
        connection = source._connection
        adapter = connection.adapter
        seeds = dict(source._restrictions)
        # a step crosses one foreign key, and a master and its parts share a schema
        _load_graph(connection, {_schema_of(t, adapter) for t in seeds}, direction, max_steps)
        schema = _traversal_schema(connection)
        restrictions = plan(schema, seeds, direction, part_integrity, max_steps, origins)
        result = source._new()
        order = topo_sort(connection.dependencies.subgraph([t for t in restrictions if t in connection.dependencies]))
        for table in order + sorted(set(restrictions) - set(order)):
            result._restrictions[table] = restrictions[table]
        result._expanded_nodes = source._expanded_nodes | (set(restrictions) - set(seeds))
        if max_steps is None:
            result._closed_down = direction == "down"
            result._closed_up = direction == "up"
            result._down_reason = result._up_reason = f'it was built by expand(..., "{direction}")'
        else:
            result._down_reason = (
                f"it was built by expand() with max_steps={max_steps}, and a bounded expansion is never "
                "closed downward; the same call without max_steps can be deleted"
            )
            result._up_reason = f"it was built by expand() with max_steps={max_steps}"
        if part_integrity != "cascade":
            result._check_part_integrity(schema, seeds, direction, part_integrity, bounded=max_steps is not None)
        result._enforced = list(source._enforced)
        if part_integrity == "enforce" and max_steps is None:
            result._enforced.append(_Enforced(direction, dict(restrictions), seeds))
        return result

    expand = _ClassOnly(
        classmethod(_expand),
        "expand() is called on the class, with the diagram as its seed: write dj.Diagram.expand(d, direction).",
    )
    del _expand

    def _check_part_integrity(self, schema, seeds, direction, part_integrity, bounded=False) -> None:
        """
        Compare the master rows and part rows of an expansion that follows foreign keys only.

        Down, each part table that is a seed or that the expansion reaches through
        a foreign key from outside its group is compared with its master: a part
        row held without its master row splits an entity instance. Up, each
        master table the expansion holds rows of is compared with each of its
        parts: a master row held without all its part rows splits one. A bounded
        expansion makes both comparisons, on every part table it holds rows of.
        ``"enforce"`` raises on a split; ``"ignore"`` logs a warning.
        """
        r = self._restrictions
        for kind in ("down", "up") if bounded else (direction,):
            for master in sorted({schema.group_of[t] for t in r if t in schema.group_of}):
                for part in schema.members(master)[1:]:
                    count = self._count_split(schema, seeds, kind, bounded, master, part)
                    if count:
                        self._report_split(kind, part_integrity, master, part, count)

    def _count_split(self, schema, seeds, kind, bounded, master, part, restrictions=None) -> int:
        """The number of master rows whose entity instance the expansion splits, for one part table."""
        r = self._restrictions if restrictions is None else restrictions
        if kind == "down":
            reached = r.get(part, False) is not False and (
                bounded
                or seeds.get(part, False) is not False
                or any(fk.parent in r and r[fk.parent] is not False for fk in schema.fks_of(part) if not schema.is_free(fk))
            )
            if not reached or r.get(master, False) is True:
                return 0
            # part rows held whose master row is not held
            split = r[part]
            if r.get(master, False) is not False:
                split = and_([split, is_not_true(reexpand(schema, part, r[master]))])
        else:
            if r.get(master, False) is False or r.get(part, False) is True:
                return 0
            # part rows of the master rows held that are not held themselves
            split = reexpand(schema, part, r[master])
            if r.get(part, False) is not False:
                split = and_([split, is_not_true(r[part])])
        return self._count_masters(schema, part, split, self._count_rows)

    def _count_rows(self, table, restriction) -> int:
        """The number of rows of ``table`` that ``restriction`` selects."""
        where = _where(restriction, self._connection.adapter)
        return self._connection.query(f"SELECT COUNT(*) FROM {table}{where}").fetchone()[0]

    def _count_masters(self, schema, part, split, count) -> int:
        """The number of master rows that the part rows ``split`` reach, counted by ``count(table, restriction)``."""
        if split is False:
            return 0
        return count(schema.group_of[part], lift(schema, part, split))

    @staticmethod
    def _report_split(kind, part_integrity, master, part, count) -> None:
        """Raise (``"enforce"``) or warn (``"ignore"``) about a split entity instance."""
        if kind == "down":
            if part_integrity == "enforce":
                raise DataJointError(
                    f"Attempt to delete part table {part} before its master {master}: "
                    f"{count} master row(s) would be kept while losing part rows. "
                    f"Delete from the master first, or use part_integrity='ignore' or 'cascade'."
                )
            logger.warning(
                f'part_integrity="ignore": the expansion holds rows of the part table {part} '
                f"without their master rows in {master} ({count} master row{'s' if count != 1 else ''})."
            )
            return
        rows = f"{count} row{'s' if count != 1 else ''}"
        if part_integrity == "enforce":
            raise DataJointError(
                f'part_integrity="enforce": the expansion holds rows of the master {master} '
                f"({rows}) without all of their part rows in {part}. "
                f'Use part_integrity="cascade" to include whole entity instances, or "ignore" '
                f"to follow foreign keys only."
            )
        logger.warning(
            f'part_integrity="ignore": the expansion holds rows of the master {master} '
            f"({rows}) without all of their part rows in {part}."
        )

    cascade = _removed(
        'Diagram.cascade() is removed in DataJoint 2.4. Use dj.Diagram.expand(<seed>, "down", ...), '
        "or <table>.cascade(...) on a table or a restricted table. "
        'The default part_integrity is now "cascade" (it was "enforce"): a cascade that reaches '
        'part rows deletes their whole entity instances. Pass part_integrity="enforce" to refuse '
        "such a cascade, as Diagram.cascade() did by default."
    )
    trace = _removed(
        'Diagram.trace() is removed in DataJoint 2.4. Use dj.Diagram.expand(<seed>, "up", ...), '
        "or <table>.trace(...) on a table or a restricted table."
    )
    restrict = _Gone(
        "Diagram.restrict() is removed in DataJoint 2.4. Use dj.Diagram.expand(): for the rows that depend on "
        'several seeds at once, intersect their expansions, as in dj.Diagram.expand(a, "down") * '
        'dj.Diagram.expand(b, "down"); to restrict one node, add or subtract a restricted table.'
    )

    # --- reading -------------------------------------------------------------------

    def _restricted(self, name, table=None):
        """``table`` (a FreeTable by default) restricted to the rows the node ``name`` holds."""
        from .table import FreeTable

        if table is None:
            table = FreeTable(self._connection, name)
        restriction = self._restrictions[name]
        if restriction is True:
            return table
        result = copy.copy(table)
        result._restriction = AndList(table.restriction)
        if restriction is False:
            result._restriction.append(False)
            return result
        result._restriction.append(compile_term(restriction, self._connection.adapter))
        attributes = reads(restriction)
        result._restriction_attributes = set(table.restriction_attributes) | set(attributes or ())
        result._restriction_attributes_exact = table._restriction_attributes_exact and attributes is not None
        return result

    # --- delete --------------------------------------------------------------------

    def delete(self, transaction: bool = True, prompt: bool | None = None, verify=False) -> dict:
        """
        Delete the rows the diagram holds, in one transaction.

        Only a diagram that is closed downward can be deleted: a downward
        expansion without ``max_steps``, such as ``(Table & cond).cascade()``, a
        ``+`` or ``*`` of such diagrams, or one less a diagram that is closed
        upward, such as a trace. Its rows are then deleted with no row left that
        references a deleted one.

        Inside the transaction, the delete reads the keys of every restriction
        that it could not evaluate after other tables are deleted from into key
        lists in client memory, runs the check of each
        ``part_integrity="enforce"`` expansion again, and deletes table by
        table, leaves first. A long key list is sent in batches, so the DELETE
        of one table may run as several statements.

        Parameters
        ----------
        transaction : bool, optional
            If True (default), delete in a transaction of its own. With False,
            the delete runs in the caller's transaction, if any, asks nothing,
            and neither commits nor rolls back.
        prompt : bool, optional
            If True, show the number of rows to delete from each table and ask
            before committing, with the transaction open until the answer.
            Default: ``dj.config["safemode"]``.
        verify : bool or dict, optional
            ``True`` compares the number of rows deleted from each table with the
            diagram's last ``counts()``; a ``dict`` gives the expected counts by
            full table name. If any count differs, the delete rolls back and
            raises. Default False: nothing is compared.

        Returns
        -------
        dict[str, int]
            The number of rows deleted from each table, leaves first.

        Raises
        ------
        DataJointError
            If the diagram is not closed downward, if ``verify=True`` and
            ``counts()`` was never called, if an ``"enforce"`` check fails, or if
            the counts differ from ``verify``. Nothing is deleted.

        Examples
        --------
        >>> d = (Session & {"subject_id": 1}).cascade()
        >>> d.counts()  # the preview: rows per table
        >>> d.delete(verify=True, prompt=False)  # rolls back unless the counts still hold
        """
        from .delete import run_delete

        expected = self._delete_arguments(verify, "delete")
        return run_delete(self._connection, lambda: self, transaction, prompt, expected)

    def delete_iter(self, transaction: bool = True, verify=False):
        """
        Delete the rows the diagram holds, one table at a time.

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
        verify : bool or dict, optional
            As for ``delete()``: ``True`` compares the number of rows deleted from
            each table with the diagram's last ``counts()``; a ``dict`` gives the
            expected counts by full table name. If any count differs after the
            last table, the delete rolls back and raises.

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

        Examples
        --------
        >>> d = (Session & {"subject_id": 1}).cascade()
        >>> with d.delete_iter() as deletion:
        ...     for table, rows in deletion:
        ...         print(f"{rows} rows deleted from {table}")
        ...     if input("Keep the result? ") != "yes":
        ...         deletion.cancel()
        """
        from .delete import Deletion

        expected = self._delete_arguments(verify, "delete_iter")
        return Deletion(self._connection, lambda: self, transaction, expected)

    def _delete_arguments(self, verify, method: str) -> dict | None:
        """Check that the diagram can be deleted; the counts that ``verify`` stands for, or None."""
        self._check_deletable()
        if verify is True:
            if self._last_counts is None:
                raise DataJointError(
                    f"{method}(verify=True) compares the rows deleted with the diagram's last counts(), "
                    "but counts() was never called on this diagram. Call counts() first, or pass "
                    "the expected counts as a dict."
                )
            return dict(self._last_counts)
        if isinstance(verify, dict):
            return dict(verify)
        if verify is False or verify is None:
            return None
        raise DataJointError(f"verify takes True, False, or a dict of counts, not {verify!r}.")

    def _check_deletable(self) -> None:
        """Raise unless the diagram is closed downward."""
        if self.is_closed("down"):
            return
        raise DataJointError(
            f"This diagram cannot be deleted: it is not closed downward, because {self._down_reason}. "
            "Deleting it could leave rows that reference deleted rows. Build a diagram to delete with "
            'seed.cascade() or dj.Diagram.expand(seed, "down"), combine such diagrams with + and *, '
            "and subtract from them only diagrams that are closed upward, such as traces. "
            'See "Deleting a diagram" in the Diagram specification.'
        )

    def _delete_steps(self, keys) -> list:
        """
        The DELETE of each node, leaves first: its full table name and its restriction.

        A delete runs leaves first, so a restriction evaluated when its own DELETE
        runs must not read a table deleted from before it. Every restriction that
        reads a table other than a proper ancestor of its node (such as the lift
        of a master from its parts, a seed restricted by a descendant, a subquery
        on the node's own table, or the right operand of a difference), a string
        condition with a subquery, or keys read when the diagram was built, is
        replaced by the primary keys it selects, read into a key list in client
        memory before anything is deleted. The others stay subqueries: the tables
        they read are deleted after their node.

        Each replacement belongs to its own node. A node whose restriction is the
        same term as that of a parent, through a required foreign key that keeps
        the attribute names, and that reads only the parent's primary key, reads
        the parent's keys instead of holding its own: it selects the rows that
        reference those parent rows. No other node's restriction is changed,
        because one term can stand for the rows of several tables.

        Before that, the check of each ``"enforce"`` expansion runs again. For a
        downward one, the master rows it holds are held as keys, each of its
        part rows must have its master among them, and its parts are deleted as
        all part rows of those masters, with the rows that depend on them.

        Call it inside the delete's transaction.

        Parameters
        ----------
        keys : KeyLists
            The key lists of this delete.

        Returns
        -------
        list[tuple[str, object]]
            Each node's full table name and the restriction of its DELETE, as a
            term: True for all rows, or None for a node that holds no rows.
        """
        graph = self._graph
        schema = _traversal_schema(self._connection)
        node_level: dict = {}
        for record in self._enforced:
            self._check_again(record, schema, keys, node_level)
        held: dict = {}  # node -> the key list (or False) its restriction selects
        restrictions = {}
        order = self._order()
        for name in order:
            original = self._restrictions[name]
            r = node_level.get(name, original)
            if r is not True and r is not False:
                ancestors = nx.ancestors(graph, name) if name in graph else set()
                if any(t is None or t not in ancestors for t in tables_read(r)):
                    shared = self._parent_keys(schema, name, r, held) if r is original else None
                    if shared is not None:
                        r = shared
                    else:
                        r = keys.materialize(name, self._primary_key(name, schema), r)
                    if name not in node_level:
                        held[name] = r
            restrictions[name] = r
        return [(name, None if restrictions[name] is False else restrictions[name]) for name in reversed(order)]

    def _parent_keys(self, schema, name, r, held):
        """
        The keys held for a parent whose restriction is ``r`` itself, if they select the same rows of ``name``.

        They do when the foreign key to the parent is required and keeps the
        attribute names, ``r`` reads only the parent's primary key, and the keys
        are on attributes of that primary key: each row of ``name`` then meets
        ``r`` exactly when the parent row it references does. None if no parent
        qualifies.
        """
        if name not in schema.tables:
            return None
        attrs = reads(r)
        if attrs is None:
            return None
        for fk in schema.fks_of(name):
            parent = fk.parent
            if parent not in held or self._restrictions.get(parent) is not r:
                continue
            if fk.renamed or schema.is_nullable(fk):
                continue
            parent_key = set(schema.primary_key(parent))
            keys = held[parent]
            if attrs <= parent_key and (keys is False or set(keys.attrs) <= parent_key):
                return keys
        return None

    def _primary_key(self, name, schema) -> tuple:
        if name in schema.tables:
            return schema.primary_key(name)
        from .table import FreeTable

        return tuple(FreeTable(self._connection, name).primary_key)

    def _check_again(self, record, schema, keys, node_level) -> None:
        """
        Run the check of one ``"enforce"`` expansion again, inside the delete's transaction.

        Down: for each master whose parts the check compares, the master rows the
        expansion holds are held as keys; every part row the expansion holds, of
        each compared part, must have its master among them. Each part of the
        group that the expansion reaches is then deleted as every part row of
        those masters, and the rows that depend on the parts follow them, so a
        part row inserted since the diagram was built is deleted only with its
        master. This applies to each node where the diagram holds exactly the
        expansion's rows; elsewhere the check alone runs. Up: every master row
        the expansion holds must still come with all its part rows.
        """
        r = record.restrictions
        if record.direction == "up":
            for master in sorted({schema.group_of[t] for t in r if t in schema.group_of}):
                for part in schema.members(master)[1:]:
                    count = self._count_split(schema, record.seeds, "up", False, master, part, r)
                    if count:
                        self._report_split("up", "enforce", master, part, count)
            return
        narrowed: dict = {}
        for master in sorted({schema.group_of[t] for t in r if t in schema.group_of}):
            parts = schema.members(master)[1:]
            compared = [p for p in parts if self._compared_down(schema, record, p)]
            if not compared or r.get(master, False) is True:
                continue
            held = r.get(master, False)
            if held is not False:
                held = keys.materialize(master, schema.primary_key(master), held)
            for part in compared:
                # the master rows of the part rows held, less the master keys held, compared in
                # client memory: a restriction to the rows outside a key list would send the whole
                # list in one statement, which PostgreSQL checks row by row against each key
                reached = lift(schema, part, r[part])
                count = keys.count_outside(master, schema.primary_key(master), reached, held)
                if count:
                    self._report_split("down", "enforce", master, part, count)
            for part in parts:
                if r.get(part, False) is not False:
                    narrowed[part] = reexpand(schema, part, held)
        if not narrowed:
            return
        # the diagram is this expansion alone: a node that holds all rows or none can be replaced too
        alone = r.keys() == self._restrictions.keys() and all(self._restrictions[t] is r[t] for t in r)
        for name, term in _narrow_down(schema, record, narrowed).items():
            if term is r[name] or self._restrictions.get(name, False) is not r[name]:
                continue
            if isinstance(r[name], bool) and not alone:
                continue
            node_level[name] = term

    @staticmethod
    def _compared_down(schema, record, part) -> bool:
        """Whether the downward check compares ``part``: the seed, or reached through a foreign key from outside its group."""
        r = record.restrictions
        if r.get(part, False) is False:
            return False
        if record.seeds.get(part, False) is not False:
            return True
        return any(fk.parent in r and r[fk.parent] is not False for fk in schema.fks_of(part) if not schema.is_free(fk))

    def __getitem__(self, key):
        """
        Return table ``key`` restricted to the rows its node holds.

        Parameters
        ----------
        key : type, Table, or str
            A table class or instance gives an instance of that class,
            ``T() & condition``, so its methods and part-table attributes keep
            working. A string, a class name or a full table name, gives the user's
            class when the diagram's context resolves it, and otherwise a
            ``FreeTable``.

        Raises
        ------
        DataJointError
            If the table is not a node of the diagram.
        """
        table = None  # stays None when the diagram's context does not resolve a string to the user's class
        if isinstance(key, type) and issubclass(key, Table):
            table = key()
            full_name = table.full_table_name
        elif isinstance(key, Table):
            full_name = key.full_table_name
            table = copy.copy(key)
            table._restriction = AndList()
            table._restriction_attributes = None
            table._restriction_attributes_exact = True
            table._top = None
        elif isinstance(key, str):
            if "`" in key or '"' in key:
                full_name = key
            else:
                candidates = [
                    n
                    for n in self._restrictions
                    if lookup_class_name(n, self.context) == key or n.lower().rstrip('`"').endswith(key.lower())
                ]
                if not candidates:
                    raise DataJointError(f"Table {key!r} is not in the diagram.")
                exact = [n for n in candidates if lookup_class_name(n, self.context) == key]
                candidates = exact or candidates
                if len(candidates) > 1:
                    raise DataJointError(
                        f"Ambiguous table reference {key!r}: matches {', '.join(candidates)}. Use a full table name."
                    )
                full_name = candidates[0]
            class_name = lookup_class_name(full_name, self.context)
            cls = self._resolve_class(class_name) if class_name else None
            if cls is not None:
                table = cls()
        else:
            raise DataJointError(
                f"Diagram indexing expects a Table class, a Table instance, or a string; got {type(key).__name__}."
            )
        if full_name not in self._restrictions:
            raise DataJointError(f"Table {full_name} is not in the diagram.")
        return self._restricted(full_name, table)

    def counts(self) -> dict:
        """
        Return the number of rows each node holds, without modifying data.

        All nodes are counted in one transaction, which reads one snapshot of the
        database, so the counts agree with each other. Inside a transaction that is
        already open, the counts are read in it. The diagram keeps the result of
        its last ``counts()``.

        Returns
        -------
        dict[str, int]
            Full table name to row count, with one entry for every node.
        """
        connection = self._connection
        own = not connection.in_transaction
        if own:
            if connection.adapter.backend == "postgresql":
                connection.query(connection.adapter.start_transaction_sql("REPEATABLE READ"))
                connection._in_transaction = True
            else:
                connection.start_transaction()
        try:
            result = {}
            for name in self._order():
                result[name] = 0 if self._restrictions[name] is False else len(self._restricted(name))
                logger.info("{table} ({count} tuples)".format(table=name, count=result[name]))
        finally:
            if own:
                connection.cancel_transaction()
        self._last_counts = dict(result)
        return result

    def __iter__(self):
        """Iterate over the nodes in topological order (parents first), each a FreeTable restricted to its rows."""
        for name in self._order():
            yield self._restricted(name)

    def __reversed__(self):
        """Iterate over the nodes in reverse topological order (leaves first)."""
        for name in reversed(self._order()):
            yield self._restricted(name)

    def __contains__(self, table) -> bool:
        if isinstance(table, str):
            return table in self._restrictions
        try:
            return table.full_table_name in self._restrictions
        except AttributeError:
            return False

    def __len__(self) -> int:
        return len(self._restrictions)

    def _node_name(self, full_name: str) -> str:
        """
        The name that a table is drawn under.

        This is its class name when the context has the class, otherwise its
        ``schema.table`` name without quotes, the same on every backend.
        """
        return lookup_class_name(full_name, self.context) or ".".join(
            self._connection.adapter.split_full_table_name(full_name)
        )

    def _make_graph(self) -> nx.MultiDiGraph:
        """
        Build graph object ready for drawing.

        Returns
        -------
        nx.MultiDiGraph
            Graph with nodes relabeled as :meth:`_node_name` names them.
        """
        # Mark tables that introduce a new schema dimension, i.e. that add a
        # primary-key attribute of their own beyond what they inherit through
        # foreign keys. These are drawn with an underlined label. ("Schema
        # dimension" / "axis" is the documented term for such a table.)
        # Only the diagram's nodes that exist in the graph are drawn.
        # Sorted, because the rendered output follows this order: table names
        # are strings, whose hashes are salted per process, so iterating the set
        # would emit nodes, edges and clusters in a different order on every
        # run (#1551).
        source = self._graph
        valid_nodes = sorted(set(self._restrictions).intersection(set(source.nodes())))
        introduces_dimension = {}
        for name in valid_nodes:
            foreign_attributes = set(
                attr for p in source.in_edges(name, data=True) for attr in p[2]["attr_map"] if p[2]["primary"]
            )
            introduces_dimension[name] = (
                "primary_key" in source.nodes[name] and foreign_attributes < source.nodes[name]["primary_key"]
            )
        # Construct the drawing graph and rename nodes to class names. A
        # MultiDiGraph is used so parallel FKs between the same pair of tables
        # (e.g. a renamed FK alongside a direct one) survive to the renderer as
        # distinct edges. It is built here in sorted order rather than with
        # subgraph(): a subgraph view holding fewer than half of the nodes
        # iterates them in set order. to_pydot() writes every node attribute
        # into the dot source with str(), so the primary-key set is stored sorted.
        graph = nx.MultiDiGraph()
        for name in valid_nodes:
            attrs = {k: v for k, v in source.nodes[name].items() if k != "nullable"}
            if "primary_key" in attrs:
                attrs["primary_key"] = sorted(attrs["primary_key"])
            attrs["introduces_dimension"] = introduces_dimension[name]
            graph.add_node(name, **attrs)
        graph.add_edges_from(
            sorted(
                ((u, v, k, d) for u, v, k, d in source.edges(valid_nodes, keys=True, data=True) if v in graph),
                key=lambda edge: (edge[0], edge[1], str(edge[2])),
            )
        )
        nx.set_node_attributes(graph, name="node_type", values={n: _get_tier(n) for n in graph})
        mapping = {node: self._node_name(node) for node in graph.nodes()}
        new_names = list(mapping.values())
        if len(new_names) > len(set(new_names)):
            raise DataJointError("Some classes have identical names. The Diagram cannot be plotted.")
        nx.relabel_nodes(graph, mapping, copy=False)
        return graph

    def _apply_collapse(self, graph: nx.MultiDiGraph) -> tuple[nx.MultiDiGraph, dict[str, str]]:
        """
        Apply collapse logic to the graph.

        Nodes of the diagram not in _expanded_nodes are collapsed into
        single schema nodes.

        Parameters
        ----------
        graph : nx.MultiDiGraph
            The graph from _make_graph().

        Returns
        -------
        tuple[nx.MultiDiGraph, dict[str, str]]
            Modified graph and mapping of collapsed schema labels to their table count.
        """
        # Filter to valid nodes (those that exist in the underlying graph)
        graph_nodes = set(self._graph.nodes())
        valid_nodes = set(self._restrictions).intersection(graph_nodes)
        valid_expanded = self._expanded_nodes.intersection(graph_nodes)

        # If all nodes are expanded, no collapse needed
        if valid_expanded >= valid_nodes:
            return graph, {}

        # Map full_table_names to class_names
        full_to_class = {node: self._node_name(node) for node in valid_nodes}
        class_to_full = {v: k for k, v in full_to_class.items()}

        # Identify expanded class names
        expanded_class_names = {full_to_class.get(node, node) for node in valid_expanded}

        # Identify nodes to collapse (class names)
        nodes_to_collapse = set(graph.nodes()) - expanded_class_names

        if not nodes_to_collapse:
            return graph, {}

        # Group collapsed nodes by schema
        collapsed_by_schema = {}  # schema_name -> list of class_names
        for class_name in sorted(nodes_to_collapse):
            full_name = class_to_full.get(class_name)
            if full_name:
                schema_name, _ = self._connection.adapter.split_full_table_name(full_name)
                if schema_name:
                    if schema_name not in collapsed_by_schema:
                        collapsed_by_schema[schema_name] = []
                    collapsed_by_schema[schema_name].append(class_name)

        if not collapsed_by_schema:
            return graph, {}

        # Determine labels for collapsed schemas
        schema_modules = {}
        for schema_name, class_names in collapsed_by_schema.items():
            schema_modules[schema_name] = set()
            for class_name in class_names:
                cls = self._resolve_class(class_name)
                if cls is not None and hasattr(cls, "__module__"):
                    module_name = cls.__module__.split(".")[-1]
                    schema_modules[schema_name].add(module_name)

        # Collect module names for ALL schemas in the diagram (not just collapsed)
        all_schema_modules = {}  # schema_name -> module_name
        for node in graph.nodes():
            full_name = class_to_full.get(node)
            if full_name:
                db_schema, _ = self._connection.adapter.split_full_table_name(full_name)
                if db_schema:
                    cls = self._resolve_class(node)
                    if cls is not None and hasattr(cls, "__module__"):
                        module_name = cls.__module__.split(".")[-1]
                        all_schema_modules[db_schema] = module_name

        # Check which module names are shared by multiple schemas
        module_to_schemas = {}
        for db_schema, module_name in all_schema_modules.items():
            if module_name not in module_to_schemas:
                module_to_schemas[module_name] = []
            module_to_schemas[module_name].append(db_schema)

        ambiguous_modules = {m for m, schemas in module_to_schemas.items() if len(schemas) > 1}

        # Determine labels for collapsed schemas
        collapsed_labels = {}  # schema_name -> label
        for schema_name, modules in schema_modules.items():
            if len(modules) == 1:
                module_name = next(iter(modules))
                # Use database schema name if module is ambiguous
                if module_name in ambiguous_modules:
                    label = schema_name
                else:
                    label = module_name
            else:
                label = schema_name
            collapsed_labels[schema_name] = label

        # Build counts using final labels
        collapsed_counts = {}  # label -> count of tables
        for schema_name, class_names in collapsed_by_schema.items():
            label = collapsed_labels[schema_name]
            collapsed_counts[label] = len(class_names)

        # Create new graph with collapsed nodes. Keep it a MultiDiGraph so the
        # graph type is uniform with _make_graph()'s output; parallel edges
        # between the same pair of collapsed schema nodes are deduped below.
        new_graph = nx.MultiDiGraph()

        # Map old node names to new names (collapsed nodes -> schema label)
        node_mapping = {}
        for node in graph.nodes():
            full_name = class_to_full.get(node)
            if full_name:
                schema_name, _ = self._connection.adapter.split_full_table_name(full_name)
                if schema_name and node in nodes_to_collapse:
                    node_mapping[node] = collapsed_labels[schema_name]
                else:
                    node_mapping[node] = node
            else:
                node_mapping[node] = node

        # Build reverse mapping: label -> schema_name
        label_to_schema = {label: schema for schema, label in collapsed_labels.items()}

        # Add nodes
        added_collapsed = set()
        for old_node, new_node in node_mapping.items():
            if new_node in collapsed_counts:
                # This is a collapsed schema node
                if new_node not in added_collapsed:
                    schema_name = label_to_schema.get(new_node, new_node)
                    new_graph.add_node(
                        new_node,
                        node_type=None,
                        collapsed=True,
                        table_count=collapsed_counts[new_node],
                        schema_name=schema_name,
                    )
                    added_collapsed.add(new_node)
            else:
                new_graph.add_node(new_node, **graph.nodes[old_node])

        # Add edges (avoiding self-loops). Edges touching a collapsed node are
        # merged to a single edge per node pair (many tables → one box), but
        # parallel foreign keys between two *expanded* tables (e.g. two renamed
        # FKs to the same parent) are preserved as distinct edges by key.
        for src, dest, key, data in graph.edges(keys=True, data=True):
            new_src = node_mapping[src]
            new_dest = node_mapping[dest]
            if new_src == new_dest:
                continue
            src_collapsed = new_src in collapsed_counts
            dest_collapsed = new_dest in collapsed_counts
            if src_collapsed or dest_collapsed:
                # At least one endpoint stands for several tables, so several
                # foreign keys can land on the same node pair; keep one edge.
                if not new_graph.has_edge(new_src, new_dest):
                    if src_collapsed and dest_collapsed:
                        # Both ends are groups: this edge is a *bundle*, standing for
                        # every foreign key between the two sets of tables. It must
                        # not carry any single member's per-FK properties --
                        # cardinality (`multi`), primary-vs-secondary (`primary`) and
                        # renaming (`aliased`) describe one foreign key and say
                        # nothing about a set of them. Inheriting them from whichever
                        # member was visited first made the drawn style depend on
                        # traversal order. Rendering gives every bundle edge the same
                        # appearance instead.
                        #
                        # Note this is about collapsed *nodes*, not schemas: a
                        # collapsed node may stand for any subset of tables (e.g.
                        # `Diagram(schema).collapse() + Diagram(OneTable)`).
                        data = {k: v for k, v in data.items() if k not in ("primary", "multi", "aliased")}
                        data["bundle"] = True
                    # With one end expanded the edge still names a single table, so
                    # its style stays meaningful and is preserved as-is.
                    new_graph.add_edge(new_src, new_dest, **data)
            else:
                # Both endpoints expanded: keep each FK as its own keyed edge.
                new_graph.add_edge(new_src, new_dest, key=key, **data)

        return new_graph, collapsed_counts

    def _resolve_class(self, name: str):
        """
        Safely resolve a table class from a dotted name without eval().

        Parameters
        ----------
        name : str
            Dotted class name like "MyTable" or "Module.MyTable".

        Returns
        -------
        type or None
            The table class if found, otherwise None.
        """
        parts = name.split(".")
        obj = self.context.get(parts[0])
        for part in parts[1:]:
            if obj is None:
                return None
            obj = getattr(obj, part, None)
        if obj is not None and isinstance(obj, type) and issubclass(obj, Table):
            return obj
        return None

    @staticmethod
    def _encapsulate_edge_attributes(graph: nx.MultiDiGraph) -> None:
        """
        Encapsulate edge attr_map in double quotes for pydot compatibility.

        A double quote inside, from a column name such as ``a"b`` or ``a'b`` (whose
        repr is double-quoted), is escaped, so the DOT source stays valid.

        Modifies graph in place.

        See Also
        --------
        https://github.com/pydot/pydot/issues/258#issuecomment-795798099
        """
        for u, v, k, edgedata in graph.edges(keys=True, data=True):
            if "attr_map" in edgedata:
                graph.edges[u, v, k]["attr_map"] = '"{0}"'.format(str(edgedata["attr_map"]).replace('"', '\\"'))

    @staticmethod
    def _encapsulate_node_names(graph: nx.MultiDiGraph) -> None:
        """
        Encapsulate node names in double quotes for pydot compatibility.

        Modifies graph in place.

        See Also
        --------
        https://github.com/datajoint/datajoint-python/pull/1176
        """
        nx.relabel_nodes(
            graph,
            {node: _quote_node(node) for node in graph.nodes()},
            copy=False,
        )

    def make_dot(self, theme=None):
        """
        Generate a pydot graph object.

        Returns
        -------
        pydot.Dot
            The graph object ready for rendering.

        Raises
        ------
        DataJointError
            If pygraphviz/pydot is not installed.

        Notes
        -----
        Layout direction is controlled via ``dj.config.display.diagram_direction``,
        and the typeface of node and schema labels via
        ``dj.config.display.diagram_fontname`` (default ``"Helvetica"``).
        Graphviz sizes nodes with the face it finds on the rendering machine, so
        a face that machine lacks changes the layout.
        Tables are grouped by schema, with the Python module name shown as the
        group label when available.
        """
        if not diagram_active:
            raise DataJointError("Install pygraphviz and pydot libraries to enable diagram visualization.")
        direction = self._connection._config.display.diagram_direction
        fontname = self._connection._config.display.diagram_fontname
        graph = self._make_graph()

        # Apply collapse logic if needed
        graph, collapsed_counts = self._apply_collapse(graph)

        # Build schema mapping: class_name -> schema_name
        # Group by database schema, label with Python module name if 1:1 mapping
        schema_map = {}  # class_name -> schema_name
        schema_modules = {}  # schema_name -> set of module names

        for full_name in sorted(self._restrictions):
            schema_name, _ = self._connection.adapter.split_full_table_name(full_name)
            if schema_name:
                class_name = self._node_name(full_name)
                schema_map[class_name] = schema_name

                # Collect all module names for this schema
                if schema_name not in schema_modules:
                    schema_modules[schema_name] = set()
                cls = self._resolve_class(class_name)
                if cls is not None and hasattr(cls, "__module__"):
                    module_name = cls.__module__.split(".")[-1]
                    schema_modules[schema_name].add(module_name)

        # Determine cluster labels: use module name if 1:1, else database schema name
        cluster_labels = {}  # schema_name -> label
        for schema_name, modules in schema_modules.items():
            if len(modules) == 1:
                cluster_labels[schema_name] = next(iter(modules))
            else:
                cluster_labels[schema_name] = schema_name

        # Disambiguate labels if multiple schemas share the same module name
        # (e.g., all defined in __main__ in a notebook)
        label_counts = {}
        for label in cluster_labels.values():
            label_counts[label] = label_counts.get(label, 0) + 1

        for schema_name, label in cluster_labels.items():
            if label_counts[label] > 1:
                # Multiple schemas share this module name - add schema name
                cluster_labels[schema_name] = f"{label} ({schema_name})"

        # Assign collapsed nodes to their schema so they appear in the cluster
        for node, data in graph.nodes(data=True):
            if data.get("collapsed") and data.get("schema_name"):
                # popped, so that to_pydot() does not write it into the dot source
                schema_map[node] = data.pop("schema_name")

        # Select the color theme (#1532). Structure (shape/size/rounded) is
        # theme-independent; only the fill/stroke/text colors change. `theme`
        # (an explicit argument) overrides the configured default; "auto" is
        # rendered in light colors here and made adaptive at the SVG layer, so
        # it maps to the light palette.
        theme_name = theme or self._connection._config.display.diagram_theme
        theme = _DIAGRAM_THEMES.get(theme_name if theme_name != "auto" else "light", _DIAGRAM_THEMES["light"])
        palette = theme["palette"]

        # Build node_props by merging the structural attributes for each tier
        # with the theme's (fill, stroke, text) colors. Collapsed nodes use the
        # "collapsed" entry.
        node_props = {}
        for node, d in graph.nodes(data=True):
            tier = "collapsed" if d.get("collapsed") else d["node_type"]
            fill, stroke, text = palette[tier]
            node_props[node] = dict(_TIER_STRUCTURE[tier], fill=fill, stroke=stroke, fontcolor=text)

        # A renamed (aliased) FK is drawn as a distinctly-colored edge (there
        # is no longer an intermediate "alias" node); describe the column
        # renames in an edge tooltip (visible on hover in the SVG output).
        for _u, _v, edata in graph.edges(data=True):
            if edata.get("aliased") and isinstance(edata.get("attr_map"), dict):
                renames = "; ".join(
                    "{child} ← {parent}".format(child=child, parent=parent)
                    for child, parent in edata["attr_map"].items()
                    if child != parent
                )
                if renames:
                    # pydot quotes the value but leaves backslashes as they are: double
                    # them, so a column name ending in one does not escape the closing quote
                    edata["tooltip"] = renames.replace("\\", "\\\\")

        self._encapsulate_node_names(graph)
        self._encapsulate_edge_attributes(graph)
        dot = nx.drawing.nx_pydot.to_pydot(graph)
        dot.set_rankdir(direction)
        if theme["bg"]:
            dot.set_bgcolor(theme["bg"])

        # Master↔part grouping (#1532): map each part to its master, and record
        # which parts depend on a sibling part so an intra-group chain can
        # descend rather than share a rank. Nodes may be named either by class
        # ("Master.Part") when a context resolves them, or by raw table name
        # ("schema.master__part") otherwise, so the master is found by trying
        # both suffix conventions against the actual node keys. Everything here
        # is keyed by the unquoted node name (matching the loops below). A
        # collapsed schema is no table, so it is never a master.
        key_by_stripped = {_unquote_node(k): k for k, d in graph.nodes(data=True) if not d.get("collapsed")}

        def _master_of(part_stripped):
            candidates = set()
            if "." in part_stripped:
                candidates.add(part_stripped.rsplit(".", 1)[0])  # class: Master.Part -> Master
            if "__" in part_stripped:
                candidates.add(part_stripped.rsplit("__", 1)[0])  # table: ...master__part -> ...master
            for candidate in candidates:
                if candidate in key_by_stripped:
                    return candidate
            return None

        part_master = {}
        for gname, gdata in graph.nodes(data=True):
            if gdata.get("node_type") is Part:
                part_stripped = _unquote_node(gname)
                master_stripped = _master_of(part_stripped)
                if master_stripped is not None:
                    part_master[part_stripped] = master_stripped
        part_names = set(part_master)
        depends_on_sibling = set()
        for part_stripped, master_stripped in part_master.items():
            for pred in graph.predecessors(key_by_stripped[part_stripped]):
                pred_stripped = _unquote_node(pred)
                if pred_stripped in part_names and part_master.get(pred_stripped) == master_stripped:
                    depends_on_sibling.add(part_stripped)

        for node in dot.get_nodes():
            node.set_shape("circle")
            name = _unquote_node(node.get_name())
            props = node_props.get(name)
            if props is None:
                continue  # unknown node — leave default styling rather than crash
            node.set_fontsize(props["fontsize"])
            node.set_fontcolor(props["fontcolor"])
            node.set_shape(props["shape"])
            node.set_fontname(fontname)
            node.set_fixedsize("shape" if props["fixed"] else False)
            node.set_width(props["size"])
            node.set_height(props["size"])
            node.set_margin("0.11,0.06")  # generous label padding (inches)

            # Handle collapsed nodes specially
            node_data = graph.nodes.get(node.get_name(), {})
            if node_data.get("collapsed"):
                table_count = node_data.get("table_count", 0)
                label = f"({table_count} tables)" if table_count != 1 else "(1 table)"
                node.set_label(label)
                node.set_tooltip(f"Collapsed schema: {table_count} tables")
            else:
                cls = self._resolve_class(name)
                if cls is not None:
                    try:
                        with warnings.catch_warnings():
                            # describe() warns when alter() cannot read its text back;
                            # that does not concern the tooltip
                            warnings.simplefilter("ignore")
                            description = cls().describe(context=self.context).split("\n")
                    except DataJointError as error:
                        # one table that cannot be described must not stop the whole diagram:
                        # its tooltip shows only its name
                        logger.debug("No definition in the tooltip of %s: %s", name, error)
                        description = [name]
                    description = (
                        ("-" * 30 if q.startswith("---") else (q.replace("->", "&#8594;") if "->" in q else q.split(":")[0]))
                        for q in description
                        if not q.startswith("#")
                    )
                    # backslashes doubled, as in the edge tooltip
                    node.set_tooltip("&#13;".join(description).replace("\\", "\\\\"))
                # Strip module prefix from label if it matches the cluster label.
                # A table without a class keeps its whole schema.table name.
                display_name = name
                if cls is not None and name in part_names:
                    # The entity cluster carries master membership, so a part
                    # shows only its own name (`Scan`, not `Acquisition.Scan`).
                    display_name = name.rsplit(".", 1)[-1]
                elif cls is not None:
                    schema_name = schema_map.get(name)
                    if schema_name and "." in name:
                        cluster_label = cluster_labels.get(schema_name)
                        if cluster_label and name.startswith(cluster_label + "."):
                            display_name = name[len(cluster_label) + 1 :]
                if node.get("introduces_dimension") == "True":
                    node.set_label("<<u>" + html.escape(display_name, quote=False) + "</u>>")
                else:
                    node.set_label(_escape_backslashes(display_name))
            node.set_fillcolor(props["fill"])
            node.set_color(props["stroke"])
            node.set_style("rounded,filled" if props.get("rounded") else "filled")

        for edge in dot.get_edges():
            # see https://graphviz.org/doc/info/attrs.html
            # Read this edge's FK properties directly off the (possibly parallel)
            # pydot edge — to_pydot stringifies the edge data, so booleans arrive
            # as "True"/"False". This is parallel-edge-safe: each FK between the
            # same pair of tables is its own pydot edge.
            # A bundle edge is incident to a collapsed node -- one standing for
            # a set of tables -- and represents every foreign key crossing to the
            # other end. Cardinality and primary-vs-secondary are properties of an
            # individual foreign key, so they are not claimed here: every bundle
            # edge is drawn identically, whatever its members are.
            if str(edge.get("bundle")) == "True":
                edge.set_color(theme["edge"] + theme["edge_alpha"])
                edge.set_style("solid")
                edge.set_penwidth(2)
                edge.set_weight(3)
                edge.set_arrowhead("none")
                continue
            primary = str(edge.get("primary")) == "True"
            multi = str(edge.get("multi")) == "True"
            aliased = str(edge.get("aliased")) == "True"
            # Renamed FK → a distinct, desaturated amber consistent with the
            # modernized palette (#1532); others → a translucent slate. Both
            # share the theme's edge alpha so the amber sits at the same visual
            # density as ordinary edges, differing only in hue.
            base = theme["edge_renamed"] if aliased else theme["edge"]
            edge.set_color(base + theme["edge_alpha"])
            edge.set_style("solid" if primary else "dashed")
            # Line weight encodes cardinality, and only cardinality. `multi` is
            # True when the child has primary-key attributes beyond those this
            # foreign key contributes — whether newly declared or inherited from
            # another foreign key — i.e. a one-to-many dependency, drawn thin.
            # When the foreign key constitutes the child's *entire* primary key
            # the dependency is 1:1, drawn thick. Master-part is NOT a weight: a
            # part almost always adds a key attribute, so its edge is thin under
            # this same rule. penwidth is the visible thickness; the layout
            # `weight` hint follows the same predicate so the two never diverge.
            edge.set_penwidth(0.75 if multi else 2)
            edge.set_weight(1 if multi else 3)
            edge.set_arrowhead("none")

        # Group nodes into schema clusters (always on)
        if schema_map:
            import pydot

            # Group nodes by schema
            schemas = {}
            for node in list(dot.get_nodes()):
                name = _unquote_node(node.get_name())
                schema_name = schema_map.get(name)
                if schema_name:
                    if schema_name not in schemas:
                        schemas[schema_name] = []
                    schemas[schema_name].append(node)

            # Create clusters for each schema. Within a schema, a master and its
            # parts are enclosed together in a nested, unlabeled entity cluster
            # (#1532); master and its parts share a rank so horizontal reads as
            # derivation and vertical as containment, except a part that depends
            # on a sibling part, which is left off the rank so the intra-group
            # chain descends.
            for schema_name, nodes in schemas.items():
                label = cluster_labels.get(schema_name, schema_name)
                sc_color, sc_fontcolor = theme["schema_cluster"]
                cluster = pydot.Cluster(
                    label=_escape_backslashes(label),
                    labelloc="t",
                    labeljust="r",  # schema name in the top-right corner of the cluster
                    style="rounded,dashed",
                    color=sc_color,
                    fontcolor=sc_fontcolor,
                    fontname=fontname,  # the node font, not Graphviz's Times default
                )
                # set quoted: pydot leaves some names that need quotes without them
                cluster.set_name(_quote_node(f"cluster_{schema_name}"))
                node_by_name = {_unquote_node(n.get_name()): n for n in nodes}
                # masters in this schema that have at least one part present,
                # in sorted order so the entity clusters are emitted in a fixed
                # order (#1551)
                masters_here = {}
                for pn in sorted(part_names):
                    mn = part_master[pn]
                    if pn in node_by_name and mn in node_by_name:
                        masters_here.setdefault(mn, []).append(pn)

                grouped = set()
                for master_name, parts in masters_here.items():
                    # Subtle rounded shaded background (no dashed frame) — the
                    # entity grouping should read quietly, not compete with the
                    # schema box.
                    entity = pydot.Cluster(
                        label="",
                        style="rounded,filled",
                        fillcolor=theme["entity_fill"],
                        color=theme["entity_fill"],
                    )
                    entity.set_name(_quote_node(f"cluster_entity_{master_name}"))
                    entity.add_node(node_by_name[master_name])
                    grouped.add(master_name)
                    same_rank = [node_by_name[master_name].get_name()]
                    for pn in parts:
                        entity.add_node(node_by_name[pn])
                        grouped.add(pn)
                        if pn not in depends_on_sibling:
                            same_rank.append(node_by_name[pn].get_name())
                    if len(same_rank) > 1:
                        rank = pydot.Subgraph(rank="same")
                        for nm in same_rank:
                            rank.add_node(pydot.Node(nm))
                        entity.add_subgraph(rank)
                    cluster.add_subgraph(entity)

                for name, node in node_by_name.items():
                    if name not in grouped:
                        cluster.add_node(node)
                dot.add_subgraph(cluster)

        return dot

    def svg_string(self) -> str:
        """
        Render the diagram to an SVG string, honoring the color theme.

        For ``theme="auto"`` the diagram is rendered in light colors and a
        ``prefers-color-scheme`` style block is injected so a single image
        adapts to the viewer's light or dark mode. Other themes render directly.
        """
        theme_name = self._connection._config.display.diagram_theme
        if theme_name == "auto":
            svg = self.make_dot(theme="light").create_svg(encoding="utf-8").decode("utf-8")
            # Insert the adaptive style block right after the opening <svg ...>.
            insert_at = svg.find(">", svg.find("<svg")) + 1
            return svg[:insert_at] + "\n" + _adaptive_style_block() + svg[insert_at:]
        return self.make_dot().create_svg(encoding="utf-8").decode("utf-8")

    def make_svg(self):
        from IPython.display import SVG

        return SVG(self.svg_string())

    def make_png(self):
        return io.BytesIO(self.make_dot().create_png(encoding="utf-8"))

    def make_image(self):
        if plot_active:
            return plt.imread(self.make_png())
        else:
            raise DataJointError("pyplot was not imported")

    def make_mermaid(self) -> str:
        """
        Generate Mermaid diagram syntax.

        Produces a flowchart in Mermaid syntax that can be rendered in
        Markdown documentation, GitHub, or https://mermaid.live.

        Returns
        -------
        str
            Mermaid flowchart syntax.

        Notes
        -----
        Layout direction is controlled via ``dj.config.display.diagram_direction``.
        Tables are grouped by schema using Mermaid subgraphs, with the Python
        module name shown as the group label when available. A master and its
        parts are nested in an inner subgraph, mirroring the Graphviz entity
        cluster.

        The notation matches the modernized Graphviz renderer (#1532/#1533):
        the tier palette is shared from ``_DIAGRAM_THEMES["light"]``; edge
        thickness encodes cardinality (thick = 1:1, thin = one-to-many),
        **not** primary-vs-secondary; renamed foreign keys are drawn in the
        theme's amber. Two Graphviz features have no Mermaid equivalent and
        are omitted: the top-right schema-label placement and the underline
        marking a dimension-introducing table. The typeface and dark mode are
        left to the Mermaid host rather than emitted inline, so
        ``display.diagram_fontname`` and ``display.diagram_theme`` do not apply.

        Examples
        --------
        >>> print(dj.Diagram(schema).make_mermaid())
        flowchart TB
            classDef entry fill:#E8F0E9,stroke:#3E7A52,color:#28513A
            ...
            subgraph my_pipeline["my_pipeline"]
                Mouse[Mouse]:::entry
                Session[Session]:::entry
                Neuron([Neuron]):::compute
            end
            Mouse --> Session
            Session --> Neuron
            linkStyle 0 stroke:#171C39,stroke-width:1px
        """
        graph = self._make_graph()
        direction = self._connection._config.display.diagram_direction

        # Apply collapse logic if needed
        graph, collapsed_counts = self._apply_collapse(graph)

        # Build schema mapping for grouping
        schema_map = {}  # class_name -> schema_name
        schema_modules = {}  # schema_name -> set of module names

        for full_name in sorted(self._restrictions):
            schema_name, _ = self._connection.adapter.split_full_table_name(full_name)
            if schema_name:
                class_name = self._node_name(full_name)
                schema_map[class_name] = schema_name

                # Collect all module names for this schema
                if schema_name not in schema_modules:
                    schema_modules[schema_name] = set()
                cls = self._resolve_class(class_name)
                if cls is not None and hasattr(cls, "__module__"):
                    module_name = cls.__module__.split(".")[-1]
                    schema_modules[schema_name].add(module_name)

        # Determine cluster labels: use module name if 1:1, else database schema name
        cluster_labels = {}
        for schema_name, modules in schema_modules.items():
            if len(modules) == 1:
                cluster_labels[schema_name] = next(iter(modules))
            else:
                cluster_labels[schema_name] = schema_name

        lines = [f"flowchart {direction}", ""]

        # Tier styles are shared from the modernized Graphviz light theme so the
        # two renderers speak one palette. Each tuple is (fill, stroke, text).
        theme = _DIAGRAM_THEMES["light"]
        tier_class = {
            Entry: "entry",
            Lookup: "lookup",
            Ingest: "ingest",
            Compute: "compute",
            Part: "part",
            None: "other",
        }
        for tier, cls in tier_class.items():
            fill, stroke, text = theme["palette"][tier]
            lines.append(f"    classDef {cls} fill:{fill},stroke:{stroke},color:{text}")
        cf, cs, ct = theme["palette"]["collapsed"]
        lines.append(f"    classDef collapsed fill:{cf},stroke:{cs},color:{ct}")
        lines.append("")

        # Shape mapping: Entry/Lookup/Part = box, Ingest/Compute = stadium.
        shape_map = {
            Entry: ("[", "]"),
            Lookup: ("[", "]"),
            Part: ("[", "]"),
            Ingest: ("([", "])"),
            Compute: ("([", "])"),
            None: ("((", "))"),
        }

        ids = {}  # (kind, name) -> Mermaid id

        def id_of(kind, name):
            """The Mermaid id of a node, schema or entity: its name in word characters, numbered if that is taken."""
            if (kind, name) not in ids:
                base = re.sub(r"\W", "_", name if kind != "entity" else f"entity_{name}")
                taken = set(ids.values())
                ids[kind, name] = next(
                    i for i in itertools.chain([base], (f"{base}_{n}" for n in itertools.count(2))) if i not in taken
                )
            return ids[kind, name]

        node_data = {n: d for n, d in graph.nodes(data=True)}

        # Identify master-part groups (same convention as the Graphviz entity
        # cluster) so a master and its parts nest in an inner subgraph.
        def _master_of(part):
            for cand in (
                part.rsplit(".", 1)[0] if "." in part else None,
                part.rsplit("__", 1)[0] if "__" in part else None,
            ):
                if cand in node_data and not node_data[cand].get("collapsed"):
                    return cand
            return None

        part_master = {n: m for n, d in node_data.items() if d.get("node_type") is Part and (m := _master_of(n)) is not None}
        parts_of = {}
        for p, m in part_master.items():
            parts_of.setdefault(m, []).append(p)

        def node_line(node, data, indent, label):
            safe_id = id_of("node", node)
            if data.get("collapsed"):
                tc = data.get("table_count", 0)
                txt = f"{tc} tables" if tc != 1 else "1 table"
                return f'{indent}{safe_id}[["({txt})"]]:::collapsed'
            tier = data.get("node_type")
            left, right = shape_map.get(tier, ("[", "]"))
            cls = tier_class.get(tier, "other")
            if self._resolve_class(node) is None:
                display = f'"{node}"'  # the whole schema.table
            elif node in part_master:
                # part shows only its own name (entity subgraph carries the master)
                display = node.rsplit(".", 1)[-1]
            else:
                display = node[len(label) + 1 :] if ("." in node and node.startswith(label + ".")) else node
            return f"{indent}{safe_id}{left}{display}{right}:::{cls}"

        # Group nodes by schema into subgraphs (including collapsed nodes)
        schemas = {}
        for node, data in node_data.items():
            schema_name = data.get("schema_name") if data.get("collapsed") else schema_map.get(node)
            if schema_name:
                schemas.setdefault(schema_name, []).append((node, data))

        for schema_name, nodes in schemas.items():
            label = cluster_labels.get(schema_name, schema_name)
            lines.append(f'    subgraph {id_of("schema", schema_name)}["{label}"]')
            rendered = set()
            # masters in this schema with their parts nested in an entity subgraph
            for node, data in nodes:
                if node in parts_of and node not in rendered:
                    lines.append(f'        subgraph {id_of("entity", node)}[" "]')
                    lines.append(node_line(node, data, "            ", label))
                    rendered.add(node)
                    for p in parts_of[node]:
                        lines.append(node_line(p, node_data.get(p, {}), "            ", label))
                        rendered.add(p)
                    lines.append("        end")
            # standalone nodes (and any part whose master is elsewhere)
            for node, data in nodes:
                if node not in rendered:
                    lines.append(node_line(node, data, "        ", label))
                    rendered.add(node)
            lines.append("    end")

        lines.append("")

        # Edges. Enumerate so each edge's linkStyle keys by appearance order
        # (Mermaid's convention). Parallel FKs are separate edges. Thickness
        # encodes cardinality (thick = 1:1, thin = one-to-many); renamed FKs
        # take the theme's amber. Arrows point parent -> child.
        link_styles = []
        for idx, (src, dest, data) in enumerate(graph.edges(data=True)):
            source, target = id_of("node", src), id_of("node", dest)
            lines.append(f"    {source} --> {target}")
            # Bundle edges (see _apply_collapse) claim no cardinality, so they
            # all render alike.
            if data.get("bundle"):
                color, width = theme["edge"], "2px"
            else:
                color = theme["edge_renamed"] if data.get("aliased") else theme["edge"]
                width = "1px" if data.get("multi") else "2px"
            link_styles.append(f"    linkStyle {idx} stroke:{color},stroke-width:{width}")
        lines.extend(link_styles)

        return "\n".join(lines)

    def _repr_svg_(self):
        return self.make_svg()._repr_svg_()

    def draw(self):
        if plot_active:
            plt.imshow(self.make_image())
            plt.gca().axis("off")
            plt.show()
        else:
            raise DataJointError("pyplot was not imported")

    def save(self, filename: str, format: str | None = None) -> None:
        """
        Save diagram to file.

        Parameters
        ----------
        filename : str
            Output filename.
        format : str, optional
            File format (``'png'``, ``'svg'``, or ``'mermaid'``).
            Inferred from extension if None.

        Raises
        ------
        DataJointError
            If format is unsupported.

        Notes
        -----
        Layout direction is controlled via ``dj.config.display.diagram_direction``.
        Tables are grouped by schema, with the Python module name shown as the
        group label when available.
        """
        if format is None:
            if filename.lower().endswith(".png"):
                format = "png"
            elif filename.lower().endswith(".svg"):
                format = "svg"
            elif filename.lower().endswith((".mmd", ".mermaid")):
                format = "mermaid"
        if format is None:
            raise DataJointError("Could not infer format from filename. Specify format explicitly.")
        if format.lower() == "png":
            with open(filename, "wb") as f:
                f.write(self.make_png().getbuffer().tobytes())
        elif format.lower() == "svg":
            with open(filename, "w", encoding="utf-8") as f:
                f.write(self.make_svg().data)
        elif format.lower() == "mermaid":
            with open(filename, "w", encoding="utf-8") as f:
                f.write(self.make_mermaid())
        else:
            raise DataJointError("Unsupported file format")

    @staticmethod
    def _layout(graph, **kwargs):
        return pydot_layout(graph, prog="dot", **kwargs)
