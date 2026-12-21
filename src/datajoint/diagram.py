"""
Diagram for DataJoint schemas.

This module provides the Diagram class for constructing derived views of the
dependency graph. Diagram supports set operators (+, -, *) for selecting subsets
of tables, restriction propagation (cascade, restrict) for selecting subsets of
data, and inspection (counts, prune) for viewing those selections.

Mutation operations (delete, drop) live in Table, which uses Diagram internally
for graph computation.

Visualization methods (draw, make_dot, make_svg, etc.) require matplotlib and
pygraphviz. All other methods are always available.
"""

from __future__ import annotations

import copy
import functools
import inspect
import io
import logging
import re
import warnings

import networkx as nx

from .condition import AndList, quoted_identifiers, strip_literals
from .dependencies import extract_master, topo_sort
from .errors import DataJointError
from .expression import QueryExpression
from .table import Table, lookup_class_name
from .user_tables import Computed, Imported, Lookup, Manual, Part, _get_tier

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
    Manual: dict(shape="box", fontsize=round(_scale * 10), size=0.4 * _scale, fixed=False, rounded=True),
    Lookup: dict(shape="box", fontsize=round(_scale * 10), size=0.4 * _scale, fixed=False, rounded=True),
    Computed: dict(shape="ellipse", fontsize=round(_scale * 10), size=0.4 * _scale, fixed=False, rounded=False),
    Imported: dict(shape="ellipse", fontsize=round(_scale * 10), size=0.4 * _scale, fixed=False, rounded=False),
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
            Manual: ("#E8F0E9", "#3E7A52", "#28513A"),
            Lookup: ("#F0F0F1", "#808285", "#5A5C5F"),
            Computed: ("#FFEDE5", "#FF5113", "#B23200"),
            Imported: ("#E0F4FC", "#00A0DF", "#00537A"),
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
            Manual: ("#16281F", "#6BBF94", "#BCE6CF"),
            Lookup: ("#242832", "#9DA0A4", "#C9CFD9"),
            Computed: ("#331B12", "#FF7A47", "#FFC7AE"),
            Imported: ("#0F2433", "#33B8E8", "#BEE7F9"),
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
    dependency graph. A projection, join, aggregation or union is a query, not a
    table, and names none. So is a restriction applied after ``dj.Top``
    (``Session & dj.Top(...) & cond``): the limit must be applied first, so the
    result is a query that selects from the limited table.

    Parameters
    ----------
    arg : object
        The argument to check.
    operation : str
        The operation, for the error message, such as ``"Diagram.cascade()"``.

    Raises
    ------
    DataJointError
        If ``arg`` is a query expression that is not a table.
    """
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
        f"aggregation or other query; restrict the table instead of projecting it: "
        f"`Table & cond` selects the same rows as `Table.proj() & cond`."
    )


def _seed_restriction(table_expr):
    """
    Return a traversal seed's restriction, the attributes it names, and
    whether those attributes are known exactly.

    The seed is a table or a restriction of one (see ``_require_table``), so
    its attributes are the table's own columns.

    Two kinds of seed are replaced by the primary keys they select:

    - A ``dj.Top`` restriction is an ORDER BY ... LIMIT, not part of the WHERE
      clause. Otherwise the traversal would start from every row that matches
      the seed's other conditions.
    - A restriction by another query, such as ``Subject & (Session & "quality = 0")``,
      compiles to a subquery. The traversal applies the seed's conditions again
      to a fresh copy of the table, which rejects a subquery that names other
      tables' columns. A delete would also remove the rows the subquery reads,
      when they are downstream, before it deletes the seed itself.

    Replacing a seed by its keys reads every selected primary key into Python
    and sends them back as one condition, so a very large seed makes a large
    query; restrict by the keys in batches if that becomes a problem.

    An unhidden table (``T.unhide(...) & cond``) is a restriction of its table:
    its conditions may name the attributes it unhides, which are columns of the
    table, and they are applied as written. Its keys are read with the table's
    declared primary key. The attributes the conditions name are kept, so a
    condition on a hidden attribute is never copied to a child, which has its
    own column of that name; the child is restricted by the selected rows.
    """
    if isinstance(table_expr, Table):
        table_expr = table_expr._plain()
    if table_expr._top is not None or any(
        _has_subquery(c, table_expr.connection.adapter.backend) for c in table_expr.restriction
    ):
        if not table_expr.primary_key:
            # A table without a declared primary key holds at most one row: the
            # seed selects either all of it or none of it.
            return AndList([bool(table_expr)]), set(), True
        return AndList([table_expr.keys()]), set(table_expr.primary_key), True
    # The seed's conditions are compiled SQL, with each % already escaped as %%
    # for the driver. The traversal applies them again through restrict(), which
    # escapes again, so the escape is undone here.
    restriction = AndList(c.replace("%%", "%") if isinstance(c, str) else c for c in table_expr.restriction)
    return restriction, set(table_expr.restriction_attributes), table_expr._restriction_attributes_exact


# Master keys sent back per query when part_integrity="cascade" checks that
# they select their rows: a long OR condition is slow to plan and evaluate.
_KEY_BATCH = 1000


def _reference_edge(graph, parent, child):
    """
    Return ``(key, props)`` of the foreign key from ``parent`` to ``child`` in
    ``graph``, or ``None`` if there is none. Among parallel foreign keys, a
    primary, unrenamed one is preferred, then a primary one. A part belongs to
    its master through a chain of required (not nullable) foreign keys, each in
    its primary key or among its secondary attributes; the dependency graph
    does not record which foreign keys are nullable, so this preference only
    picks one when a part has several foreign keys to the same parent.
    """
    data = graph.get_edge_data(parent, child)
    if not data:
        return None
    key = min(data, key=lambda k: (not data[k].get("primary", False), data[k].get("aliased", False)))
    return key, data[key]


class Diagram(nx.MultiDiGraph):  # noqa: C901
    """
    Schema diagram as a directed acyclic graph (DAG).

    Visualizes tables and foreign key relationships derived from
    ``connection.dependencies``.

    Parameters
    ----------
    source : Table, Schema, or module
        A table object, table class, schema, or module with a schema.
    context : dict, optional
        Namespace for resolving table class names. If None, uses caller's
        frame globals/locals.

    Examples
    --------
    >>> diag = dj.Diagram(schema.MyTable)
    >>> diag.draw()

    Operators:

    - ``diag1 + diag2`` - union of diagrams
    - ``diag1 - diag2`` - difference of diagrams
    - ``diag1 * diag2`` - intersection of diagrams
    - ``diag + n`` - expand n levels of successors (children)
    - ``diag - n`` - expand n levels of predecessors (parents)

    >>> dj.Diagram(schema.Table) + 1 - 1  # immediate ancestors and descendants

    Notes
    -----
    ``diagram + 1 - 1`` may differ from ``diagram - 1 + 1``.
    Only tables in activated schemas are displayed. To include tables in
    downstream schemas that depend on the current schema but haven't been
    explicitly activated::

        conn.dependencies.load_all_downstream()
        dj.Diagram(schema)  # now includes all downstream schemas

    ``Diagram.cascade()`` calls ``load_all_downstream()`` automatically.

    Layout direction is controlled via ``dj.config.display.diagram_direction``
    (default ``"TB"``). Use ``dj.config.override()`` to change temporarily::

        with dj.config.override(display__diagram_direction="LR"):
            dj.Diagram(schema).draw()
    """

    def __init__(self, source, context=None) -> None:
        if isinstance(source, Diagram):
            # copy constructor
            self.nodes_to_show = set(source.nodes_to_show)
            self._expanded_nodes = set(source._expanded_nodes)
            self.context = source.context
            self._connection = source._connection
            # Copy each node's restriction list, not its items: projected
            # restrictions are query expressions bound to a live connection,
            # which cannot be deep-copied.
            self._cascade_restrictions = {k: copy.copy(v) for k, v in source._cascade_restrictions.items()}
            self._restrict_conditions = {k: copy.copy(v) for k, v in source._restrict_conditions.items()}
            self._restriction_attrs = {k: set(v) for k, v in source._restriction_attrs.items()}
            self._inexact_attrs = set(source._inexact_attrs)
            super().__init__(source)
            return

        # get the caller's context
        if context is None:
            frame = inspect.currentframe().f_back
            self.context = dict(frame.f_globals, **frame.f_locals)
            del frame
        else:
            self.context = context

        _require_table(source, "Diagram()")

        # find connection in the source
        try:
            connection = source.connection
        except AttributeError:
            try:
                connection = source.schema.connection
            except AttributeError:
                raise DataJointError("Could not find database connection in %s" % repr(source))

        # initialize graph from dependencies
        connection.dependencies.load()
        super().__init__(connection.dependencies)
        self._connection = connection
        self._cascade_restrictions = {}
        self._restrict_conditions = {}
        self._restriction_attrs = {}
        self._inexact_attrs = set()  # nodes whose restriction may name attributes not in _restriction_attrs

        # Enumerate nodes from all the items in the list
        self.nodes_to_show = set()
        try:
            self.nodes_to_show.add(source.full_table_name)
        except AttributeError:
            try:
                database = source.database
            except AttributeError:
                try:
                    database = source.schema.database
                except AttributeError:
                    raise DataJointError("Cannot plot Diagram for %s" % repr(source))
            for node in self.nodes():
                # Handle both MySQL backticks and PostgreSQL double quotes
                if node.startswith("`%s`" % database) or node.startswith('"%s"' % database):
                    self.nodes_to_show.add(node)
        # All nodes start as expanded
        self._expanded_nodes = set(self.nodes_to_show)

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

    def add_parts(self) -> "Diagram":
        """
        Add part tables of all masters already in the diagram.

        Returns
        -------
        Diagram
            New diagram with part tables included.
        """

        split = self._connection.adapter.split_full_table_name

        def is_part(part, master):
            p_schema, p_table = split(part)
            m_schema, m_table = split(master)
            return m_schema == p_schema and m_table + "__" == p_table[: len(m_table) + 2]

        self = Diagram(self)  # copy
        self.nodes_to_show.update(n for n in self.nodes() if any(is_part(n, m) for m in self.nodes_to_show))
        return self

    def collapse(self) -> "Diagram":
        """
        Mark all nodes in this diagram as collapsed.

        Collapsed nodes are shown as a single node per schema. When combined
        with other diagrams using ``+``, expanded nodes win: if a node is
        expanded in either operand, it remains expanded in the result.

        Returns
        -------
        Diagram
            A copy of this diagram with all nodes collapsed.

        Examples
        --------
        >>> # Show schema1 expanded, schema2 collapsed into single nodes
        >>> dj.Diagram(schema1) + dj.Diagram(schema2).collapse()

        >>> # Collapse all three schemas together
        >>> (dj.Diagram(schema1) + dj.Diagram(schema2) + dj.Diagram(schema3)).collapse()

        >>> # Expand one table from collapsed schema
        >>> dj.Diagram(schema).collapse() + dj.Diagram(SingleTable)
        """
        result = Diagram(self)
        result._expanded_nodes = set()  # All nodes collapsed
        return result

    def __add__(self, arg) -> "Diagram":
        """
        Union or downstream expansion.

        Parameters
        ----------
        arg : Diagram or int
            Another Diagram for union, or positive int for downstream expansion.

        Returns
        -------
        Diagram
            Combined or expanded diagram.
        """
        _require_table(arg, "Diagram + ...")
        result = Diagram(self)  # copy
        try:
            # Merge nodes and edges from the other diagram. Edges are keyed by
            # their FK-attribute tuple, so re-adding an FK shared by both
            # operands (they derive from the same dependency graph) overwrites
            # rather than duplicates — the union is idempotent.
            result.add_nodes_from(arg.nodes(data=True))
            result.add_edges_from(arg.edges(keys=True, data=True))
            result.nodes_to_show.update(arg.nodes_to_show)
            # Merge contexts for class name lookups
            result.context = {**result.context, **arg.context}
            # Expanded wins: union of expanded nodes from both operands
            result._expanded_nodes = self._expanded_nodes | arg._expanded_nodes
        except AttributeError:
            try:
                result.nodes_to_show.add(arg.full_table_name)
                result._expanded_nodes.add(arg.full_table_name)
            except AttributeError:
                for i in range(arg):
                    new = nx.algorithms.boundary.node_boundary(result, result.nodes_to_show)
                    if not new:
                        break
                    result.nodes_to_show.update(new)
                # New nodes from expansion are expanded
                result._expanded_nodes = result._expanded_nodes | result.nodes_to_show
        return result

    def __sub__(self, arg) -> "Diagram":
        """
        Difference or upstream expansion.

        Parameters
        ----------
        arg : Diagram or int
            Another Diagram for difference, or positive int for upstream expansion.

        Returns
        -------
        Diagram
            Reduced or expanded diagram.
        """
        _require_table(arg, "Diagram - ...")
        self = Diagram(self)  # copy
        try:
            self.nodes_to_show.difference_update(arg.nodes_to_show)
        except AttributeError:
            try:
                self.nodes_to_show.remove(arg.full_table_name)
            except AttributeError:
                for i in range(arg):
                    # Reverse a plain MultiDiGraph copy — networkx's reverse()
                    # would otherwise try to instantiate Diagram() (which needs
                    # a `source`). node_boundary only needs topology.
                    graph = nx.MultiDiGraph(self).reverse(copy=True)
                    new = nx.algorithms.boundary.node_boundary(graph, self.nodes_to_show)
                    if not new:
                        break
                    self.nodes_to_show.update(new)
        return self

    def __mul__(self, arg) -> "Diagram":
        """
        Intersection of two diagrams.

        Parameters
        ----------
        arg : Diagram
            Another Diagram.

        Returns
        -------
        Diagram
            Diagram with nodes present in both operands.
        """
        self = Diagram(self)  # copy
        self.nodes_to_show.intersection_update(arg.nodes_to_show)
        return self

    @classmethod
    def cascade(cls, table_expr, part_integrity="enforce"):
        """
        Create a cascade diagram for a table expression.

        Builds a Diagram from the table's dependency graph, includes all
        descendants (across all loaded schemas), and propagates the
        restriction downstream using OR convergence — a child row is
        affected if *any* restricted ancestor taints it.

        Parameters
        ----------
        table_expr : Table
            A table or a restriction of one (e.g., ``Session & 'subject_id=1'``).
            A projection, join or aggregation is not accepted.
        part_integrity : str, optional
            ``"enforce"`` (default), ``"ignore"``, or ``"cascade"``. With
            ``"cascade"``, every master row that owns a reached part row joins
            the cascade, with all of its parts and its descendants; the plan
            is rebuilt until no master gains rows. A master that owns no
            reached part row is not added.

        Returns
        -------
        Diagram
            New Diagram with cascade restrictions applied, trimmed to
            the seed table and its affected descendants.

        Raises
        ------
        DataJointError
            With ``part_integrity="enforce"``, if the cascade reaches a part
            row whose master row it does not also reach. With
            ``part_integrity="cascade"``, if the master rows cannot be selected
            by their key values (for example, floating-point key values or, on
            PostgreSQL, strings containing backslashes).
        DataJointError
            If ``table_expr`` is a query expression that is not a table.

        Examples
        --------
        >>> # Preview cascade impact across all downstream schemas
        >>> dj.Diagram.cascade(Session & 'subject_id=1').counts()

        >>> # Inspect the cascade subgraph
        >>> dj.Diagram.cascade(Session & 'subject_id=1')
        """
        # Validate eagerly (mirrors Table.delete) — a typo like "casade" would
        # otherwise silently degrade to enforce/ignore behavior.
        if part_integrity not in ("enforce", "ignore", "cascade"):
            raise ValueError(f"part_integrity must be 'enforce', 'ignore', or 'cascade', got {part_integrity!r}")
        _require_table(table_expr, "Diagram.cascade()")
        conn = table_expr.connection
        conn.dependencies.load_all_downstream()
        node = table_expr.full_table_name

        result = cls.__new__(cls)
        nx.MultiDiGraph.__init__(result, conn.dependencies)
        result._connection = conn
        result.context = {}
        result._restrict_conditions = {}
        result._master_paths = {}  # cache for _master_path

        seed = (node, *_seed_restriction(table_expr))
        master_seeds = {}
        result._plan_cascade(seed, master_seeds)
        if part_integrity == "cascade":
            # Fixed point: plan again from the seed and the master rows of the
            # reached part rows until no master gains rows. See #1785.
            while result._lift_parts_to_masters(master_seeds):
                result._plan_cascade(seed, master_seeds)

        # Trim graph to cascade subgraph: only restricted tables (the seed,
        # the masters pulled in, and their descendants).
        keep = set(result._cascade_restrictions)
        result.remove_nodes_from(set(result.nodes()) - keep)
        result.nodes_to_show = set(keep)
        result._expanded_nodes = set(keep)

        if part_integrity != "ignore":
            # In "cascade" mode this is a final assertion: a correct plan
            # reaches the master row of every part row it reaches.
            result._enforce_part_integrity(node, part_integrity)
        return result

    def _plan_cascade(self, seed, master_seeds):
        """
        Build the downward cascade from the seed and the extra master rows.

        Parameters
        ----------
        seed : tuple
            ``(node, restriction, restriction_attrs, exact)`` of the seed table.
        master_seeds : dict
            Maps a master table name to ``{key tuple: key dict}`` of master
            rows to add to the cascade. An empty map adds the master with no
            rows.
        """
        from .table import FreeTable

        node, restriction, restriction_attrs, exact = seed
        self._cascade_restrictions = {node: [restriction] if restriction else []}
        self._restriction_attrs = {node: set(restriction_attrs)}
        self._inexact_attrs = set() if exact else {node}
        # Per part: the restrictions it received other than through its own
        # reference to its master, which are the rows to lift. See
        # _unreached_masters.
        self._lift_sources = {}
        if extract_master(node):
            self._lift_sources[node] = [restriction] if restriction else [True]
        # Per master: the condition holding its literal key values.
        self._master_literals = {}
        for master, keys in master_seeds.items():
            if master in self._cascade_restrictions and not self._cascade_restrictions[master]:
                continue  # the unrestricted seed already holds every row
            if keys:
                # Literal key values: the part rows these were lifted from are
                # deleted before the master (leaves first), so a subquery on
                # them would select nothing by the time the master is deleted.
                # The keys stay dicts, compiled once by restrict(), so their
                # string values are escaped exactly once.
                condition = list(keys.values())
                self._restriction_attrs.setdefault(master, set()).update(FreeTable(self._connection, master).primary_key)
            else:
                condition = False  # a part was reached but none of its rows
                self._restriction_attrs.setdefault(master, set())
            self._master_literals[master] = condition
            self._cascade_restrictions.setdefault(master, []).append(condition)
        self._propagate_restrictions({node, *master_seeds}, mode="cascade")

    def _lift_parts_to_masters(self, master_seeds):
        """
        Add to ``master_seeds`` the master rows of reached part rows that the
        current plan does not reach.

        A part that does not reference its master is not lifted. See
        ``_unreached_masters`` for the rows lifted and how they are compared.

        Returns
        -------
        bool
            True if ``master_seeds`` changed, so the cascade must be planned
            again.

        Raises
        ------
        DataJointError
            If the key values of new master rows, read from the database,
            select no row when sent back (for example, floating-point key
            values or, on PostgreSQL, strings containing backslashes). Nothing
            has been deleted.
        """
        from .table import FreeTable

        changed = False
        for part in list(self._cascade_restrictions):
            master = extract_master(part)
            if not master or master not in self.nodes() or self._master_path(part, master) is None:
                continue
            if master not in master_seeds and master not in self._cascade_restrictions:
                master_seeds[master] = {}
                changed = True
            new = self._unreached_masters(part, master)
            if not new:
                continue
            # Check that the key values select their rows when sent back, as
            # the plan will send them. Each key is sent once, in batches that
            # keep the condition small.
            bare = FreeTable(self._connection, master)
            keys = list(new.values())
            found = sum(len(bare & keys[i : i + _KEY_BATCH]) for i in range(0, len(keys), _KEY_BATCH))
            if found != len(keys):
                raise DataJointError(
                    f"part_integrity='cascade' cannot select the rows of {master} that own the "
                    f"reached rows of its part {part}: the key values read from the database "
                    f"match no row when sent back as a restriction (for example, floating-point "
                    f"key values or, on PostgreSQL, strings containing backslashes). "
                    f"Nothing was deleted."
                )
            master_seeds.setdefault(master, {}).update(new)
            changed = True
        return changed

    def _unreached_masters(self, part, master):
        """
        Return ``{key tuple: key dict}`` of the master rows that own reached
        rows of ``part`` but that the current plan does not reach.

        Only the part rows reached through a foreign key other than the
        part's own reference to its master are lifted (``_lift_sources``): a
        row reached through that reference belongs to a master row the plan
        already reaches. The lifted master rows are compared with the plan's
        literal master keys in Python, and with the master's other
        restrictions in the database, so the literal keys are never sent back
        with a lift.
        """
        from .table import FreeTable

        sources = self._lift_sources.get(part)
        restrictions = self._cascade_restrictions.get(master)
        if not sources or (restrictions is not None and not restrictions):
            return {}  # reached only through its own master reference, or every master row is reached
        lifted = self._lift_to_master(FreeTable(self._connection, part).restrict(sources), self._master_path(part, master))
        literal = self._master_literals.get(master)
        others = [r for r in restrictions or [] if r is not literal]
        if others:
            # master rows the plan reaches other than by their key values
            lifted = lifted - FreeTable(self._connection, master).restrict(others).proj()
        primary_key = FreeTable(self._connection, master).primary_key
        seeded = {tuple(key[attr] for attr in primary_key) for key in literal} if literal else set()
        unreached = {}
        for key in lifted.keys():
            key_tuple = tuple(key[attr] for attr in primary_key)
            if key_tuple not in seeded:
                unreached[key_tuple] = key
        return unreached

    def _enforce_part_integrity(self, seed, part_integrity="enforce"):
        """
        Refuse a cascade that reaches a part row without its master row.

        For each part table in the cascade, the reached part rows whose master
        row is not also reached are ``part - master.proj()``, with the master's
        attributes renamed as the part's reference to its master renames them,
        or all reached part rows when the master is not in the cascade. Any
        such row means the delete would keep a master row but remove some of
        its parts.

        A part other than the seed that is reached only through its own
        ``-> master`` reference holds only rows of reached master rows, so it
        is not queried.

        With ``part_integrity="cascade"`` it is a final assertion on the plan,
        made with ``_unreached_masters``: a part that does not reference its
        master is skipped, and a failure is reported as an error in the
        planner.

        Parameters
        ----------
        seed : str
            Full table name of the cascade's seed table.
        part_integrity : str
            ``"enforce"`` or ``"cascade"``.

        Raises
        ------
        DataJointError
            If any reached part row's master row is not reached.
        """
        from .table import FreeTable

        for node in topo_sort(self):
            master = extract_master(node)
            if not master or node not in self.nodes_to_show:
                continue
            if part_integrity == "cascade":
                if self._master_path(node, master) is not None and self._unreached_masters(node, master):
                    raise DataJointError(
                        f"part_integrity='cascade' planned to delete rows of part table {node} while "
                        f"keeping their master rows in {master}. This is an internal planning failure; "
                        f"nothing was deleted. Please report it at "
                        f"https://github.com/datajoint/datajoint-python/issues."
                    )
                continue
            if node != seed and all(
                parent == master and not props.get("aliased", False) for parent, _, props in self.in_edges(node, data=True)
            ):
                continue
            orphans = self._restricted_table(node)
            if master in self.nodes_to_show:
                reached = self._restricted_table(master).proj()
                edge = self._edge_props(master, node)
                if edge is not None:
                    # Match through the part's reference to its master, which
                    # may rename the master's attributes, not by shared names.
                    reached = reached.proj(**{fk: pk for fk, pk in edge["attr_map"].items() if fk != pk})
                orphans = orphans - reached
            if orphans:
                path = self._master_path(node, master)
                if path is not None:
                    # Count master rows through the part's reference to its master.
                    count = len(self._lift_to_master(orphans, path))
                else:
                    count = len(FreeTable(self._connection, master).proj() & orphans)
                raise DataJointError(
                    f"Attempt to delete part table {node} before its master {master}: "
                    f"{count} master row(s) would be kept while losing part rows. "
                    f"Delete from the master first, or use part_integrity='ignore' or 'cascade'."
                )

    @classmethod
    def trace(cls, table_expr):
        """
        Create an upstream-trace diagram for a (restricted) table expression.

        The upstream mirror of :meth:`cascade`. Walks the FK graph upward
        from the seed, propagating the restriction to every ancestor with
        OR convergence — an ancestor entity is included if reachable through
        *any* FK path from the seed.

        Reuses the upward propagation rules
        (``_apply_propagation_rule_upward``) defined alongside the cascade
        engine, applied here in a generalized form (any child → any parent,
        not just Part → Master).

        Parameters
        ----------
        table_expr : Table
            A table or a restriction of one (e.g., ``Spectrum & key``).
            A projection, join or aggregation is not accepted.

        Returns
        -------
        Diagram
            New Diagram restricted to the seed and its ancestors, with
            per-ancestor restrictions accumulated through the FK graph.
            Use ``diagram[T]`` to obtain a pre-restricted
            ``QueryExpression`` for an ancestor, or ``diagram.counts()``
            to preview row counts per ancestor.

        Examples
        --------
        >>> trace = dj.Diagram.trace(Spectrum & {"recording_id": 5})
        >>> trace[Session].fetch1("session_date")
        >>> trace.counts()                # entity counts per ancestor
        >>> trace["schema.Session"]       # FreeTable, when class isn't in scope

        See Also
        --------
        :meth:`cascade` — the downstream mirror.
        """
        _require_table(table_expr, "Diagram.trace()")
        conn = table_expr.connection
        conn.dependencies.load_all_upstream()
        node = table_expr.full_table_name

        result = cls.__new__(cls)
        nx.MultiDiGraph.__init__(result, conn.dependencies)
        result._connection = conn
        result.context = {}
        result._cascade_restrictions = {}  # trace uses cascade-shape storage (OR semantics)
        result._restrict_conditions = {}
        result._restriction_attrs = {}
        result._inexact_attrs = set()
        result._mode = "trace"

        # Include seed + all ancestors
        ancestors = set(nx.ancestors(result, node)) | {node}
        result.nodes_to_show = ancestors
        result._expanded_nodes = set(ancestors)

        # Seed restriction
        restriction, restriction_attrs, exact = _seed_restriction(table_expr)
        result._cascade_restrictions[node] = [restriction] if restriction else []
        result._restriction_attrs[node] = restriction_attrs
        if not exact:
            result._inexact_attrs.add(node)

        # Propagate upstream
        result._propagate_restrictions_upstream(node)

        # Trim graph to trace subgraph: only restricted tables (seed + ancestors).
        keep = set(result._cascade_restrictions)
        result.remove_nodes_from(set(result.nodes()) - keep)
        result.nodes_to_show &= keep
        result._expanded_nodes &= keep
        return result

    def _propagate_restrictions_upstream(self, start_node):
        """
        Propagate the seed's restriction upstream through the FK graph.

        Symmetric to :meth:`_propagate_restrictions` but walks ``in_edges``
        instead of ``out_edges`` and applies the upward rules
        (``_apply_propagation_rule_upward``) at each real edge. Multiple
        passes until no new ancestor is restricted; termination is
        guaranteed because the dependency graph is a DAG.
        """
        sorted_nodes = topo_sort(self)
        # Only propagate through ancestors of start_node
        allowed_nodes = {start_node} | set(nx.ancestors(self, start_node))
        propagated_edges = set()

        restrictions = self._cascade_restrictions

        any_new = True
        while any_new:
            any_new = False

            # Walk in reverse topological order so children are processed
            # before their parents — when we reach a parent, its restriction
            # accumulates from all of its (already-processed) children.
            for node in reversed(sorted_nodes):
                if node not in restrictions or node not in allowed_nodes:
                    continue

                child_ft = self._restricted_table(node)
                child_attrs = self._restriction_attrs.get(node, set())

                # A renamed/aliased FK is now a direct parallel edge (keyed by
                # the multigraph edge key), so in_edges yields the real parent
                # with the correct attr_map directly — no alias-node hop.
                for parent, _, ekey, edge_props in self.in_edges(node, keys=True, data=True):
                    edge_key = (parent, node, ekey)
                    if edge_key in propagated_edges:
                        continue
                    propagated_edges.add(edge_key)

                    if parent not in allowed_nodes:
                        continue

                    attr_map = edge_props.get("attr_map", {})
                    aliased = edge_props.get("aliased", False)
                    was_new = parent not in restrictions
                    self._apply_propagation_rule_upward(
                        child_ft,
                        child_attrs,
                        parent,
                        attr_map,
                        aliased,
                        "cascade",  # OR semantics for trace
                        restrictions,
                    )
                    if was_new and parent in restrictions:
                        any_new = True

    def __getitem__(self, key):
        """
        Return a pre-restricted query expression (or FreeTable) for an
        ancestor table in this trace.

        Only meaningful for trace diagrams (constructed via
        :meth:`Diagram.trace`). For ordinary diagrams, defers to
        :class:`networkx.DiGraph`'s adjacency-dict lookup.

        Parameters
        ----------
        key : type or str
            A Table subclass (e.g. ``Session``) — returns a pre-restricted
            ``QueryExpression``. Or a string giving the table's class name
            or fully-qualified SQL name — returns a pre-restricted
            ``FreeTable``.

        Returns
        -------
        QueryExpression or FreeTable
            The ancestor's table restricted to rows reachable via FK from
            the seed of this trace.

        Raises
        ------
        DataJointError
            If the requested table is not in the trace's subgraph (i.e.
            not an ancestor of the seed, and not the seed itself).

        Examples
        --------
        >>> trace = dj.Diagram.trace(Spectrum & key)
        >>> trace[Session].fetch1("session_date")     # class index
        >>> trace["my_schema.Session"].to_dicts()     # string index → FreeTable
        """
        # Non-trace diagrams: defer to networkx adjacency lookup so existing
        # `diagram[node_name]` patterns (used in diagram algebra, diagram tests)
        # keep working.
        if getattr(self, "_mode", None) != "trace":
            return super().__getitem__(key)

        from .table import Table

        # Resolve `key` to a full table name
        if isinstance(key, type) and issubclass(key, Table):
            full_name = key.full_table_name
        elif isinstance(key, Table):
            full_name = key.full_table_name
        elif isinstance(key, str):
            # Accept either a class name (resolve via context) or a full SQL name
            if "`" in key or '"' in key:
                full_name = key
            else:
                # Class name — search graph nodes for a matching tail
                candidates = [n for n in self.nodes() if n.lower().rstrip('`"').endswith(key.lower())]
                if not candidates:
                    raise DataJointError(f"Table {key!r} is not in this trace's subgraph " f"(not an ancestor of the seed).")
                if len(candidates) > 1:
                    raise DataJointError(
                        f"Ambiguous table reference {key!r}: matches " f"{', '.join(candidates)}. Use a fully-qualified name."
                    )
                full_name = candidates[0]
        else:
            raise DataJointError(f"trace[...] expects a Table class, Table instance, or string; " f"got {type(key).__name__}.")

        if full_name not in self._cascade_restrictions:
            raise DataJointError(f"Table {full_name} is not in this trace's subgraph " f"(not an ancestor of the seed).")

        # For class-typed key, return a restricted class instance; for string,
        # return a FreeTable.
        if isinstance(key, (type, Table)):
            ft = self._restricted_table(full_name)
            return ft
        else:
            return self._restricted_table(full_name)

    def _restricted_table(self, node):
        """
        Return a FreeTable for ``node`` with this diagram's restrictions applied.

        Cascade restrictions are OR-combined (a row is affected if ANY
        FK reference points to a deleted row).  Restrict conditions are
        AND-combined (a row is included only when ALL ancestor conditions
        are satisfied).
        """
        from .table import FreeTable

        ft = FreeTable(self._connection, node)
        restrictions = (self._cascade_restrictions or self._restrict_conditions).get(node, [])
        if not restrictions:
            return ft
        if self._cascade_restrictions:
            # OR semantics — passing a list to restrict() creates an OrList
            return ft.restrict(restrictions)
        else:
            # AND semantics — each restriction narrows further
            for r in restrictions:
                ft = ft.restrict(r)
            return ft

    def restrict(self, table_expr):
        """
        Apply restrict condition and propagate downstream.

        AND at convergence — a child row is included only if it satisfies
        *all* restricted ancestors. Used for export. Can be chained.

        Cannot be called on a Diagram produced by ``Diagram.cascade()``.

        Parameters
        ----------
        table_expr : Table
            A restriction of a table in the diagram. A projection, join or
            aggregation is not accepted.

        Returns
        -------
        Diagram
            New Diagram with restrict conditions applied.
        """
        if self._cascade_restrictions:
            raise DataJointError(
                "Cannot apply restrict() on a Diagram produced by Diagram.cascade(). "
                "cascade and restrict are mutually exclusive modes."
            )
        _require_table(table_expr, "Diagram.restrict()")
        result = Diagram(self)
        node = table_expr.full_table_name
        if node not in result.nodes():
            raise DataJointError(f"Table {node} is not in the diagram.")
        # Seed restriction (AND accumulation)
        restriction, restriction_attrs, exact = _seed_restriction(table_expr)
        result._restrict_conditions.setdefault(node, AndList()).extend(restriction)
        result._restriction_attrs.setdefault(node, set()).update(restriction_attrs)
        if not exact:
            result._inexact_attrs.add(node)
        # Propagate downstream
        result._propagate_restrictions(node, mode="restrict")
        return result

    def _propagate_restrictions(self, start_nodes, mode):
        """
        Propagate restrictions from the start nodes to all their descendants.

        Walks the dependency graph once in topological order, applying
        propagation rules at each edge, so every node has received the
        restrictions of all its restricted parents before it passes its own
        on. Only descendants of the start nodes are processed, to avoid
        duplicate propagation when chaining.

        Parameters
        ----------
        start_nodes : str or set of str
            The table(s) whose restrictions are already set.
        mode : str
            ``"cascade"`` (OR at convergence) or ``"restrict"`` (AND).
        """
        if isinstance(start_nodes, str):
            start_nodes = {start_nodes}
        allowed_nodes = set(start_nodes)
        for start_node in start_nodes:
            allowed_nodes.update(nx.descendants(self, start_node))

        restrictions = self._cascade_restrictions if mode == "cascade" else self._restrict_conditions

        for node in topo_sort(self):
            if node not in restrictions or node not in allowed_nodes:
                continue

            # Build parent FreeTable with current restriction
            parent_ft = self._restricted_table(node)
            parent_attrs = self._restriction_attrs.get(node, set())

            # A renamed/aliased FK is a direct parallel edge (keyed by the
            # multigraph edge key), so out_edges yields the real child with
            # the correct attr_map directly.
            for _, target, edge_key, edge_props in self.out_edges(node, keys=True, data=True):
                before = len(restrictions.get(target, ()))
                self._apply_propagation_rule(
                    parent_ft,
                    parent_attrs,
                    target,
                    edge_props.get("attr_map", {}),
                    edge_props.get("aliased", False),
                    mode,
                    restrictions,
                )
                if mode == "cascade" and extract_master(target) and not self._is_master_reference(node, target, edge_key):
                    # Restrictions a part receives other than through its own
                    # reference to its master; an unrestricted parent adds
                    # none and passes on every row.
                    self._lift_sources.setdefault(target, []).extend(restrictions[target][before:] or [True])

    def _apply_propagation_rule(
        self,
        parent_ft,
        parent_attrs,
        child_node,
        attr_map,
        aliased,
        mode,
        restrictions,
    ):
        """
        Apply one of the 3 propagation rules to a parent→child edge.

        Rules (from table.py restriction propagation):

        1. Non-aliased AND parent restriction attrs ⊆ FK attrs ⊆ child PK:
           Copy parent restriction directly.
        2. Aliased FK (attr_map renames columns):
           ``parent.proj(**{fk: pk for fk, pk in attr_map.items()})``
        3. Otherwise (non-aliased): ``parent.proj()``

        Copying is exact only when the restriction names attributes that this
        foreign key carries and the foreign key lies in the child's primary
        key. A restriction on an attribute that the child inherits through
        another foreign key would select child rows by that attribute instead
        of by the parent rows they reference. A secondary foreign key may be
        NULL, and then the child row references no parent row at all.
        Copying also requires the restriction's attributes to be known exactly:
        those of a string condition are parsed from its SQL text.
        """
        child_pk = self.nodes[child_node].get("primary_key", set())
        exact = parent_ft.full_table_name not in self._inexact_attrs

        if exact and not aliased and parent_attrs and parent_attrs <= set(attr_map) <= child_pk:
            # Rule 1: copy parent restriction directly
            parent_restr = restrictions.get(
                parent_ft.full_table_name,
                [] if mode == "cascade" else AndList(),
            )
            if mode == "cascade":
                restrictions.setdefault(child_node, []).extend(parent_restr)
            else:
                restrictions.setdefault(child_node, AndList()).extend(parent_restr)
            child_attrs = set(parent_attrs)
        elif aliased:
            # Rule 2: aliased FK — project with renaming
            child_item = parent_ft.proj(**{fk: pk for fk, pk in attr_map.items()})
            if mode == "cascade":
                restrictions.setdefault(child_node, []).append(child_item)
            else:
                restrictions.setdefault(child_node, AndList()).append(child_item)
            child_attrs = set(attr_map.keys())
        else:
            # Rule 3: non-aliased, not a pure copy — project
            child_item = parent_ft.proj()
            if mode == "cascade":
                restrictions.setdefault(child_node, []).append(child_item)
            else:
                restrictions.setdefault(child_node, AndList()).append(child_item)
            child_attrs = set(attr_map.keys())

        self._restriction_attrs.setdefault(child_node, set()).update(child_attrs)

    def _apply_propagation_rule_upward(self, child_ft, child_attrs, parent_node, attr_map, aliased, mode, restrictions):
        """
        Apply the symmetric (upward) propagation rule to a parent←child edge.

        Inverts `_apply_propagation_rule`: derives a restriction on the parent
        from a restriction on the child, following the FK chain in reverse.
        Used by ``trace()`` to propagate a restriction upstream, handling
        renamed FKs (via .proj()).

        Edge metadata convention (matches `_apply_propagation_rule`):
        - `attr_map`: dict mapping child column → parent (referenced) column.
        - `aliased`: True iff any column was renamed across the FK.

        Rules (symmetric to the forward rules in `_apply_propagation_rule`):

        1. Non-aliased AND child restriction attrs ⊆ parent PK:
           Copy child restriction directly (attrs are shared by name).
        2. Aliased FK (attr_map renames columns):
           ``child.proj(**{parent: child for child, parent in attr_map.items()})``
           — reverses the renaming so the result has parent's column names.
        3. Non-aliased AND child restriction attrs ⊄ parent PK:
           ``child.proj(*attr_map.keys())`` — project child onto its FK columns
           (which, being non-aliased, share names with parent's PK columns) so
           the subsequent restriction on the parent joins on the right columns.

        Rule 1 requires the child restriction's attributes to be known
        exactly, as in the forward rule.
        """
        parent_pk = self.nodes[parent_node].get("primary_key", set())
        exact = child_ft.full_table_name not in self._inexact_attrs

        if exact and not aliased and child_attrs and child_attrs <= parent_pk:
            # Backward Rule 1: copy child restriction directly
            child_restr = restrictions.get(
                child_ft.full_table_name,
                [] if mode == "cascade" else AndList(),
            )
            if mode == "cascade":
                restrictions.setdefault(parent_node, []).extend(child_restr)
            else:
                restrictions.setdefault(parent_node, AndList()).extend(child_restr)
            parent_attrs = set(child_attrs)
        elif aliased:
            # Backward Rule 2: reverse rename
            parent_item = child_ft.proj(**{pk: fk for fk, pk in attr_map.items()})
            if mode == "cascade":
                restrictions.setdefault(parent_node, []).append(parent_item)
            else:
                restrictions.setdefault(parent_node, AndList()).append(parent_item)
            parent_attrs = set(attr_map.values())  # parent's PK column names
        else:
            # Backward Rule 3: project child to its FK columns (which by name
            # match parent's PK columns in the non-aliased case). For primary
            # FKs (attr_map.keys() ⊆ child_pk) this is a no-op since
            # ``proj()`` already returns the PK. For non-primary FKs this
            # explicitly carries the FK columns into the projection so the
            # subsequent restriction on the parent joins on the right columns.
            # A part of a singleton master references it through a hidden attribute,
            # which a projection cannot name and which needs no matching: the
            # master's one row is selected when any selected part row references it.
            parent_item = child_ft.proj(*(name for name in attr_map if not name.startswith("_")))
            if mode == "cascade":
                restrictions.setdefault(parent_node, []).append(parent_item)
            else:
                restrictions.setdefault(parent_node, AndList()).append(parent_item)
            parent_attrs = set(attr_map.values())

        self._restriction_attrs.setdefault(parent_node, set()).update(parent_attrs)

    def _master_path(self, part_node, master_name):
        """
        Return the foreign-key path from ``master_name`` down to ``part_node``
        as a list of table names, or ``None`` if the part does not reference
        its master.

        ``nx.shortest_path`` returns *one* path, and among parallel foreign
        keys ``_reference_edge`` prefers a primary, unrenamed one. A part
        belongs to its master through a chain of required foreign keys,
        primary or secondary, directly or through other parts. A part that
        belongs to its master through a sibling part and also references a
        second master row directly lifts through the shortest path, that
        direct reference.
        """
        paths = self._master_paths
        if part_node not in paths:
            try:
                # the full dependency graph: the cascade's graph is trimmed later
                paths[part_node] = nx.shortest_path(self._connection.dependencies, master_name, part_node)
            except (nx.NetworkXNoPath, nx.NodeNotFound):
                paths[part_node] = None
        return paths[part_node]

    def _is_master_reference(self, parent, child, edge_key):
        """
        Whether the foreign key ``edge_key`` from ``parent`` to the part
        ``child`` is the last step of the part's reference to its master:
        the edge that ``_lift_to_master`` lifts the part's rows through. Rows
        reached through it belong to master rows the plan already reaches,
        or to rows of an intermediate part that is lifted itself.
        """
        master = extract_master(child)
        path = self._master_path(child, master) if master else None
        if path is None or path[-2] != parent:
            return False
        return edge_key == _reference_edge(self, parent, child)[0]

    def _lift_to_master(self, rows, path):
        """
        Return the rows of the master that own ``rows`` of a part.

        Walks ``path`` (from ``_master_path``) from the part up to its
        master. At each edge, the child rows are reduced to the foreign key's
        attributes and renamed to the parent's through the foreign key's
        ``attr_map``, so the parent is matched on exactly the attributes the
        reference carries, never on attribute names the two tables share by
        chance. The part's condition is never copied upward: a master joins
        the cascade only if one of its part rows did (#1591).

        The master rows the lift adds to the cascade are read into Python as
        key values. Cascade *preview* (``Diagram.cascade(...).counts()``)
        pays the same cost.
        """
        from .expression import U
        from .table import FreeTable

        # Edges are read from the full dependency graph: the cascade's graph is
        # trimmed to the restricted tables before the final checks.
        graph = self._connection.dependencies
        for parent, child in reversed(list(zip(path, path[1:]))):
            attr_map = _reference_edge(graph, parent, child)[1]["attr_map"]  # child attribute -> parent attribute
            # A reference to a singleton master is a hidden attribute, which dj.U cannot
            # name and which needs no matching: the master's one row owns every part row.
            visible = [fk for fk in attr_map if not fk.startswith("_")]
            if visible:
                keys = (U(*visible) & rows).proj(**{attr_map[fk]: fk for fk in visible if fk != attr_map[fk]})
            else:
                keys = rows.proj()  # no common attributes: all of the parent if any rows, else none
            rows = FreeTable(self._connection, parent) & keys
        return rows

    def _edge_props(self, parent, child):
        """
        Return the FK edge properties for a direct ``parent → child`` foreign
        key, or ``None`` if there is no such edge. Among parallel foreign keys
        between the pair, a primary, unrenamed one is preferred, then a
        primary one (see ``_reference_edge``).
        """
        edge = _reference_edge(self, parent, child)
        return edge and edge[1]

    def counts(self):
        """
        Return affected row counts per table without modifying data.

        Returns
        -------
        dict[str, int]
            Mapping of full table name to affected row count.
        """
        restrictions = self._cascade_restrictions or self._restrict_conditions
        if not restrictions:
            raise DataJointError(
                "No restrictions applied. " "Use Diagram.cascade(table_expr) or diag.restrict(table_expr) first."
            )

        result = {}
        for ft in self:
            if ft.full_table_name in restrictions:
                count = len(ft)
                result[ft.full_table_name] = count
                logger.info("{table} ({count} tuples)".format(table=ft.full_table_name, count=count))
        return result

    def __iter__(self):
        """
        Iterate over nodes in topological order (parents first).

        Yields restricted ``FreeTable`` objects when cascade or restrict
        conditions have been applied, unrestricted ``FreeTable`` otherwise.
        """
        for node in topo_sort(self):
            if node in self.nodes_to_show:
                yield self._restricted_table(node)

    def __reversed__(self):
        """
        Iterate in reverse topological order (leaves first).

        Same as ``__iter__`` but reversed — useful for cascading
        deletes and drops.
        """
        for node in reversed(topo_sort(self)):
            if node in self.nodes_to_show:
                yield self._restricted_table(node)

    def prune(self):
        """
        Remove tables with zero matching rows from the diagram.

        Without prior restrictions, removes physically empty tables.
        After ``restrict()``, removes tables where the restricted query
        yields zero rows. Cannot be used on a cascade Diagram (cascade
        is for delete, where zero-count tables must remain in the graph
        to handle concurrent inserts safely).

        Returns
        -------
        Diagram
            New Diagram with empty tables removed.
        """
        from .table import FreeTable

        if self._cascade_restrictions:
            raise DataJointError(
                "prune() cannot be used on a Diagram produced by Diagram.cascade(). "
                "Cascade diagrams must retain all descendant tables for safe deletion."
            )

        result = Diagram(self)

        if result._restrict_conditions:
            for node in list(result._restrict_conditions):
                if len(result._restricted_table(node)) == 0:
                    result._restrict_conditions.pop(node)
                    result._restriction_attrs.pop(node, None)
                    result._inexact_attrs.discard(node)
                    result.nodes_to_show.discard(node)
        else:
            # Unrestricted: check physical row counts
            for node in list(result.nodes_to_show):
                ft = FreeTable(self._connection, node)
                if len(ft) == 0:
                    result.nodes_to_show.discard(node)

        return result

    def _make_graph(self) -> nx.MultiDiGraph:
        """
        Build graph object ready for drawing.

        Returns
        -------
        nx.MultiDiGraph
            Graph with nodes relabeled to class names.
        """
        # Mark tables that introduce a new schema dimension, i.e. that add a
        # primary-key attribute of their own beyond what they inherit through
        # foreign keys. These are drawn with an underlined label. ("Schema
        # dimension" / "axis" is the documented term for such a table.)
        # Filter nodes_to_show to only include nodes that exist in the graph.
        # Sorted, because the rendered output follows this order: table names
        # are strings, whose hashes are salted per process, so iterating the set
        # would emit nodes, edges and clusters in a different order on every
        # run (#1551).
        valid_nodes = sorted(self.nodes_to_show.intersection(set(self.nodes())))
        for name in valid_nodes:
            foreign_attributes = set(
                attr for p in self.in_edges(name, data=True) for attr in p[2]["attr_map"] if p[2]["primary"]
            )
            self.nodes[name]["introduces_dimension"] = (
                "primary_key" in self.nodes[name] and foreign_attributes < self.nodes[name]["primary_key"]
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
            attrs = dict(self.nodes[name])
            if "primary_key" in attrs:
                attrs["primary_key"] = sorted(attrs["primary_key"])
            graph.add_node(name, **attrs)
        graph.add_edges_from(
            sorted(
                ((u, v, k, d) for u, v, k, d in self.edges(valid_nodes, keys=True, data=True) if v in graph),
                key=lambda edge: (edge[0], edge[1], str(edge[2])),
            )
        )
        nx.set_node_attributes(graph, name="node_type", values={n: _get_tier(n) for n in graph})
        # relabel nodes to class names
        mapping = {node: lookup_class_name(node, self.context) or node for node in graph.nodes()}
        new_names = list(mapping.values())
        if len(new_names) > len(set(new_names)):
            raise DataJointError("Some classes have identical names. The Diagram cannot be plotted.")
        nx.relabel_nodes(graph, mapping, copy=False)
        return graph

    def _apply_collapse(self, graph: nx.MultiDiGraph) -> tuple[nx.MultiDiGraph, dict[str, str]]:
        """
        Apply collapse logic to the graph.

        Nodes in nodes_to_show but not in _expanded_nodes are collapsed into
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
        valid_nodes = self.nodes_to_show.intersection(set(self.nodes()))
        valid_expanded = self._expanded_nodes.intersection(set(self.nodes()))

        # If all nodes are expanded, no collapse needed
        if valid_expanded >= valid_nodes:
            return graph, {}

        # Map full_table_names to class_names
        full_to_class = {node: lookup_class_name(node, self.context) or node for node in valid_nodes}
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
            {node: '"{0}"'.format(node) for node in graph.nodes()},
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

        for full_name in sorted(self.nodes_to_show):
            schema_name, _ = self._connection.adapter.split_full_table_name(full_name)
            if schema_name:
                class_name = lookup_class_name(full_name, self.context) or full_name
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
                schema_map[node] = data["schema_name"]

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
        # is keyed by the stripped node name (matching the loops below).
        key_by_stripped = {k.strip('"'): k for k in graph.nodes()}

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
                part_stripped = gname.strip('"')
                master_stripped = _master_of(part_stripped)
                if master_stripped is not None:
                    part_master[part_stripped] = master_stripped
        part_names = set(part_master)
        depends_on_sibling = set()
        for part_stripped, master_stripped in part_master.items():
            for pred in graph.predecessors(key_by_stripped[part_stripped]):
                pred_stripped = pred.strip('"')
                if pred_stripped in part_names and part_master.get(pred_stripped) == master_stripped:
                    depends_on_sibling.add(part_stripped)

        for node in dot.get_nodes():
            node.set_shape("circle")
            # Recover the original node key. `_encapsulate_node_names` wraps every
            # key in one layer of double quotes; a plain strip('"') over-strips
            # when the key is itself a quoted PostgreSQL table name
            # (`"schema"."table"`), which previously raised a KeyError below
            # (#1535). Try candidates and pick the one that is an actual key.
            raw = node.get_name()
            name = next(
                (k for k in (raw, raw.strip('"'), raw[1:-1]) if k in node_props),
                raw.strip('"'),
            )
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
            node_data = graph.nodes.get(f'"{name}"', {})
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
                # Strip module prefix from label if it matches the cluster label
                display_name = name
                if name in part_names:
                    # The entity cluster carries master membership, so a part
                    # shows only its own name (`Scan`, not `Acquisition.Scan`).
                    display_name = name.rsplit(".", 1)[-1]
                else:
                    schema_name = schema_map.get(name)
                    if schema_name and "." in name:
                        cluster_label = cluster_labels.get(schema_name)
                        if cluster_label and name.startswith(cluster_label + "."):
                            display_name = name[len(cluster_label) + 1 :]
                node.set_label("<<u>" + display_name + "</u>>" if node.get("introduces_dimension") == "True" else display_name)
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
                name = node.get_name().strip('"')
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
                    f"cluster_{schema_name}",
                    label=label,
                    labelloc="t",
                    labeljust="r",  # schema name in the top-right corner of the cluster
                    style="rounded,dashed",
                    color=sc_color,
                    fontcolor=sc_fontcolor,
                    fontname=fontname,  # the node font, not Graphviz's Times default
                )
                node_by_name = {n.get_name().strip('"'): n for n in nodes}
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
                        "cluster_entity_" + master_name.replace(".", "_"),
                        label="",
                        style="rounded,filled",
                        fillcolor=theme["entity_fill"],
                        color=theme["entity_fill"],
                    )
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
            classDef manual fill:#E8F0E9,stroke:#3E7A52,color:#28513A
            ...
            subgraph my_pipeline["my_pipeline"]
                Mouse[Mouse]:::manual
                Session[Session]:::manual
                Neuron([Neuron]):::computed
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

        for full_name in sorted(self.nodes_to_show):
            schema_name, _ = self._connection.adapter.split_full_table_name(full_name)
            if schema_name:
                class_name = lookup_class_name(full_name, self.context) or full_name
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
            Manual: "manual",
            Lookup: "lookup",
            Computed: "computed",
            Imported: "imported",
            Part: "part",
            None: "other",
        }
        for tier, cls in tier_class.items():
            fill, stroke, text = theme["palette"][tier]
            lines.append(f"    classDef {cls} fill:{fill},stroke:{stroke},color:{text}")
        cf, cs, ct = theme["palette"]["collapsed"]
        lines.append(f"    classDef collapsed fill:{cf},stroke:{cs},color:{ct}")
        lines.append("")

        # Shape mapping: Manual/Lookup/Part = box, Computed/Imported = stadium.
        shape_map = {
            Manual: ("[", "]"),
            Lookup: ("[", "]"),
            Part: ("[", "]"),
            Computed: ("([", "])"),
            Imported: ("([", "])"),
            None: ("((", "))"),
        }

        def safe(n):
            return n.replace(".", "_").replace(" ", "_")

        node_data = {n: d for n, d in graph.nodes(data=True)}

        # Identify master-part groups (same convention as the Graphviz entity
        # cluster) so a master and its parts nest in an inner subgraph.
        def _master_of(part):
            for cand in (
                part.rsplit(".", 1)[0] if "." in part else None,
                part.rsplit("__", 1)[0] if "__" in part else None,
            ):
                if cand is not None and cand in node_data:
                    return cand
            return None

        part_master = {n: m for n, d in node_data.items() if d.get("node_type") is Part and (m := _master_of(n)) is not None}
        parts_of = {}
        for p, m in part_master.items():
            parts_of.setdefault(m, []).append(p)

        def node_line(node, data, indent, label):
            safe_id = safe(node)
            if data.get("collapsed"):
                tc = data.get("table_count", 0)
                txt = f"{tc} tables" if tc != 1 else "1 table"
                return f'{indent}{safe_id}[["({txt})"]]:::collapsed'
            tier = data.get("node_type")
            left, right = shape_map.get(tier, ("[", "]"))
            cls = tier_class.get(tier, "other")
            if node in part_master:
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
            lines.append(f'    subgraph {safe(schema_name)}["{label}"]')
            rendered = set()
            # masters in this schema with their parts nested in an entity subgraph
            for node, data in nodes:
                if node in parts_of and node not in rendered:
                    lines.append(f'        subgraph entity_{safe(node)}[" "]')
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
            lines.append(f"    {safe(src)} --> {safe(dest)}")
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
