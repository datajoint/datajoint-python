"""
Hypothesis strategies for the ``Diagram.expand`` tests.

They draw valid schemas in the reference model's format (``expand_model.py``),
consistent databases over small integer domains, and seeds. A drawn schema
follows the declaration rules: each part belongs to its master through a chain
of required foreign keys, every foreign key inside a group gives the part the
same route to its master unless the part also references its master directly,
and the graph of groups is acyclic (a part references only its master, an
earlier sibling, or tables declared before its master). A consistent drawn
database names one master row through both references of such a part; other
drawn databases may name two. The same schema can be declared in a database (``declare``), so that
the engine and the model can be compared on it.
"""

from __future__ import annotations

from dataclasses import dataclass

from hypothesis import strategies as st

from .expand_model import FK, DB, Schema, TableSpec, fk_value

DOMAIN = 3  # attribute values are drawn from this many small integers, so that keys collide


@dataclass(frozen=True)
class Condition:
    """
    A seed condition on one table.

    ``kind`` is ``"true"`` (no restriction), ``"dict"`` (``{attr: value}``, a
    structured condition), or ``"string"`` (``"attr >= value"``, a string whose
    attributes the engine does not parse).
    """

    kind: str
    attr: str = ""
    value: int = 0

    def matches(self, row) -> bool:
        if self.kind == "true":
            return True
        v = row[self.attr]
        if self.kind == "dict":
            return v == self.value
        return v is not None and v >= self.value

    def restrict(self, table):
        """The restricted table: ``table & condition``."""
        if self.kind == "true":
            return table
        if self.kind == "dict":
            return table & {self.attr: self.value}
        quote = table.connection.adapter.quote_identifier
        return table & f"{quote(self.attr)} >= {self.value}"


@dataclass
class Drawn:
    """A drawn schema with the class definitions that declare it."""

    schema: Schema
    definitions: dict  # table name -> (class name, definition text, master name or None)


def _table_class(name: str) -> str:
    """The class name of a model table: ``t3`` -> ``T3``, ``t3__p1`` -> ``P1``."""
    return name.split("__")[-1].upper()


def _reference(name: str) -> str:
    """How a definition names a table: ``T3``, or ``T3.P1`` for a part."""
    if "__" in name:
        m, p = name.split("__")
        return f"{m.upper()}.{p.upper()}"
    return name.upper()


@st.composite
def schemas(draw, max_tables: int = 5, declarable: bool = False) -> Drawn:
    """
    A valid schema with up to ``max_tables`` masters or plain tables, each with up to two parts.

    A part may reference its master directly and a sibling part that holds the
    master's key among its secondary attributes, as tables declared before 2.4
    may. With ``declarable``, no such part is drawn: its declaration is refused.
    """
    tables, fks, definitions = [], [], {}
    fresh = iter(range(10_000))
    n = draw(st.integers(2, max_tables))
    for i in range(n):
        name = f"t{i}"
        pk, secondary, my_fks, lines_pk, lines_sec = [], [], [], [], []

        def add_fk(owner, parent, kind, renames, pk_list, sec_list, lines_p, lines_s, fk_list, master=None):
            attr_map, new = {}, []
            for a in parent.pk:
                c = renames.get(a, a)
                attr_map[c] = a
                if c not in pk_list and c not in sec_list:
                    new.append(c)
            if kind == "nullable" and not new:
                return False
            if any(f.parent == parent.name and dict(f.attr_map) == attr_map for f in fk_list):
                return False
            if kind == "primary" and any(c in sec_list for c in attr_map):
                return False
            (pk_list if kind == "primary" else sec_list).extend(new)
            fk_list.append(FK(owner, parent.name, attr_map, nullable=kind == "nullable"))
            ref = "master" if parent.name == master else _reference(parent.name)
            if renames:
                ref += ".proj(" + ", ".join(f'{c}="{a}"' for a, c in sorted(renames.items())) + ")"
            text = f"-> {'[nullable] ' if kind == 'nullable' else ''}{ref}"
            (lines_p if kind == "primary" else lines_s).append(text)
            return True

        def draw_renames(parent):
            if not draw(st.booleans()):
                return {}
            chosen = draw(st.sets(st.sampled_from(parent.pk), min_size=1))
            return {a: f"{a}_r{next(fresh)}" for a in sorted(chosen)}

        candidates = list(tables)
        for _ in range(draw(st.integers(0, 2)) if candidates else 0):
            parent = draw(st.sampled_from(candidates))
            kind = draw(st.sampled_from(["primary", "secondary", "nullable"]))
            add_fk(name, parent, kind, draw_renames(parent), pk, secondary, lines_pk, lines_sec, my_fks)
        if not pk or draw(st.booleans()):
            # usually a fresh attribute; sometimes the name of an earlier table's key attribute,
            # so that a later foreign key to that table shares the column without inheriting it
            shared = [a for t in tables for a in t.pk if a not in pk and a not in secondary]
            own = draw(st.sampled_from(shared)) if shared and draw(st.integers(0, 3)) == 0 else f"a{i}"
            pk.append(own)
            lines_pk.append(f"{own} : int32")
            for _ in range(draw(st.integers(0, 1)) if candidates else 0):
                parent = draw(st.sampled_from(candidates))
                kind = draw(st.sampled_from(["secondary", "nullable"]))
                add_fk(name, parent, kind, {}, pk, secondary, lines_pk, lines_sec, my_fks)
        secondary.append(f"v{i}")
        lines_sec.append(f"v{i} : int32")
        master = TableSpec(name, tuple(pk), tuple(secondary))
        tables.append(master)
        fks.extend(my_fks)
        definitions[name] = (name.upper(), "\n".join(lines_pk + ["---"] + lines_sec), None)

        siblings = []  # earlier parts, whatever chain they follow to the master
        for j in range(draw(st.integers(0, 2))):
            pname = f"{name}__p{j}"
            ppk, psec, pfks, plines_pk, plines_sec = [], [], [], [], []
            chain = draw(st.sampled_from(["primary", "secondary"] + (["sibling"] if siblings else [])))
            if chain == "sibling":
                sib = draw(st.sampled_from(siblings))
                add_fk(pname, sib, "primary", {}, ppk, psec, plines_pk, plines_sec, pfks)
                same_master = all(a in sib.pk for a in master.pk)  # the sibling's key names the master row
                if (same_master or not declarable) and draw(st.booleans()):  # and its master directly, then its anchor
                    add_fk(pname, master, "primary", {}, ppk, psec, plines_pk, plines_sec, pfks, master=name)
            else:
                add_fk(pname, master, chain, {}, ppk, psec, plines_pk, plines_sec, pfks, master=name)
            for _ in range(draw(st.integers(0, 1)) if candidates else 0):
                parent = draw(st.sampled_from(candidates))
                kind = draw(st.sampled_from(["primary", "secondary", "nullable"]))
                add_fk(pname, parent, kind, draw_renames(parent), ppk, psec, plines_pk, plines_sec, pfks)
            if chain == "secondary" or draw(st.booleans()):
                ppk.append(f"b{i}_{j}")
                plines_pk.append(f"b{i}_{j} : int32")
            psec.append(f"w{i}_{j}")
            plines_sec.append(f"w{i}_{j} : int32")
            part = TableSpec(pname, tuple(ppk), tuple(psec), master=name)
            tables.append(part)
            fks.extend(pfks)
            definitions[pname] = (f"P{j}", "\n".join(plines_pk + ["---"] + plines_sec), name)
            siblings.append(part)
    return Drawn(Schema(tables, fks), definitions)


@st.composite
def databases(draw, schema: Schema, max_rows: int = 4, consistent: bool = True) -> DB:
    """
    A database that satisfies referential integrity, over small integer values.

    With ``consistent``, a part that references its master directly and a sibling
    part names one master row through both; otherwise it may name two.
    """
    db = {t.name: {} for t in schema.tables}
    for table in schema.tables:
        for _ in range(draw(st.integers(0, max_rows))):
            row = {}
            ok = True
            for fk in schema.fks_of(table.name):
                assigned = {c: row[c] for c in fk.attr_map if c in row}
                if any(v is None for v in assigned.values()):
                    continue  # a NULL set by an earlier foreign key: this one references nothing
                unassigned = [c for c in fk.attr_map if c not in row]
                can_be_null = any(c in schema.nullable[table.name] for c in unassigned)
                parents = [p for p in db[fk.parent].values() if all(p[fk.attr_map[c]] == v for c, v in assigned.items())]
                if consistent and fk.parent == schema.group.get(table.name) != table.name:
                    # a direct reference to the master: the master row of the sibling rows already named
                    named = _sibling_masters(schema, db, table.name, row)
                    parents = [p for p in parents if all(tuple(p[a] for a in schema.table(fk.parent).pk) == m for m in named)]
                if can_be_null and (not parents or draw(st.integers(0, 3)) == 0):
                    for c in unassigned:
                        row[c] = None if c in schema.nullable[table.name] else draw(st.integers(0, DOMAIN - 1))
                    continue
                if not parents:
                    ok = False
                    break
                parent = draw(st.sampled_from(parents))
                for c in unassigned:
                    row[c] = parent[fk.attr_map[c]]
            if not ok:
                continue
            for a in table.heading:
                if a not in row:
                    row[a] = draw(st.integers(0, DOMAIN - 1))
            if any(
                (v := fk_value(schema, fk, row)) is not None and v not in db[fk.parent] for fk in schema.fks_of(table.name)
            ):
                continue
            if consistent and not _one_master(schema, db, table.name, row):
                continue
            key = tuple(row[a] for a in table.pk)
            if key not in db[table.name]:
                db[table.name][key] = row
    return db


def _master_key(schema: Schema, db: DB, table: str, row) -> tuple:
    """The key of the master row that ``row``, a member of a group, reaches through its anchors."""
    anchor, held = schema.anchor[table]
    key = tuple(row[held[a]] for a in schema.table(anchor).pk)
    if anchor == schema.group[table]:
        return key
    return _master_key(schema, db, anchor, db[anchor][key])


def _sibling_masters(schema: Schema, db: DB, table: str, row) -> set:
    """The master rows that ``row`` names through its references to other parts of its master."""
    group = schema.group.get(table)
    masters = set()
    for fk in schema.fks_of(table):
        if fk.parent == group or schema.group.get(fk.parent) != group or any(c not in row for c in fk.attr_map):
            continue
        value = fk_value(schema, fk, row)
        if value is not None and value in db[fk.parent]:
            masters.add(_master_key(schema, db, fk.parent, db[fk.parent][value]))
    return masters


def _one_master(schema: Schema, db: DB, table: str, row) -> bool:
    """False if a part row names another master row through a sibling part than through its anchor."""
    group = schema.group.get(table)
    if group is None or group == table:
        return True
    return _sibling_masters(schema, db, table, row) <= {_master_key(schema, db, table, row)}


@st.composite
def conditions(draw, table: TableSpec) -> Condition:
    kind = draw(st.sampled_from(["true", "dict", "dict", "string"]))
    if kind == "true":
        return Condition("true")
    return Condition(kind, draw(st.sampled_from(table.heading)), draw(st.integers(0, DOMAIN - 1)))


def seed_rows(schema: Schema, db: DB, table: str, condition: Condition) -> set:
    return {(table, k) for k, row in db[table].items() if condition.matches(row)}


def declare(drawn: Drawn, schema_obj, dj) -> dict:
    """Declare a drawn schema in a database schema; returns the class of each table."""
    context = {}
    classes = {}
    for name, (class_name, definition, master) in drawn.definitions.items():
        if master is not None:
            continue
        attrs = {"definition": definition}
        parts = {n: d for n, d in drawn.definitions.items() if d[2] == name}
        for pname, (pclass, pdef, _) in parts.items():
            attrs[pclass] = type(pclass, (dj.Part,), {"definition": pdef})
        cls = type(class_name, (dj.Entry,), attrs)
        context[class_name] = cls
        schema_obj(cls, context=context)
        classes[name] = cls
        for pname, (pclass, _, _) in parts.items():
            classes[pname] = getattr(cls, pclass)
    return classes


def insert(db: DB, schema: Schema, classes: dict) -> None:
    """Insert the rows of a model database, parents first."""
    for table in schema.tables:
        rows = list(db[table.name].values())
        if rows:
            classes[table.name].insert(rows, allow_direct_insert=True)
