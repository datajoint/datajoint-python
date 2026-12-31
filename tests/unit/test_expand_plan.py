"""
The traversal planner against the reference model, without a database.

The planner's restrictions are evaluated on rows held in memory, with SQL's
three-valued logic, and compared with the rows the specification defines
(``expand_model.py``) on random valid schemas. Hand-built shapes check how each
restriction is constructed: passed or as a subquery, its depth, and which nodes
hold all rows.
"""

from __future__ import annotations

import os

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from datajoint.errors import DataJointError
from datajoint.expand import (
    Cond,
    ForeignKey,
    InSub,
    IsNotTrue,
    Or,
    Passed,
    TableInfo,
    TraversalSchema,
    and_,
    depth,
    difference,
    or_,
    plan,
)

from .expand_model import FK, RowGraph, Schema, TableSpec, make_db, node_set, rows_by_table
from .expand_strategies import Condition, conditions, databases, schemas, seed_rows

EXAMPLES = int(os.environ.get("DJ_EXPAND_MODEL_EXAMPLES", "150"))


# =============================================================================
# Evaluating a plan on rows
# =============================================================================


def traversal_schema(schema: Schema) -> TraversalSchema:
    return TraversalSchema(
        [TableInfo(t.name, t.pk, schema.nullable[t.name], t.master) for t in schema.tables],
        [ForeignKey(fk.child, fk.parent, tuple(fk.attr_map.items())) for fk in schema.fks],
    )


def seed_term(table: TableSpec, condition: Condition):
    """The engine's seed term for a model condition; the SQL text is its key for evaluation."""
    if condition.kind == "true":
        return True
    reads = frozenset({condition.attr}) if condition.kind == "dict" else None
    return Cond(table.name, (repr(condition),), reads, condition.kind == "dict")


class Evaluator:
    """Evaluate restrictions on a model database with SQL's three-valued logic."""

    def __init__(self, schema: Schema, db):
        self.schema = schema
        self.db = db
        self._values = {}

    def holds(self, term, row) -> bool | None:
        if term is True or term is False:
            return term
        if isinstance(term, Cond):
            condition = eval(term.sql[0], {"Condition": Condition})  # the repr the test wrote
            return condition.matches(row)
        if isinstance(term, Passed):
            return self.holds(term.term, {s: row[t] for t, s in term.rename if t in row})
        if isinstance(term, InSub):
            return self._in(tuple(row[a] for a in term.target_attrs), self.values(term))
        if isinstance(term, IsNotTrue):
            return self.holds(term.term, row) is not True
        results = [self.holds(t, row) for t in term.terms]
        if isinstance(term, Or):
            return True if True in results else (None if None in results else False)
        return False if False in results else (None if None in results else True)

    def values(self, term: InSub) -> frozenset:
        if id(term) not in self._values:
            found = set()
            for row in self.db[term.source].values():
                if self.holds(term.where, row) is True and all(row[a] is not None for a in term.require_set):
                    found.add(tuple(row[a] for a in term.source_attrs))
            self._values[id(term)] = (term, frozenset(found))
        return self._values[id(term)][1]

    @staticmethod
    def _in(value, values) -> bool | None:
        if not values:
            return False
        if None in value:
            return None
        unknown = False
        for v in values:
            if any(a is not None and b is not None and a != b for a, b in zip(value, v)):
                continue
            if None in v:
                unknown = True
            else:
                return True
        return None if unknown else False

    def rows(self, restrictions: dict) -> set:
        return {(t, k) for t, r in restrictions.items() for k, row in self.db[t].items() if self.holds(r, row) is True}


# =============================================================================
# The planner selects the rows the specification defines
# =============================================================================

MODES = st.sampled_from(["cascade", "enforce", "ignore"])
DIRECTIONS = st.sampled_from(["down", "up"])
BOUNDS = st.one_of(st.none(), st.integers(0, 3))
SETTINGS = settings(
    max_examples=EXAMPLES, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large]
)


@SETTINGS
@given(st.data())
def test_plan_selects_the_rows_of_the_definitions(data):
    drawn = data.draw(schemas())
    schema = drawn.schema
    direction, mode, bound = data.draw(DIRECTIONS), data.draw(MODES), data.draw(BOUNDS)
    # "enforce" and "ignore" follow foreign keys alone, whatever master rows a part row names
    db = data.draw(databases(schema, consistent=mode == "cascade" or data.draw(st.booleans())))
    table = data.draw(st.sampled_from(schema.tables))
    condition = data.draw(conditions(table))

    ts = traversal_schema(schema)
    seeds = {t: False for t in schema.by_name_group(table.name)}
    seeds[table.name] = seed_term(table, condition)
    restrictions = plan(ts, seeds, direction, mode, bound, origins=[table.name])

    graph = RowGraph(schema, db)
    expected = graph.expand(seed_rows(schema, db, table.name, condition), direction, mode, bound)
    assert Evaluator(schema, db).rows(restrictions) == set(expected)
    assert set(restrictions) == node_set(schema, [table.name], direction, mode, bound)


@SETTINGS
@given(st.data())
def test_nested_expansions_and_operators(data):
    """A diagram seed, ``+``, ``*``, and ``-`` select the rows of the set operations on the definitions."""
    drawn = data.draw(schemas())
    schema = drawn.schema
    db = data.draw(databases(schema))
    ts = traversal_schema(schema)
    graph = RowGraph(schema, db)
    evaluator = Evaluator(schema, db)

    def expansion():
        table = data.draw(st.sampled_from(schema.tables))
        condition = data.draw(conditions(table))
        direction, mode = data.draw(DIRECTIONS), data.draw(MODES)
        seeds = {t: False for t in schema.by_name_group(table.name)}
        seeds[table.name] = seed_term(table, condition)
        restrictions = plan(ts, seeds, direction, mode, None, origins=[table.name])
        rows = graph.expand(seed_rows(schema, db, table.name, condition), direction, mode)
        return restrictions, set(rows), direction

    r1, rows1, _ = expansion()
    r2, rows2, _ = expansion()

    # a diagram seed: the expansion of the union of its nodes' rows
    direction = data.draw(DIRECTIONS)
    nested = plan(ts, r1, direction, "cascade")
    assert evaluator.rows(nested) == set(graph.expand(rows1, direction))

    union = {t: or_([r1.get(t, False), r2.get(t, False)]) for t in set(r1) | set(r2)}
    intersection = {t: and_([r1[t], r2[t]]) for t in set(r1) & set(r2)}
    diff = {t: difference(r1[t], r2.get(t, False)) for t in r1}
    assert evaluator.rows(union) == rows1 | rows2
    assert evaluator.rows(intersection) == rows1 & rows2
    assert evaluator.rows(diff) == rows1 - rows2


# =============================================================================
# How restrictions are built: hand-built shapes
# =============================================================================


def k_schema() -> Schema:
    """The K schema: Subject, Session, Trial in primary keys; Flag with a nullable secondary reference."""
    return Schema(
        [
            TableSpec("subject", ("subject_id",), ("species",)),
            TableSpec("session", ("subject_id", "session_id"), ("quality",)),
            TableSpec("trial", ("subject_id", "session_id", "trial_id")),
            TableSpec("flag", ("flag_id",), ("subject_id",)),
        ],
        [
            FK("session", "subject", {"subject_id": "subject_id"}),
            FK("trial", "session", {"subject_id": "subject_id", "session_id": "session_id"}),
            FK("flag", "subject", {"subject_id": "subject_id"}, nullable=True),
        ],
    )


def cond(table, sql, reads, renamable=True):
    return Cond(table, (sql,), None if reads is None else frozenset(reads), renamable)


def test_down_passes_a_condition_on_the_primary_key():
    ts = traversal_schema(k_schema())
    seed = cond("subject", "subject_id=1", {"subject_id"})
    r = plan(ts, {"subject": seed}, "down")
    assert r["session"] is seed and r["trial"] is seed  # passed unchanged, depth 0
    assert isinstance(r["flag"], InSub) and depth(r["flag"]) == 1  # nullable: always a subquery


def test_down_wraps_a_condition_on_other_attributes_once():
    ts = traversal_schema(k_schema())
    seed = cond("subject", "species='mouse'", {"species"})
    r = plan(ts, {"subject": seed}, "down")
    assert isinstance(r["session"], InSub) and depth(r["session"]) == 1
    assert r["trial"] is r["session"]  # the subquery reads session's primary key: passed on
    assert depth(r["flag"]) == 1


def test_down_never_passes_a_string_condition():
    ts = traversal_schema(k_schema())
    seed = cond("subject", "subject_id = 1", None, renamable=False)
    r = plan(ts, {"subject": seed}, "down")
    assert isinstance(r["session"], InSub) and r["session"].where is seed


def test_all_rows_propagate_down_along_required_foreign_keys():
    ts = traversal_schema(k_schema())
    r = plan(ts, {"subject": True}, "down")
    assert r["subject"] is True and r["session"] is True and r["trial"] is True
    flag = r["flag"]
    assert isinstance(flag, InSub) and flag.where is True  # the rows whose reference is set


def test_up_never_passes_and_skips_along_primary_keys():
    ts = traversal_schema(k_schema())
    seed = cond("trial", "trial_id=1", {"trial_id"})
    r = plan(ts, {"trial": seed}, "up")
    session, subject = r["session"], r["subject"]
    assert isinstance(session, InSub) and session.source == "trial" and depth(session) == 1
    assert isinstance(subject, InSub) and subject.source == "trial" and depth(subject) == 1  # session skipped
    up_from_all = plan(ts, {"session": True}, "up")
    assert up_from_all["subject"] is not True  # no upward term is True


def test_renamed_foreign_key_passes_renamed():
    schema = Schema(
        [TableSpec("neuron", ("neuron_id",)), TableSpec("synapse", ("pre", "post"))],
        [FK("synapse", "neuron", {"pre": "neuron_id"}), FK("synapse", "neuron", {"post": "neuron_id"})],
    )
    ts = traversal_schema(schema)
    seed = cond("neuron", "`neuron_id`=1", {"neuron_id"})
    r = plan(ts, {"neuron": seed}, "down")
    terms = r["synapse"].terms
    assert {t.rename for t in terms} == {(("pre", "neuron_id"),), (("post", "neuron_id"),)}
    assert all(isinstance(t, Passed) for t in terms)


def g1_schema() -> Schema:
    return Schema(
        [
            TableSpec("session", ("session_id",)),
            TableSpec("session__trial", ("session_id", "trial_id"), master="session"),
            TableSpec("review", ("session_id", "trial_id")),
        ],
        [
            FK("session__trial", "session", {"session_id": "session_id"}),
            FK("review", "session__trial", {"session_id": "session_id", "trial_id": "trial_id"}),
        ],
    )


def test_lift_and_reexpansion():
    ts = traversal_schema(g1_schema())
    seed = cond("session__trial", "trial_id=2", {"trial_id"})
    r = plan(ts, {"session__trial": seed}, "down")
    lift = r["session"]
    assert isinstance(lift, InSub) and lift.source == "session__trial" and lift.where is seed
    assert r["session__trial"] is lift  # re-expanded: the master's restriction, passed
    assert r["review"] is lift and depth(r["review"]) == 1
    # a part whose master holds all rows holds all rows; a lift is never True
    assert plan(ts, {"session": True}, "down")["session__trial"] is True
    assert plan(ts, {"session__trial": True}, "down")["session"] is not True


def g9_schema() -> Schema:
    """Session.Segment holds the master's key among its secondary attributes; Session.Score references it."""
    return Schema(
        [
            TableSpec("session", ("session_id",)),
            TableSpec("session__segment", ("segment_id",), ("session_id",), master="session"),
            TableSpec("session__score", ("segment_id", "score_id"), ("score",), master="session"),
        ],
        [
            FK("session__segment", "session", {"session_id": "session_id"}),
            FK("session__score", "session__segment", {"segment_id": "segment_id"}),
        ],
    )


def test_part_anchored_on_a_sibling_part():
    """A part reaches its master through the row of a sibling that holds the master's key among its secondary attributes."""
    schema = g9_schema()
    ts = traversal_schema(schema)
    assert ts.group_of["session__score"] == "session"
    assert ts.anchor["session__segment"] == ("session", (("session_id", "session_id"),))
    assert ts.anchor["session__score"] == ("session__segment", (("segment_id", "segment_id"),))
    assert "session__score" not in ts.carry and not ts.stray
    (fk,) = ts.fks_of("session__score")
    assert ts.is_free(fk)
    db = make_db(
        schema,
        {
            "session": [(1,), (2,)],
            "session__segment": [(10, 1), (11, 1), (20, 2)],
            "session__score": [(10, 1, 0), (11, 1, 0), (20, 1, 0)],
        },
    )
    evaluate = Evaluator(schema, db)
    seed = Cond("session__score", (repr(Condition("dict", "segment_id", 20)),), frozenset({"segment_id"}), True)
    rows = rows_by_table(evaluate.rows(plan(ts, {"session__score": seed}, "down")))
    assert rows == {"session": {(2,)}, "session__segment": {(20,)}, "session__score": {(20, 1)}}
    seed = Cond("session", (repr(Condition("dict", "session_id", 1)),), frozenset({"session_id"}), True)
    rows = rows_by_table(evaluate.rows(plan(ts, {"session": seed}, "down")))
    assert rows["session__segment"] == {(10,), (11,)} and rows["session__score"] == {(10, 1), (11, 1)}
    graph = RowGraph(schema, db)
    assert graph.master(("session__score", (20, 1))) == ("session", (2,))


def g9_both_schema() -> Schema:
    """As ``g9_schema``, with Session.Score referencing both Session.Segment and its master directly."""
    return Schema(
        [
            TableSpec("session", ("session_id",)),
            TableSpec("session__segment", ("segment_id",), ("session_id",), master="session"),
            TableSpec("session__score", ("segment_id", "session_id", "score_id"), ("score",), master="session"),
            TableSpec("rater", ("rater_id",)),
            TableSpec("rating", ("segment_id", "session_id", "score_id", "rater_id")),
        ],
        [
            FK("session__segment", "session", {"session_id": "session_id"}),
            FK("session__score", "session__segment", {"segment_id": "segment_id"}),
            FK("session__score", "session", {"session_id": "session_id"}),
            FK("rating", "session__score", {"segment_id": "segment_id", "session_id": "session_id", "score_id": "score_id"}),
            FK("rating", "rater", {"rater_id": "rater_id"}),
        ],
    )


def test_part_referencing_its_master_and_a_sibling():
    """A part that references its master directly is anchored on the master; its reference to a sibling is a step."""
    schema = g9_both_schema()
    ts = traversal_schema(schema)
    assert schema.anchor["session__score"] == ("session", {"session_id": "session_id"})
    assert ts.anchor["session__score"] == ("session", (("session_id", "session_id"),))
    assert ts.carry["session__score"] == {"session_id": "session_id"}
    assert not ts.stray
    # the reference to the master is on the route; the reference to the sibling is off it
    free = {fk.parent: ts.is_free(fk) for fk in ts.fks_of("session__score")}
    assert free == {"session": True, "session__segment": False}
    assert {fk.parent: schema.is_free(fk) for fk in schema.fks_of("session__score")} == free
    db = make_db(
        schema,
        {
            "session": [(1,), (2,)],
            "session__segment": [(10, 1), (11, 1), (20, 2)],
            "session__score": [(10, 1, 0, 0), (11, 1, 0, 0), (20, 2, 0, 0)],
            "rater": [(1,), (2,)],
            "rating": [(10, 1, 0, 1), (11, 1, 0, 2), (20, 2, 0, 1)],
        },
    )
    evaluate = Evaluator(schema, db)
    graph = RowGraph(schema, db)
    assert graph.master(("session__score", (20, 2, 0))) == ("session", (2,))
    # the lift goes straight to the master; the re-expansion brings the whole instance
    seed = Cond("session__score", (repr(Condition("dict", "segment_id", 20)),), frozenset({"segment_id"}), True)
    rows = rows_by_table(evaluate.rows(plan(ts, {"session__score": seed}, "down")))
    assert rows["session"] == {(2,)} and rows["session__segment"] == {(20,)}
    assert rows["session__score"] == {(20, 2, 0)} and rows["rating"] == {(20, 2, 0, 1)}
    seed = Cond("session", (repr(Condition("dict", "session_id", 1)),), frozenset({"session_id"}), True)
    rows = rows_by_table(evaluate.rows(plan(ts, {"session": seed}, "down")))
    assert rows["session__segment"] == {(10,), (11,)} and rows["session__score"] == {(10, 1, 0), (11, 1, 0)}
    # each mode and direction selects the rows the specification defines
    for table in ("session", "session__segment", "session__score", "rater"):
        for value in (1, 2, 10, 20):
            attr = schema.table(table).pk[0]
            condition = Condition("dict", attr, value)
            for direction in ("down", "up"):
                for mode in ("cascade", "enforce", "ignore"):
                    seeds = {t: False for t in schema.by_name_group(table)}
                    seeds[table] = seed_term(schema.table(table), condition)
                    restrictions = plan(ts, seeds, direction, mode, None, origins=[table])
                    expected = graph.expand(seed_rows(schema, db, table, condition), direction, mode, None)
                    assert evaluate.rows(restrictions) == set(expected), (table, value, direction, mode)


def test_part_naming_two_master_rows():
    """
    A score whose segment belongs to another session than the one it names directly.

    The reference to the segment is off the score's route, so "enforce" and
    "ignore" reach the score through it as a step, not inside the instance, and
    the score's own session is not held: the expansion splits session 1.
    """
    schema = g9_both_schema()
    ts = traversal_schema(schema)
    db = make_db(
        schema,
        {
            "session": [(1,), (2,)],
            "session__segment": [(10, 1), (20, 2)],
            "session__score": [(20, 1, 0, 0), (10, 1, 0, 0)],
            "rater": [],
            "rating": [],
        },
    )
    evaluate = Evaluator(schema, db)
    graph = RowGraph(schema, db)
    assert graph.master(("session__score", (20, 1, 0))) == ("session", (1,))
    seed = Cond("session", (repr(Condition("dict", "session_id", 2)),), frozenset({"session_id"}), True)
    for mode in ("enforce", "ignore"):
        rows = rows_by_table(evaluate.rows(plan(ts, {"session": seed}, "down", mode)))
        assert rows == {"session": {(2,)}, "session__segment": {(20,)}, "session__score": {(20, 1, 0)}}
        assert graph.splits(evaluate.rows(plan(ts, {"session": seed}, "down", mode)), "down")
        # one step reaches the segment's score; none reaches only the session's own instance
        for bound, expected in ((0, {"session": {(2,)}, "session__segment": {(20,)}}), (1, rows)):
            got = rows_by_table(evaluate.rows(plan(ts, {"session": seed}, "down", mode, bound)))
            assert got == expected
            assert evaluate.rows(plan(ts, {"session": seed}, "down", mode, bound)) == graph.expand(
                seed_rows(schema, db, "session", Condition("dict", "session_id", 2)), "down", mode, bound
            )


def test_sibling_with_master_anchor_beside_direct_reference_is_stray():
    """
    G8 beside -> master: a part references its master directly and a sibling that maps the master's key elsewhere.

    The sibling's route gives the master as the anchor, under ``m_id``, so the
    reference disagrees with the direct one: it is stray, as for a part declared
    before DataJoint 2.4, and "cascade" refuses it.
    """
    schema = Schema(
        [
            TableSpec("session", ("session_id",)),
            TableSpec("session__alias", ("m_id", "alias_id"), master="session"),
            TableSpec("session__bad", ("session_id", "m_id", "alias_id"), master="session"),
        ],
        [
            FK("session__alias", "session", {"m_id": "session_id"}),
            FK("session__bad", "session", {"session_id": "session_id"}),
            FK("session__bad", "session__alias", {"m_id": "m_id", "alias_id": "alias_id"}),
        ],
    )
    ts = traversal_schema(schema)
    (stray,) = ts.stray
    assert (stray.child, stray.parent) == ("session__bad", "session__alias")
    assert not ts.is_free(stray) and not schema.is_free(FK("session__bad", "session__alias", dict(stray.attr_map)))
    seed = Cond("session", (repr(Condition("dict", "session_id", 2)),), frozenset({"session_id"}), True)
    with pytest.raises(DataJointError, match="cascade"):
        plan(ts, {"session": seed}, "down", "cascade")


def test_enforce_and_ignore_follow_foreign_keys_only():
    ts = traversal_schema(g1_schema())
    seed = cond("session__trial", "trial_id=2", {"trial_id"})
    r = plan(ts, {"session__trial": seed, "session": False}, "down", "ignore")
    assert r["session"] is False and r["session__trial"] is seed and r["review"] is seed


def test_boolean_simplification():
    a = cond("t", "a=1", {"a"})
    assert or_([a, True]) is True and or_([a, False]) is a and or_([]) is False
    assert and_([a, True]) is a and and_([a, False]) is False
    assert difference(a, True) is False and difference(True, False) is True
    assert difference(a, False) is a
    assert isinstance(difference(True, a), IsNotTrue)


def test_group_cycle_raises():
    schema = Schema(
        [
            TableSpec("m", ("m_id",)),
            TableSpec("x", ("m_id", "x_id")),
            TableSpec("m__p", ("m_id", "p_id"), ("x_m", "x_x"), master="m"),
        ],
        [
            FK("x", "m", {"m_id": "m_id"}),
            FK("m__p", "m", {"m_id": "m_id"}),
            FK("m__p", "x", {"x_m": "m_id", "x_x": "x_id"}),
        ],
    )
    with pytest.raises(DataJointError, match="cycle"):
        plan(traversal_schema(schema), {"m": True}, "down")


def test_k_rows():
    """The K schema's worked example: subjects 1 and 3 are mice."""
    schema = k_schema()
    db = make_db(
        schema,
        {
            "subject": [(1, "mouse"), (2, "rat"), (3, "mouse"), (4, "rat")],
            "session": [(1, 1, 0), (1, 2, 1), (2, 1, 1), (3, 1, 0)],
            "trial": [(1, 1, 1), (1, 2, 1), (2, 1, 1), (3, 1, 1)],
            "flag": [(1, 1), (2, 3), (3, None)],
        },
    )
    ts = traversal_schema(schema)
    seed = Cond("subject", (repr(Condition("dict", "species", "mouse")),), frozenset({"species"}), True)
    rows = rows_by_table(Evaluator(schema, db).rows(plan(ts, {"subject": seed}, "down")))
    assert rows["subject"] == {(1,), (3,)}
    assert rows["session"] == {(1, 1), (1, 2), (3, 1)}
    assert rows["flag"] == {(1,), (2,)}
    up = rows_by_table(Evaluator(schema, db).rows(plan(ts, {"session": True}, "up")))
    assert up["subject"] == {(1,), (2,), (3,)}  # not subject 4, which has no sessions


def test_skip_after_a_nullable_reference_requires_every_attribute_set():
    """S3 with no direct reference to Subject: a session whose surgery is NULL reaches no subject."""
    schema = Schema(
        [
            TableSpec("subject", ("subject_id",)),
            TableSpec("surgery", ("subject_id", "surgery_id")),
            TableSpec("session", ("subject_id", "session_id"), ("surgery_id",)),
        ],
        [
            FK("surgery", "subject", {"subject_id": "subject_id"}),
            FK("session", "surgery", {"subject_id": "subject_id", "surgery_id": "surgery_id"}, nullable=True),
        ],
    )
    db = make_db(
        schema,
        {
            "subject": [(1,), (2,)],
            "surgery": [(1, 1)],
            "session": [(1, 1, 1), (2, 1, None)],
        },
    )
    ts = traversal_schema(schema)
    restrictions = plan(ts, {"session": True}, "up")
    subject = restrictions["subject"]
    assert isinstance(subject, InSub) and subject.source == "session"  # surgery is skipped
    rows = rows_by_table(Evaluator(schema, db).rows(restrictions))
    assert rows["subject"] == {(1,)}
    assert rows["surgery"] == {(1, 1)}


# =============================================================================
# A part declared before 2.4 with a second, renamed reference to its master
# =============================================================================


def _legacy_link_schema(renamed: str) -> TraversalSchema:
    """Session with a part Link that references its master twice: as ``-> master`` and under ``renamed``."""
    return TraversalSchema(
        [
            TableInfo("session", ("session_id",)),
            TableInfo("session__link", ("link_id", "session_id"), master="session"),
        ],
        sorted(
            [
                ForeignKey("session__link", "session", (("session_id", "session_id"),)),
                ForeignKey("session__link", "session", ((renamed, "session_id"),)),
            ],
            key=lambda fk: (fk.child, fk.parent, fk.attr_map),
        ),
    )


@pytest.mark.parametrize("renamed", ["other_session", "zz_session"])
def test_legacy_second_reference_to_master(renamed):
    """The unrenamed reference is the chain; the renamed one is not free, and "cascade" refuses the group."""
    ts = _legacy_link_schema(renamed)
    assert ts.carry["session__link"] == {"session_id": "session_id"}
    (stray,) = ts.stray
    assert stray.attr_map == ((renamed, "session_id"),) and not ts.is_free(stray)
    seed = cond("session", "session_id=1", {"session_id"})
    with pytest.raises(DataJointError, match="cannot keep entity instances whole"):
        plan(ts, {"session": seed}, "down")
    # following foreign keys alone, the link rows that reference session 1 under the renamed key are reached
    r = plan(ts, {"session": seed}, "down", "enforce")
    terms = r["session__link"].terms
    assert {t.rename if isinstance(t, Passed) else None for t in terms} == {((renamed, "session_id"),), None}
