"""
The SQL engine of ``Diagram.expand`` agrees with the reference model.

Random valid schemas are declared in the database and filled with random rows
that satisfy referential integrity. For random seeds, directions, modes, and
bounds, the rows each node of the expanded diagram holds in the database must
equal the rows the specification defines (``tests/unit/expand_model.py``), and
``part_integrity="enforce"`` must raise exactly when the model's rows split an
entity instance. The number of examples is capped, since each declares a schema;
set ``DJ_EXPAND_DB_EXAMPLES`` for a longer run.
"""

from __future__ import annotations

import itertools
import os
import time

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import datajoint as dj
from datajoint.errors import DataJointError

from tests.unit.expand_model import RowGraph, node_set
from tests.unit.expand_strategies import conditions, databases, declare, insert, schemas, seed_rows

EXAMPLES = int(os.environ.get("DJ_EXPAND_DB_EXAMPLES", "12"))
_counter = itertools.count()


def _rows(diagram, classes, schema):
    """The rows each node of ``diagram`` holds, as primary-key tuples, keyed by model table name."""
    names = {cls.full_table_name: name for name, cls in classes.items()}
    result = {}
    for full_name in diagram.tables:
        name = names[full_name]
        pk = schema.table(name).pk
        result[name] = {tuple(row[a] for a in pk) for row in diagram[classes[name]].keys()}
    return result


def _expected(schema, rows, nodes):
    result = {name: set() for name in nodes}
    for t, k in rows:
        result[t].add(k)
    return result


@settings(
    max_examples=EXAMPLES,
    deadline=None,
    derandomize=True,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow, HealthCheck.data_too_large],
)
@given(data=st.data())
def test_engine_agrees_with_the_model(connection_by_backend, db_creds_by_backend, data):
    drawn = data.draw(schemas(max_tables=4, declarable=True))
    schema = drawn.schema
    # "enforce" and "ignore" follow foreign keys alone, whatever master rows a part row names
    consistent = data.draw(st.booleans())
    db = data.draw(databases(schema, consistent=consistent))
    backend = db_creds_by_backend["backend"]
    name = f"djtest_expand_{backend}_{str(int(time.time() * 1000))[-7:]}_{next(_counter)}"
    schema_obj = dj.Schema(name, connection=connection_by_backend)
    try:
        classes = declare(drawn, schema_obj, dj)
        insert(db, schema, classes)
        graph = RowGraph(schema, db)
        for _ in range(3):
            table = data.draw(st.sampled_from(schema.tables))
            condition = data.draw(conditions(table))
            direction = data.draw(st.sampled_from(["down", "up"]))
            mode = data.draw(st.sampled_from(["cascade", "enforce", "ignore"] if consistent else ["enforce", "ignore"]))
            bound = data.draw(st.one_of(st.none(), st.integers(0, 2)))
            seed = condition.restrict(classes[table.name])
            seed_set = seed_rows(schema, db, table.name, condition)
            rows = graph.expand(seed_set, direction, mode, bound)
            nodes = node_set(schema, [table.name], direction, mode, bound)
            if mode == "enforce" and graph.splits(rows, direction if bound is None else "both"):
                try:
                    dj.Diagram.expand(seed, direction, part_integrity=mode, max_steps=bound)
                except DataJointError:
                    continue
                raise AssertionError("enforce did not raise on a split entity instance")
            diagram = dj.Diagram.expand(seed, direction, part_integrity=mode, max_steps=bound)
            assert _rows(diagram, classes, schema) == _expected(schema, rows, nodes)

            # a nested expansion, from the expanded diagram as the seed
            if bound is None and mode != "enforce" and consistent:
                outer = data.draw(st.sampled_from(["down", "up"]))
                nested = dj.Diagram.expand(diagram, outer)
                nested_rows = graph.expand(rows, outer)
                nested_nodes = set(nodes)
                for t in nodes:
                    nested_nodes |= node_set(schema, [t], outer, "cascade")
                assert set(_rows(nested, classes, schema)) <= nested_nodes
                got = {(t, k) for t, keys in _rows(nested, classes, schema).items() for k in keys}
                assert got == set(nested_rows)
    finally:
        schema_obj.drop(prompt=False)
