"""
Cascade seeds and projections (#1784, #1797).

A projection is a query expression, not a table, so it is not a cascade or
trace seed: it raises a ``DataJointError`` that says to restrict the table.
The cases from #1784, a ``dj.Top`` seed and a seed restricted by a subquery,
are covered with restricted-table seeds, which are replaced by the primary
keys they select.
"""

import time

import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    name = f"djtest_renamed_seed_{backend}_{str(int(time.time() * 1000))[-8:]}"[:64]
    schema = dj.Schema(name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.is_connected:
        schema.drop(prompt=False)


@pytest.fixture
def parent_child(schema_by_backend):
    @schema_by_backend
    class Parent(dj.Manual):
        definition = """
        subject : varchar(16)
        ---
        notes : varchar(8)
        """

    @schema_by_backend
    class Child(dj.Manual):
        definition = """
        -> Parent
        trial : int32
        ---
        notes : varchar(8)
        """

    Parent.insert([("a", "1"), ("w", "1"), ("z", "1")])
    Child.insert([("a", 1, "1"), ("w", 1, "1"), ("z", 1, "1")])
    return Parent, Child


PROJECTION_SEEDS = {
    "proj": lambda P: P.proj(),
    "renamed": lambda P: P.proj(sid="subject"),
    "top": lambda P: P.proj(sid="subject") & dj.Top(1),
    "top_order_by_new_name": lambda P: P.proj(sid="subject") & dj.Top(1, order_by="sid DESC"),
    "top_with_computed_attr": lambda P: P.proj(sid="subject", n="notes") & dj.Top(1),
    "restrict_then_rename_then_top": lambda P: (P & "subject > 'b'").proj(sid="subject") & dj.Top(1),
    "top_then_proj": lambda P: (P & dj.Top(1, order_by="subject DESC")).proj(),
}

TABLE_SEEDS = {
    "top": lambda P: P & dj.Top(1),
    "top_order_by": lambda P: P & dj.Top(1, order_by="subject DESC"),
    "restrict_then_top": lambda P: P & "subject > 'b'" & dj.Top(1),
}


@pytest.mark.parametrize("seed_name", list(PROJECTION_SEEDS))
def test_projection_seed_raises(parent_child, seed_name):
    Parent, Child = parent_child
    seed = PROJECTION_SEEDS[seed_name](Parent)
    for direction in ("down", "up"):
        with pytest.raises(DataJointError, match="Restrict the table itself"):
            dj.Diagram.expand(seed, direction)
    for build in (dj.Diagram, lambda s: dj.Diagram(Parent) + s, lambda s: dj.Diagram(Parent) - s):
        with pytest.raises(DataJointError, match="Restrict the table itself"):
            build(seed)
    assert not hasattr(seed, "delete")
    assert len(Parent()) == 3 and len(Child()) == 3


def test_seed_restricted_by_subquery(parent_child):
    """A seed restricted by another query takes the keys path without dj.Top."""
    Parent, Child = parent_child
    seed = Parent & (Child & {"subject": "a"}).proj()
    assert isinstance(seed, Parent)
    assert seed._top is None
    assert len(seed) == 1

    counts = seed.cascade(part_integrity="enforce").counts()
    assert sorted(counts.values()) == [1, 1], counts

    seed.delete(prompt=False)
    assert sorted(Parent.to_arrays("subject").tolist()) == ["w", "z"]
    assert len(Child()) == 2


@pytest.mark.parametrize("seed_name", list(TABLE_SEEDS))
def test_top_seed_selects_only_its_rows(parent_child, seed_name):
    Parent, Child = parent_child
    seed = TABLE_SEEDS[seed_name](Parent)
    assert isinstance(seed, Parent)
    assert len(seed) == 1
    selected = seed.keys()[0]["subject"]

    counts = seed.cascade(part_integrity="enforce").counts()
    assert sorted(counts.values()) == [1, 1], counts

    seed.delete(prompt=False)
    assert sorted(Parent.to_arrays("subject").tolist()) == sorted({"a", "w", "z"} - {selected})
    assert len(Child()) == 2


def test_top_seed_with_no_rows(parent_child):
    Parent, Child = parent_child
    seed = Parent & "subject = 'none'" & dj.Top(1)
    assert len(seed) == 0
    assert all(n == 0 for n in seed.cascade(part_integrity="enforce").counts().values())
    assert len(Parent()) == 3 and len(Child()) == 3
