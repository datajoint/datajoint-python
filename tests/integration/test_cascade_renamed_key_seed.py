"""
A cascade seed from a projection that renames primary-key attributes (#1784).

A ``dj.Top`` seed, or one restricted by a subquery, is replaced by the primary
keys it selects. Those keys must name the table's own columns, not the
projection's new names.
"""

import time

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    name = f"djtest_renamed_seed_{backend}_{str(int(time.time() * 1000))[-8:]}"[:64]
    quote = connection_by_backend.adapter.quote_identifier
    schema = dj.Schema(name, connection=connection_by_backend)
    yield schema
    if connection_by_backend.is_connected:
        connection_by_backend.query(f"DROP DATABASE IF EXISTS {quote(name)}")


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


SEEDS = {
    "top": lambda P: P.proj(sid="subject") & dj.Top(1),
    "top_order_by_new_name": lambda P: P.proj(sid="subject") & dj.Top(1, order_by="sid DESC"),
    "top_with_computed_attr": lambda P: P.proj(sid="subject", n="notes") & dj.Top(1),
    "restrict_then_rename_then_top": lambda P: (P & "subject > 'b'").proj(sid="subject") & dj.Top(1),
}


def test_renamed_key_seed_restricted_by_subquery(parent_child):
    """A seed restricted by another query takes the keys path without dj.Top."""
    Parent, Child = parent_child
    seed = (Parent & (Child & {"subject": "a"}).proj()).proj(sid="subject")
    assert seed._top is None
    assert len(seed) == 1

    counts = dj.Diagram.cascade(seed).counts()
    assert sorted(counts.values()) == [1, 1], counts

    seed.delete(prompt=False)
    assert sorted(Parent.to_arrays("subject").tolist()) == ["w", "z"]
    assert len(Child()) == 2


@pytest.mark.parametrize("seed_name", list(SEEDS))
def test_renamed_key_seed_selects_only_its_rows(parent_child, seed_name):
    Parent, Child = parent_child
    seed = SEEDS[seed_name](Parent)
    assert len(seed) == 1
    selected = seed.keys()[0]["sid"]

    counts = dj.Diagram.cascade(seed).counts()
    assert sorted(counts.values()) == [1, 1], counts

    seed.delete(prompt=False)
    assert sorted(Parent.to_arrays("subject").tolist()) == sorted({"a", "w", "z"} - {selected})
    assert len(Child()) == 2


def test_renamed_key_seed_with_no_rows(parent_child):
    Parent, Child = parent_child
    seed = (Parent & "subject = 'none'").proj(sid="subject") & dj.Top(1)
    assert len(seed) == 0
    assert all(n == 0 for n in dj.Diagram.cascade(seed).counts().values())
    assert len(Parent()) == 3 and len(Child()) == 3
