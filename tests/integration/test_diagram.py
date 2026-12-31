import re

import pytest as _pytest

import datajoint as dj

from tests.schema_simple import LOCALS_SIMPLE, A, B, D, E, G, L, IdB, IdD, Profile, Website


def test_master_part_entity_cluster(schema_simp):
    """A master and its parts render inside a nested entity cluster, and part
    labels drop the master prefix (#1532): `B.C` shows as `C`."""
    if not dj.diagram.diagram_active:
        _pytest.skip("networkx/pydot not available")
    svg = dj.Diagram(schema_simp, context=LOCALS_SIMPLE).make_dot().create_svg().decode()
    assert "cluster_entity_" in svg, "a master with parts should get a nested entity cluster"
    texts = re.findall(r"<text[^>]*>([^<]+)</text>", svg)
    assert "C" in texts, "part B.C should display as 'C' (master prefix dropped)"
    assert "B.C" not in texts, "the part label must not include the master prefix"


def test_decorator(schema_simp):
    assert issubclass(A, dj.Lookup)
    assert not issubclass(A, dj.Part)
    assert B.database == schema_simp.database
    assert issubclass(B.C, dj.Part)
    assert B.C.database == schema_simp.database
    assert B.C.master is B and E.F.master is E


def test_dependencies(schema_simp):
    deps = schema_simp.connection.dependencies
    deps.load()
    assert all(cls.full_table_name in deps for cls in (A, B, B.C, D, E, E.F, L))
    assert set(A().children()) == set([B.full_table_name, D.full_table_name])
    assert set(D().parents(primary=True)) == set([A.full_table_name, IdD.full_table_name])
    assert set(D().parents(primary=False)) == set([L.full_table_name])
    assert set(deps.descendants(L.full_table_name)).issubset(cls.full_table_name for cls in (L, D, E, E.F, E.G, E.H, E.M, G))


def test_diagram(schema_simp):
    assert dj.diagram.diagram_active, "Failed to import networkx and pydot"
    diagram = dj.Diagram(schema_simp, context=LOCALS_SIMPLE)
    graph = diagram._make_graph()
    assert set(cls.__name__ for cls in (A, B, D, E, L)).issubset(graph.nodes())


def _names(*classes):
    return {cls.full_table_name for cls in classes}


def test_diagram_algebra(schema_simp):
    """+ and * combine the nodes of two diagrams; - keeps the left nodes; remove() takes out whole groups."""
    diag0 = dj.Diagram(B)
    diag1 = dj.Diagram.expand(B, "down", max_steps=3)
    diag2 = dj.Diagram.expand(E, "up", max_steps=3)
    diag3 = diag1 * diag2
    diag4 = (diag0 + E).remove(B)
    diag5 = dj.Diagram(schema_simp, context=LOCALS_SIMPLE) - B
    assert set(diag0.tables) == _names(B, B.C)  # a table comes with its whole group
    assert set(diag1.tables) == _names(B, B.C, E, E.F, E.G, E.H, E.M, G)
    assert set(diag2.tables) == _names(A, IdB, B, B.C, IdD, D, E, E.F, E.G, E.H, E.M, L)
    assert set(diag3.tables) == _names(B, B.C, E, E.F, E.G, E.H, E.M)
    assert set(diag4.tables) == _names(E, E.F, E.G, E.H, E.M)
    # - acts on rows only: B stays a node, holding no rows
    assert B.full_table_name in diag5.tables
    assert diag5._restrictions[B.full_table_name] is False
    assert diag5._restrictions[A.full_table_name] is True
    for number in (1, 0, True, 2.5):
        with _pytest.raises(dj.DataJointError, match="removed in DataJoint 2.4|is not defined"):
            diag0 + number
        with _pytest.raises(dj.DataJointError, match="removed in DataJoint 2.4|is not defined"):
            diag0 - number
    with _pytest.raises(dj.DataJointError, match=r'dj.Diagram.expand\(<diagram>, "down", max_steps=3\)'):
        diag0 + 3
    with _pytest.raises(dj.DataJointError, match=r'dj.Diagram.expand\(<diagram>, "up", max_steps=3\)'):
        diag0 - 3


def test_repr_svg(schema_adv):
    diagram = dj.Diagram(schema_adv, context=dict())
    svg = diagram._repr_svg_()
    assert svg.startswith("<svg") and svg.endswith("svg>")


def test_make_image(schema_simp):
    diagram = dj.Diagram(schema_simp, context=dict())
    img = diagram.make_image()
    assert img.ndim == 3 and img.shape[2] in (3, 4)


def test_part_table_parsing(schema_simp):
    # https://github.com/datajoint/datajoint-python/issues/882
    diagram = dj.Diagram(schema_simp, context=LOCALS_SIMPLE)
    graph = diagram._make_graph()
    assert "OutfitLaunch" in graph.nodes()
    assert "OutfitLaunch.OutfitPiece" in graph.nodes()


# --- prune() tests ---


@_pytest.fixture
def schema_simp_pop(schema_simp):
    """Populate the simple schema for prune tests."""
    Profile().delete()
    Website().delete()
    G().delete()
    E().delete()
    D().delete()
    B().delete()
    L().delete()
    A().delete()

    A().insert(A.contents, skip_duplicates=True)
    L().insert(L.contents, skip_duplicates=True)
    B().populate()
    D().populate()
    E().populate()
    G().populate()
    yield schema_simp


def test_prune_unrestricted(schema_simp_pop):
    """Prune on a schema diagram removes the empty tables."""
    diag = dj.Diagram(schema_simp_pop, context=LOCALS_SIMPLE)
    original_count = len(diag.tables)
    pruned = diag.prune()

    # Populated tables (A, L, B, B.C, D, E, E.F, G, etc.) should survive
    for cls in (A, B, D, E, L):
        assert cls.full_table_name in pruned.tables, f"{cls.__name__} should not be pruned"

    # Empty tables like Profile should be removed
    assert Profile.full_table_name not in pruned.tables, "empty Profile should be pruned"

    # Pruned diagram should have fewer nodes
    assert len(pruned.tables) < original_count


def test_prune_after_expand(schema_simp_pop):
    """Prune removes the nodes that hold no rows, keeping a master while one of its parts holds rows."""
    expanded = dj.Diagram.expand(A & "id_a=0", "down")
    counts = expanded.counts()

    pruned = expanded.prune()
    pruned_counts = pruned.counts()

    for table, count in pruned_counts.items():
        parts = [t for t in pruned_counts if dj.dependencies.extract_master(t) == table]
        assert count > 0 or any(pruned_counts[p] for p in parts), f"{table} holds no rows but was not pruned"
    for table, count in counts.items():
        if count == 0 and not any(counts[p] for p in counts if dj.dependencies.extract_master(p) == table):
            assert table not in pruned.tables, f"{table} had 0 rows but was not pruned"
    # a part never appears without its master
    for table in pruned.tables:
        master = dj.dependencies.extract_master(table)
        assert master is None or master in pruned.tables


def test_prune_on_cascade_is_not_closed_downward(schema_simp_pop):
    """prune() applies to a cascade; its result is neither closed downward nor closed upward."""
    cascaded = (A & "id_a=0").cascade()
    assert cascaded.is_closed("down")
    pruned = cascaded.prune()
    assert not pruned.is_closed("down") and not pruned.is_closed("up")


def test_prune_idempotent(schema_simp_pop):
    """Pruning twice gives the same result."""
    expanded = dj.Diagram.expand(A & "id_a=0", "down")
    pruned_once = expanded.prune()
    pruned_twice = pruned_once.prune()
    assert pruned_once.tables == pruned_twice.tables


def test_prune_then_intersect(schema_simp_pop):
    """A pruned diagram combines with others like any diagram."""
    pruned = dj.Diagram.expand(A & "id_a < 5", "down").prune()
    further = pruned * dj.Diagram.expand(A & "id_a=0", "down")
    counts = further.counts()
    pruned_counts = pruned.counts()
    for table in counts:
        assert counts[table] <= pruned_counts.get(table, 0)
