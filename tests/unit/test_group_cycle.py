"""group_cycle finds the cycle of master-part groups that a new part would close."""

import networkx as nx

from datajoint.dependencies import group_cycle


def _graph(*edges):
    graph = nx.MultiDiGraph()
    for parent, child in edges:
        graph.add_edge(parent, child)
    return graph


S, A = "`s`.`session`", "`s`.`analysis`"


def test_reference_to_descendant_of_master_closes_cycle():
    graph = _graph((S, A))
    assert group_cycle(graph, "`s`.`session__summary`", [A]) == [S, A, "`s`.`session__summary`", S]


def test_reference_to_unrelated_table_closes_no_cycle():
    graph = _graph((S, A), ("`s`.`stimulus`", A))
    assert group_cycle(graph, "`s`.`session__trial`", ["`s`.`stimulus`"]) is None


def test_reference_to_own_group_is_not_checked():
    graph = _graph((S, "`s`.`session__unit`"))
    assert group_cycle(graph, "`s`.`session__spike`", [S, "`s`.`session__unit`"]) is None


def test_cycle_through_another_group():
    """Rig's part references a part of Animal, whose part references Rig."""
    rig, animal, animal_rig = "`s`.`rig`", "`s`.`animal`", "`s`.`animal__rig`"
    graph = _graph((rig, animal_rig), (animal, animal_rig))
    cycle = group_cycle(graph, "`s`.`rig__animal`", [animal_rig])
    assert cycle == [rig, animal_rig, "`s`.`rig__animal`", rig]


def test_cycle_reached_through_a_part_of_an_intermediate_master():
    """Session -> Other.Part, Other -> X; a part of Session referencing X closes a cycle."""
    other, other_part, x = "`s`.`other`", "`s`.`other__part`", "`s`.`x`"
    graph = _graph((other, other_part), (S, other_part), (other, x))
    cycle = group_cycle(graph, "`s`.`session__p`", [x])
    assert cycle[0] == S and cycle[-2:] == ["`s`.`session__p`", S]
    assert x in cycle and other in cycle
