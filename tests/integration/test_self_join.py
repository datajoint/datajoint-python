"""A join of two queries on the same table gives the rows of both, without renaming."""

import pytest

import datajoint as dj

MARKERS = [(1, 1), (1, 2), (2, 1), (3, 5)]
NOTES = [(1, 1, "a"), (1, 2, None), (2, 1, "c")]


@pytest.fixture
def lab(connection_by_backend, prefix):
    schema = dj.Schema(f"{prefix}_self_join_{connection_by_backend.adapter.backend}", connection=connection_by_backend)

    @schema
    class Subject(dj.Manual):
        definition = """
        subject_id : int32
        """

    @schema
    class Marker(dj.Manual):
        definition = """
        -> Subject
        marker : int32
        """

    @schema
    class Note(dj.Manual):
        definition = """
        -> Marker
        ---
        note = null : varchar(10)
        """

    @schema
    class Setting(dj.Lookup):
        definition = """
        ---
        rate : int32
        """
        contents = [{"rate": 7}]

    Subject.insert([(i,) for i in (1, 2, 3)])
    Marker.insert(MARKERS)
    Note.insert(NOTES)
    yield dict(Subject=Subject, Marker=Marker, Note=Note, Setting=Setting)
    schema.drop(prompt=False)


def _rows(query, *names):
    names = names or ("subject_id", "marker")
    return sorted(tuple(row[name] for name in names) for row in query.to_dicts())


# each restriction of Marker, with the rows it selects
RESTRICTIONS = {
    "none": (lambda t: True, lambda s, m: True),
    "string": (lambda t: "subject_id = 1", lambda s, m: s == 1),
    "string on both": (lambda t: "marker = 1 AND subject_id < 3", lambda s, m: m == 1 and s < 3),
    "dict": (lambda t: {"marker": 1}, lambda s, m: m == 1),
    "list": (lambda t: [{"subject_id": 1, "marker": 2}, "subject_id = 3"], lambda s, m: (s, m) == (1, 2) or s == 3),
    "query": (lambda t: t["Note"] & "note IS NOT NULL", lambda s, m: (s, m) in {(1, 1), (2, 1)}),
    "not a query": (lambda t: dj.Not(t["Note"]), lambda s, m: (s, m) == (3, 5)),
    "itself": (lambda t: t["Marker"] & "marker = 1", lambda s, m: m == 1),
}


@pytest.mark.parametrize("right", RESTRICTIONS)
@pytest.mark.parametrize("left", RESTRICTIONS)
def test_restrictions_of_one_table(lab, left, right):
    Marker = lab["Marker"]
    (cond1, keep1), (cond2, keep2) = RESTRICTIONS[left], RESTRICTIONS[right]
    joined = (Marker & cond1(lab)) * (Marker & cond2(lab))
    expected = [row for row in MARKERS if keep1(*row) and keep2(*row)]
    assert joined.primary_key == ["subject_id", "marker"]
    assert _rows(joined) == expected
    assert len(joined) == len(expected) and bool(joined) == bool(expected)


def test_operators_on_a_self_join(lab):
    Subject, Marker, Note = lab["Subject"], lab["Marker"], lab["Note"]
    joined = (Marker & "subject_id = 1") * (Marker & "marker = 1")
    assert _rows(joined & "marker = 1") == [(1, 1)]
    assert _rows(joined - "marker = 1") == []
    assert _rows(Marker & joined) == [(1, 1)]
    assert _rows(Marker - joined) == [(1, 2), (2, 1), (3, 5)]
    assert _rows(joined.proj(m="marker"), "subject_id", "m") == [(1, 1)]
    assert _rows(joined * Note, "subject_id", "marker", "note") == [(1, 1, "a")]
    assert _rows(joined * Subject * Marker) == [(1, 1)]
    assert _rows(Marker * Marker * Marker) == MARKERS
    assert _rows(Marker * Subject * (Marker & "marker = 1")) == [(1, 1), (2, 1)]
    assert _rows((Marker & "marker = 1") * (Marker * Subject)) == [(1, 1), (2, 1)]
    assert _rows(Subject.aggr(Marker * Marker, n="count(*)"), "subject_id", "n") == [(1, 2), (2, 1), (3, 1)]
    assert _rows(joined + (Marker & "subject_id = 3")) == [(1, 1), (3, 5)]


def test_self_join_of_a_table_with_secondary_attributes(lab):
    Note = lab["Note"]
    joined = Note * (Note & "note IS NOT NULL").proj()
    assert _rows(joined, "subject_id", "marker", "note") == [(1, 1, "a"), (2, 1, "c")]
    joined = (Note & "note = 'a'").proj() * Note
    assert _rows(joined, "subject_id", "marker", "note") == [(1, 1, "a")]
    # each operand has its own copy of the secondary attribute under another name
    joined = Note.proj(first="note") * (Note & "marker = 1").proj(second="note")
    assert _rows(joined, "subject_id", "marker", "first", "second") == [(1, 1, "a", "a"), (2, 1, "c", "c")]


def test_extend_and_aggr_by_the_same_table(lab):
    Marker = lab["Marker"]
    assert _rows(Marker.extend(Marker & "marker = 1")) == MARKERS
    counts = Marker.aggr(Marker & "marker = 1", exclude_nonmatching=True, n="count(*)")
    assert _rows(counts, "subject_id", "marker", "n") == [(1, 1, 1), (2, 1, 1)]


def test_limited_operands(lab):
    Marker = lab["Marker"]
    first = Marker & dj.Top(limit=2, order_by="KEY")
    assert _rows(first * Marker) == _rows(Marker * first) == [(1, 1), (1, 2)]
    assert _rows(first * first) == [(1, 1), (1, 2)]


def test_free_table_given_an_unquoted_name(lab):
    Marker = lab["Marker"]
    free = dj.FreeTable(Marker.connection, f"{Marker.database}.{Marker.table_name}")
    assert _rows(free) == MARKERS
    assert _rows(free * (Marker & "marker = 1")) == _rows((Marker & "marker = 1") * free) == [(1, 1), (2, 1)]
    assert _rows(free * free) == MARKERS


def test_table_with_an_empty_primary_key(lab):
    Setting = lab["Setting"]
    assert _rows(Setting * Setting.proj(), "rate") == [(7,)]
    assert len(Setting.proj() * Setting.proj()) == 1
