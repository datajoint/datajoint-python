"""
Unions of operands whose namesake keys have different lineages (#1747).

The union warns when it is built and returns the same result as without the warning.
"""

import logging
import time
import warnings

import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    schema_name = f"djtest_union_lineage_{backend}_{str(int(time.time() * 1000))[-8:]}"
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


@pytest.fixture
def tables(schema_by_backend):
    @schema_by_backend
    class Mouse(dj.Entry):
        definition = """
        id : int32
        ---
        mouse_name : varchar(32)
        """

    @schema_by_backend
    class Probe(dj.Entry):
        definition = """
        id : int32
        ---
        probe_serial : varchar(32)
        """

    @schema_by_backend
    class Weight(dj.Entry):
        definition = """
        -> Mouse
        ---
        weight : float64
        """

    Mouse.insert([(1, "alpha"), (2, "beta")])
    Probe.insert([(2, "P-0002"), (3, "P-0003")])
    Weight.insert([(2, 20.5)])
    return Mouse, Probe, Weight


@pytest.fixture
def recorded():
    """The warnings issued during the test, every occurrence included."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield caught


def union_warnings(recorded):
    return [w for w in recorded if "union" in str(w.message)]


def ids(query, name="id"):
    return sorted(row[name] for row in query.to_dicts())


def test_key_only_operands(tables, recorded):
    Mouse, Probe, _ = tables
    union = Mouse.proj() + Probe.proj()

    (warning,) = union_warnings(recorded)
    assert warning.category is FutureWarning  # shown by default, unlike DeprecationWarning
    assert warning.filename == __file__
    message = str(warning.message)
    assert "`id`" in message
    assert Mouse().heading["id"].lineage in message
    assert Probe().heading["id"].lineage in message
    assert "fetch A and B separately" in message

    # the result is unchanged, and using the union does not warn again
    assert ids(union) == [1, 2, 3]
    assert len(union) == 3
    assert ids(union & "id > 1") == [2, 3]
    assert ids(union - Mouse) == [3]
    assert len(union_warnings(recorded)) == 1


def test_operands_with_secondary_attributes(tables, recorded):
    """The union warns when built; fetching it fails in the join of its operands, as before."""
    Mouse, Probe, _ = tables
    union = Mouse() + Probe()
    assert len(union_warnings(recorded)) == 1
    with pytest.raises(DataJointError, match="Cannot join on attribute `id`: different lineages"):
        union.to_dicts()
    assert len(union_warnings(recorded)) == 1


def test_class_operands(tables, recorded):
    """A union of table classes warns once, at the line that contains it."""
    Mouse, Probe, _ = tables
    Mouse + Probe
    (warning,) = union_warnings(recorded)
    assert warning.filename == __file__


def test_homologous_operands(tables, recorded):
    Mouse, _, Weight = tables
    assert ids(Mouse.proj() + Weight.proj()) == [1, 2]
    assert sorted((Mouse + Weight).to_dicts(), key=lambda row: row["id"]) == [
        {"id": 1, "mouse_name": "alpha", "weight": None},
        {"id": 2, "mouse_name": "beta", "weight": 20.5},
    ]
    nested = (Mouse & "id = 1").proj() + Weight.proj() + Mouse.proj()
    assert ids(nested) == [1, 2]
    assert not union_warnings(recorded)


def test_key_sets_of_one_parent(schema_by_backend, tables, recorded):
    """`dj.U` over references to one parent keeps the parent's lineage, in the key or outside it."""
    Mouse, Probe, Weight = tables

    @schema_by_backend
    class Scan(dj.Entry):
        definition = """
        scan_id : int32
        ---
        -> Mouse
        """

    Scan.insert([(10, 1), (11, 1)])
    assert ids((dj.U("id") & Scan) + (dj.U("id") & Weight)) == [1, 2]
    assert ids((dj.U("id") & Scan) + Mouse.proj()) == [1, 2]
    assert not union_warnings(recorded)

    assert ids((dj.U("id") & Scan) + Probe.proj()) == [1, 2, 3]
    assert len(union_warnings(recorded)) == 1


def test_renamed_operands(tables, recorded):
    """A renamed attribute keeps its lineage, so renaming both to a common name still warns."""
    Mouse, Probe, Weight = tables
    assert ids(Mouse.proj(mouse_id="id") + Weight.proj(mouse_id="id"), "mouse_id") == [1, 2]
    with pytest.raises(DataJointError, match="must share the same primary key"):
        Mouse.proj() + Probe.proj(probe_id="id")
    assert not union_warnings(recorded)

    assert ids(Mouse.proj(thing="id") + Probe.proj(thing="id"), "thing") == [1, 2, 3]
    (warning,) = union_warnings(recorded)
    assert "`thing`" in str(warning.message)
    assert Mouse().heading["id"].lineage in str(warning.message)


def test_rename_resolves_warning(tables, schema_by_backend, recorded):
    """Two tables that name the same pair of keys the other way around."""
    Mouse, Probe, _ = tables

    @schema_by_backend
    class Implant(dj.Entry):
        definition = """
        -> Mouse.proj(first="id")
        -> Probe.proj(second="id")
        """

    @schema_by_backend
    class Explant(dj.Entry):
        definition = """
        -> Probe.proj(first="id")
        -> Mouse.proj(second="id")
        """

    Implant.insert([(1, 2)])
    Explant.insert([(3, 1)])

    Implant + Explant
    (warning,) = union_warnings(recorded)  # one warning names every attribute
    assert "`first`" in str(warning.message) and "`second`" in str(warning.message)

    renamed = Implant + Explant.proj(first="second", second="first")
    assert sorted((row["first"], row["second"]) for row in renamed.to_dicts()) == [(1, 2), (1, 3)]
    assert len(union_warnings(recorded)) == 1


def test_attributes_without_lineage(tables, recorded):
    """As in a join, a namesake without lineage is unrelated to any other."""
    Mouse, Probe, _ = tables
    names = (dj.U("name") & Mouse.proj(name="mouse_name")) + (dj.U("name") & Probe.proj(name="probe_serial"))
    assert ids(names, "name") == ["P-0002", "P-0003", "alpha", "beta"]
    (warning,) = union_warnings(recorded)
    assert "`name` (no lineage vs no lineage)" in str(warning.message)


def test_schema_without_lineage_table(tables, schema_by_backend, recorded, caplog):
    """As in a join, the check is disabled, with a logged message, if ~lineage is missing."""
    Mouse, Probe, _ = tables
    connection = schema_by_backend.connection
    quote = connection.adapter.quote_identifier
    connection.query(f"DROP TABLE {quote(schema_by_backend.database)}.{quote('~lineage')}")
    mouse, probe = (dj.FreeTable(connection, table.full_table_name) for table in (Mouse, Probe))

    logger = logging.getLogger("datajoint")
    logger.addHandler(caplog.handler)
    try:
        union = mouse.proj() + probe.proj()
    finally:
        logger.removeHandler(caplog.handler)
    assert "Semantic check disabled" in caplog.text
    assert ids(union) == [1, 2, 3]
    assert not union_warnings(recorded)
