"""
Renaming an attribute with ``alter()`` keeps its values.

A comment that opens with ``{old_name}`` renames that attribute: a CHANGE on
MySQL and a RENAME COLUMN on PostgreSQL, both of which keep the values.
"""

import time

import pytest

import datajoint as dj

pytestmark = pytest.mark.requires_server(reason="alter() is refused on the in-memory backend")


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    schema_name = f"djtest_alter_rename_{backend}_{str(int(time.time() * 1000))[-8:]}"
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


@pytest.mark.parametrize("nullable", [False, True], ids=["required", "nullable"])
def test_rename_keeps_values(schema_by_backend, db_creds_by_backend, nullable):
    """Rename a core-type attribute of a table that holds rows."""
    default = " = null" if nullable else ""

    @schema_by_backend
    class Measurement(dj.Manual):
        definition = f"""
        measurement_id : int32
        ---
        value{default} : float32   # the value
        """

    Measurement.insert([(1, 2.5), (2, 4.0)])
    Measurement.definition = f"""
    measurement_id : int32
    ---
    reading{default} : float32   # {{value}} the value
    """

    Measurement.alter(prompt=False)
    assert Measurement.heading.names == ["measurement_id", "reading"]
    assert Measurement.to_dicts(order_by="measurement_id") == [
        {"measurement_id": 1, "reading": 2.5},
        {"measurement_id": 2, "reading": 4.0},
    ]


@pytest.mark.parametrize("nullable", [False, True], ids=["required", "nullable"])
def test_rename_enum_with_colon_keeps_values(schema_by_backend, db_creds_by_backend, nullable):
    """Rename an enum attribute whose values contain a colon (#1724).

    The rename marker follows the ``:type:`` marker in the declared comment.
    Read up to the first colon, that marker ended inside ``'10:00'`` and the
    rename went unnoticed, so the attribute was dropped and added again empty.
    """
    default = " = null" if nullable else ""

    @schema_by_backend
    class Slot(dj.Manual):
        definition = f"""
        slot_id : int32
        ---
        start{default} : enum('10:00','11:00')   # start of slot
        """

    Slot.insert([{"slot_id": 1, "start": "10:00"}, {"slot_id": 2, "start": "11:00"}])
    Slot.definition = f"""
    slot_id : int32
    ---
    begins{default} : enum('10:00','11:00')   # {{start}} start of slot
    """

    Slot.alter(prompt=False)
    assert Slot.heading.names == ["slot_id", "begins"]
    assert Slot.heading["begins"].original_type == "enum('10:00','11:00')"
    assert Slot.to_dicts(order_by="slot_id") == [
        {"slot_id": 1, "begins": "10:00"},
        {"slot_id": 2, "begins": "11:00"},
    ]
