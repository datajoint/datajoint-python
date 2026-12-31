"""
An insert from a query on another schema cannot fill attributes that keep their values in object storage (#1846).

The server copies the references, not the files. Garbage collection reads the references in the
schema it collects, so rows of one schema can share a file, but a copy in another schema could lose it.
"""

import time

import numpy as np
import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture
def store(connection_by_backend, tmp_path):
    (tmp_path / "store").mkdir()
    stores = {"default": "local", "local": dict(protocol="file", location=str(tmp_path / "store"))}
    with connection_by_backend._config.override(stores=stores, download_path=str(tmp_path)):
        yield tmp_path


@pytest.fixture
def schemas(connection_by_backend, db_creds_by_backend, store):
    """Two schemas that share a store."""
    prefix = f"djtest_insq_{db_creds_by_backend['backend']}_{str(int(time.time() * 1000))[-8:]}"
    schemas = [dj.Schema(f"{prefix}_{name}", connection=connection_by_backend) for name in "ab"]
    yield schemas
    for schema in reversed(schemas):
        schema.drop(prompt=False)


def declare(schema, name, key, attribute_type, context=None):
    definition = f"""
    {key if key.startswith("->") else key + " : int32"}
    ---
    note='' : varchar(20)
    value=null : {attribute_type}
    """
    return schema(type(name, (dj.Entry,), dict(definition=definition)), context=context or {})


def test_copy_survives_garbage_collection_of_the_source(schemas):
    """The case of the issue: refused from a query, and safe when fetched and inserted."""
    Source, Copy = declare(schemas[0], "Source", "sid", "<npy@local>"), declare(schemas[1], "Copy", "cid", "<npy@local>")
    Source.insert1((1, "x", np.arange(5.0)))
    with pytest.raises(DataJointError, match=r"from a query on another schema \(`\w+_a`\): the values of `value` are files"):
        Copy.insert(Source.proj(..., cid="sid"))
    assert len(Copy()) == 0

    Copy.insert(dict(row, value=row["value"].load()) for row in Source.proj(..., cid="sid"))
    (Source & "sid = 1").delete(prompt=False)
    if schemas[0].connection.adapter.connects_to_server:  # collection does not run on an in-memory database
        report = dj.gc.GarbageCollector(schemas[0], store="local").collect(dry_run=False, grace_seconds=0)
        assert report["deleted"] == 1
    assert np.array_equal((Copy & "cid = 1").fetch1("value").load(), np.arange(5.0))


stored_types = pytest.mark.parametrize(
    "attribute_type, value, load",
    [
        ("<blob@local>", {"a": 1}, None),
        ("<hash@local>", b"raw", None),
        ("<attach@local>", "file", None),
        ("<object@local>", b"raw", lambda ref: ref.read()),
        ("<npy@local>", np.arange(3), lambda ref: ref.load()),
    ],
)


@stored_types
def test_refused_from_another_schema(schemas, store, attribute_type, value, load):
    if attribute_type.startswith("<attach"):
        value = store / "attached.txt"
        value.write_text("attached")
    Source = declare(schemas[0], "Source", "sid", attribute_type)
    Copy = declare(schemas[1], "Copy", "sid", attribute_type)
    Source.insert1((1, "x", value))
    for query in (Source, Source(), Source & "sid = 1", Source.proj("value")):
        with pytest.raises(DataJointError, match="files in object storage"):
            Copy.insert(query, ignore_extra_fields=True)
    assert len(Copy()) == 0

    # what the message advises
    Copy.insert(dict(row, value=load(row["value"]) if load else row["value"]) for row in Source())
    assert len(Copy()) == 1


@stored_types
def test_copied_within_a_schema(schemas, store, attribute_type, value, load):
    """The rows share a file, which garbage collection keeps until neither uses it."""
    if attribute_type.startswith("<attach"):
        value = store / "attached.txt"
        value.write_text("attached")
    Source, Copy = declare(schemas[0], "Source", "sid", attribute_type), declare(schemas[0], "Copy", "sid", attribute_type)
    Source.insert1((1, "x", value))
    Copy.insert(Source)
    collects = schemas[0].connection.adapter.connects_to_server  # collection does not run on an in-memory database
    collector = dj.gc.GarbageCollector(schemas[0], store="local") if collects else None

    Source.delete(prompt=False)
    if collects:
        assert collector.collect(dry_run=False, grace_seconds=0)["deleted"] == 0
    fetched = Copy.fetch1("value")
    fetched = load(fetched) if load else fetched
    if attribute_type.startswith("<attach"):
        with open(fetched) as f:
            assert f.read() == "attached"
    else:
        assert np.array_equal(fetched, value)

    Copy.delete(prompt=False)
    if collects:
        assert collector.collect(dry_run=False, grace_seconds=0)["deleted"] >= 1


def test_every_table_the_query_selects_from_counts(schemas):
    """Joins, unions, aggregations and subqueries are followed; a restriction selects no values."""
    Source, Copy = declare(schemas[0], "Source", "sid", "<blob@local>"), declare(schemas[0], "Copy", "sid", "<blob@local>")
    context = {"Source": Source}
    Local = declare(schemas[0], "Local", "-> Source", "<blob@local>", context)
    Other = declare(schemas[1], "Other", "-> Source", "<blob@local>", context)
    for table in (Source, Local, Other):
        table.insert((sid, table.__name__, {"sid": sid}) for sid in ((1, 2, 3) if table is Source else (1, 2)))
    key, other_key = Local.proj(), Other.proj()
    for query in (
        Source * other_key,
        Other * Source.proj(),
        Source.proj("value") + Other.proj("note"),
        Source.aggr(Other.proj(), ..., n="count(*)"),
        (Source * other_key) & dj.Top(1),
        (Other & dj.Top(1)).proj("value"),
    ):
        with pytest.raises(DataJointError, match=r"from a query on another schema \(`\w+_b`\)"):
            Copy.insert(query, ignore_extra_fields=True)
    assert len(Copy()) == 0

    for query in (
        Source & other_key,
        Source - other_key,
        Source * key,
        Source.aggr(Local.proj(), ..., n="count(*)"),
        (Source * key) & dj.Top(1),
        (Source & dj.Top(1)).proj("value"),
        (Source.proj("value") + Local.proj("note")).proj("value"),
    ):
        expected = {row["sid"]: row["value"] for row in query.to_dicts()}
        assert expected
        Copy.insert(query, ignore_extra_fields=True)
        assert {row["sid"]: row["value"] for row in Copy.to_dicts()} == expected
        Copy.delete(prompt=False)


def test_other_attributes_are_copied_on_the_server(schemas):
    """A query that leaves the stored attribute out, or values kept in the table, are inserted as before."""
    Source, Copy = declare(schemas[0], "Source", "sid", "<blob@local>"), declare(schemas[1], "Copy", "sid", "<blob@local>")
    Source.insert1((1, "x", {"a": 1}))
    Copy.insert(Source.proj("note"))
    assert Copy.to_dicts() == [dict(sid=1, note="x", value=None)]

    Inline, InlineCopy = declare(schemas[0], "Inline", "sid", "<blob>"), declare(schemas[1], "InlineCopy", "sid", "<blob>")
    Inline.insert1((1, "x", {"a": 1}))
    InlineCopy.insert(Inline)
    assert InlineCopy.fetch1("value") == {"a": 1}
