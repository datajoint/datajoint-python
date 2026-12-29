"""What DataJoint passes to a codec on insert, update, and fetch, on MySQL and PostgreSQL."""

import copy

import pytest

import datajoint as dj
from datajoint import settings
from datajoint.builtin_codecs import HashCodec, SchemaCodec

calls = []


class ContextProbeCodec(dj.Codec):
    """Record the arguments of each call and store through ``<blob>``."""

    name = "context_probe"

    def get_dtype(self, is_store):
        return "<blob>"

    def encode(self, value, *, key=None, context=None):
        calls.append(("encode", key, context))
        return value

    def decode(self, stored, *, key=None, context=None):
        calls.append(("decode", key, context))
        return stored


class ContextFileCodec(SchemaCodec):
    """Store bytes in a file, resolving the store as the documentation shows."""

    name = "context_file"

    def encode(self, value, *, key=None, context=None, store_name=None):
        schema, table, field, primary_key = self._extract_context(key, context)
        config = self._codec_config(key, context)
        path, _ = self._build_path(schema, table, field, primary_key, ext=".bin", store_name=store_name, config=config)
        self._get_backend(store_name, config=config).put_buffer(value, path)
        return {"path": path, "store": config.resolve_store_name(store_name)}

    def decode(self, stored, *, key=None, context=None):
        return self._get_backend(stored["store"], config=self._codec_config(key, context)).get_buffer(stored["path"])


class OldSignatureCodec(dj.Codec):
    """A codec whose methods do not declare ``context``."""

    name = "context_old_signature"

    def get_dtype(self, is_store):
        return "<blob>"

    def encode(self, value, *, key=None, store_name=None):
        return value

    def decode(self, stored, *, key=None):
        return stored


class ContextDroppedCodec(HashCodec):
    """A codec that receives ``context`` but does not pass it on."""

    name = "context_dropped"

    def encode(self, value, *, key=None, context=None, store_name=None):
        return super().encode(value, key=key, store_name=store_name)


class ContextSample(dj.Manual):
    definition = """
    subject : varchar(16)
    sample : int32
    ---
    data : <context_probe>
    """


class ContextFile(dj.Manual):
    definition = """
    sample : int32
    ---
    data : <context_file@>
    """


class OldSignature(dj.Manual):
    definition = """
    sample : int32
    ---
    data = null : <context_old_signature>
    """


class ContextDropped(dj.Manual):
    definition = """
    sample : int32
    ---
    data : <context_dropped@>
    """


@pytest.fixture
def schema(connection_by_backend, prefix):
    schema = dj.Schema(f"{prefix}_codec_context", connection=connection_by_backend)
    schema.drop(prompt=False)
    schema = dj.Schema(f"{prefix}_codec_context", connection=connection_by_backend)
    for table in (ContextSample, ContextFile, ContextDropped, OldSignature):
        schema(table, context={})
    calls.clear()
    yield schema
    schema.drop(prompt=False)


def test_key_holds_the_primary_key_only(schema):
    key = {"subject": "a", "sample": 1}
    context = {
        "schema": schema.database,
        "table": ContextSample.table_name,
        "field": "data",
        "config": schema.connection._config,
        "connection": schema.connection,
    }
    ContextSample.insert1({**key, "data": [1]})
    assert calls == [("encode", key, context)]

    ContextSample.update1({**key, "data": [2]})
    assert calls[-1] == ("encode", key, context)

    calls.clear()
    fetch_context = {"config": schema.connection._config}
    assert ContextSample.fetch1("data") == [2]
    assert ContextSample.to_dicts() == [{**key, "data": [2]}]
    assert list(ContextSample.to_arrays("data")) == [[2]]
    assert calls == [("decode", None, fetch_context)] * 3


@pytest.fixture
def two_stores(schema, tmp_path, monkeypatch):
    """Give the connection and the global configuration a store of the same name at different locations."""
    stores = {name: {"protocol": "file", "location": str(tmp_path / name)} for name in ("connection", "global")}
    for spec in stores.values():
        (tmp_path / spec["location"]).mkdir()
    config = copy.deepcopy(schema.connection._config)
    config.stores = {"default": "main", "main": stores["connection"]}
    monkeypatch.setattr(schema.connection, "_config", config)
    monkeypatch.setattr(settings.config, "stores", {"default": "main", "main": stores["global"]})
    return lambda: sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file())


def test_store_comes_from_the_connection_config(schema, two_stores):
    """The connection's store is used on insert, update, and fetch; the path holds the primary key."""
    folder = f"connection/_schema/{schema.database}/{ContextFile.table_name}/sample=1/"
    ContextFile.insert1({"sample": 1, "data": b"payload"})
    assert ContextFile.fetch1("data") == b"payload"
    assert [path.startswith(folder) for path in two_stores()] == [True]

    ContextFile.update1({"sample": 1, "data": b"changed"})
    assert ContextFile.fetch1("data") == b"changed"
    assert [path.startswith(folder) for path in two_stores()] == [True, True]


def test_context_not_passed_on_fails(schema, two_stores):
    """Without `context`, `<hash@>` refuses the value instead of writing it to the global configuration's store."""
    with pytest.raises(dj.DataJointError, match="did not receive the configuration"):
        ContextDropped.insert1({"sample": 1, "data": b"payload"})
    assert len(ContextDropped()) == 0
    assert two_stores() == []


def test_codec_without_context_fails(schema):
    """The error names the codec, the method, and the missing argument; no row is inserted."""
    message = r"OldSignatureCodec\.encode\(\) got an unexpected keyword argument 'context'"
    with pytest.raises(TypeError, match=message):
        OldSignature.insert1({"sample": 1, "data": [1]})
    assert len(OldSignature()) == 0


def test_codec_without_context_fails_on_fetch(schema, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(OldSignatureCodec, "encode", ContextProbeCodec.encode)
        OldSignature.insert1({"sample": 1, "data": [1]})
    with pytest.raises(TypeError, match=r"OldSignatureCodec\.decode\(\) got an unexpected keyword argument 'context'"):
        OldSignature.fetch1("data")
