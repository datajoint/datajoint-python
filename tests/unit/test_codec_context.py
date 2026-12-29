"""Codecs receive the connection context in `context`, and only primary key values in `key`."""

import inspect

import numpy as np
import pytest

import datajoint as dj
from datajoint import settings
from datajoint.builtin_codecs import AttachCodec, BlobCodec, FilepathCodec, HashCodec, NpyCodec, ObjectCodec
from datajoint.builtin_codecs.schema import SchemaCodec
from datajoint.codecs import Codec, _accepts_kwarg
from datajoint.errors import DataJointError
from datajoint.hash_registry import compute_hash

BUILTIN_CODECS = [AttachCodec, BlobCodec, FilepathCodec, HashCodec, NpyCodec, ObjectCodec]
CONTEXT = {"schema": "lab", "table": "subject", "field": "data", "config": "CFG"}


class ContextCodec(SchemaCodec, register=False):
    name = "unit_context"

    def encode(self, value, *, key=None, context=None, store_name=None):
        raise NotImplementedError

    def decode(self, stored, *, key=None, context=None):
        raise NotImplementedError


@pytest.fixture
def global_store(tmp_path, monkeypatch):
    """A default store in the global configuration, which no codec may use by itself."""
    stores = {"default": "main", "main": {"protocol": "file", "location": str(tmp_path)}}
    monkeypatch.setattr(settings.config, "stores", stores)
    return tmp_path


def test_extract_context_reads_context():
    assert ContextCodec()._extract_context({"subject_id": 7}, CONTEXT) == ("lab", "subject", "data", {"subject_id": 7})


def test_underscore_keys_are_not_context():
    """`key` means the primary key: nothing in it is read as connection context."""
    key = {"_schema": "other", "_table": "other", "_field": "other", "_config": "OTHER"}
    schema, table, field, _ = ContextCodec()._extract_context(key, CONTEXT)
    assert (schema, table, field) == ("lab", "subject", "data")
    assert Codec._codec_config(key, None) is None
    assert Codec._codec_config(key, CONTEXT) == "CFG"


@pytest.mark.parametrize("helper", ["_extract_context", "_codec_config"])
def test_helpers_require_context(helper):
    """Forgetting to pass `context` on fails at the call instead of naming an unknown schema or no config."""
    with pytest.raises(TypeError, match="context"):
        getattr(ContextCodec(), helper)({"subject_id": 7})


@pytest.mark.parametrize("codec", [ContextCodec(), FilepathCodec()], ids=["schema", "filepath"])
def test_get_backend_requires_config(codec, global_store):
    with pytest.raises(TypeError, match="config"):
        codec._get_backend("main")
    with pytest.raises(DataJointError, match="did not receive the configuration"):
        codec._get_backend("main", config=None)
    assert codec._get_backend("main", config=dj.config).protocol == "file"


def test_build_path_requires_config(global_store):
    args = ("lab", "subject", "data", {"subject_id": 7})
    with pytest.raises(TypeError, match="config"):
        ContextCodec()._build_path(*args)
    with pytest.raises(DataJointError, match="did not receive the configuration"):
        ContextCodec()._build_path(*args, config=None)
    path, _ = ContextCodec()._build_path(*args, config=dj.config)
    assert path.startswith("_schema/lab/subject/")


@pytest.mark.parametrize("codec", [ContextCodec(), FilepathCodec()], ids=["schema", "filepath"])
def test_get_backend_accepts_config_by_position(codec, global_store):
    assert codec._get_backend("main", dj.config).protocol == "file"


@pytest.mark.parametrize(
    "codec, value",
    [(ObjectCodec(), b"x"), (NpyCodec(), np.arange(3)), (FilepathCodec(), "a.txt"), (HashCodec(), b"a")],
    ids=["object", "npy", "filepath", "hash"],
)
def test_store_codecs_do_not_use_the_global_config(codec, value, global_store):
    """Every codec that reads or writes a store refuses to work without the connection's configuration."""
    (global_store / "a.txt").write_bytes(b"a")
    stored = {"path": "a.txt", "store": "main", "hash": compute_hash(b"a")}
    with pytest.raises(DataJointError, match="did not receive the configuration"):
        codec.encode(value, key={"subject_id": 7})
    with pytest.raises(DataJointError, match="did not receive the configuration"):
        codec.decode(stored)
    assert [p.name for p in global_store.iterdir()] == ["a.txt"]


def test_attach_does_not_use_the_global_download_path(tmp_path, monkeypatch):
    monkeypatch.setattr(settings.config, "download_path", str(tmp_path / "global"))
    with pytest.raises(DataJointError, match="did not receive the configuration"):
        AttachCodec().decode(b"a.txt\0a", key={"subject_id": 7})
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("method", ["encode", "decode"])
@pytest.mark.parametrize("cls", [Codec, *BUILTIN_CODECS], ids=lambda cls: cls.__name__)
def test_codecs_declare_context(cls, method):
    assert "context" in inspect.signature(getattr(cls, method)).parameters


def test_store_name_check_is_cached_per_class():
    """inspect.signature costs more than a small encode; it must not run per row."""
    _accepts_kwarg.cache_clear()
    assert _accepts_kwarg(ContextCodec.encode, "store_name") is True
    assert _accepts_kwarg(ContextCodec.decode, "store_name") is False
    before = _accepts_kwarg.cache_info()
    for _ in range(10):
        _accepts_kwarg(ContextCodec.encode, "store_name")
    after = _accepts_kwarg.cache_info()
    assert after.misses == before.misses and after.hits == before.hits + 10


def test_hash_codec_reads_the_schema_and_connection_from_context(monkeypatch):
    """Both come from `context` only: a key that names a schema is not read, and `<hash>` raises without either."""
    stored = {}
    monkeypatch.setattr("datajoint.hash_registry.put_hash", lambda value, **kwargs: stored.update(kwargs))
    connection = object()
    HashCodec().encode(b"x", key={"subject_id": 1}, context=dict(CONTEXT, connection=connection))
    assert stored == {"schema_name": "lab", "store_name": None, "config": "CFG", "connection": connection}

    stored.clear()
    with pytest.raises(DataJointError, match="schema"):
        HashCodec().encode(b"x", key={"_schema": "legacy_lab"}, context={"config": "CFG", "connection": connection})
    with pytest.raises(DataJointError, match="connection"):
        HashCodec().encode(b"x", context=CONTEXT)
    assert not stored
