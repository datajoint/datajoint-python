"""Codecs receive the connection context in `context`, and only primary key values in `key`."""

import inspect

import pytest

import datajoint as dj
from datajoint import settings
from datajoint.builtin_codecs import AttachCodec, BlobCodec, FilepathCodec, HashCodec, NpyCodec, ObjectCodec
from datajoint.builtin_codecs.schema import SchemaCodec
from datajoint.codecs import Codec, _accepts_kwarg
from datajoint.errors import DataJointError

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


def test_store_codecs_do_not_use_the_global_config(global_store):
    (global_store / "a.txt").write_bytes(b"a")
    stored = {"path": "a.txt", "store": "main"}
    for codec, value in [(ObjectCodec(), b"x"), (FilepathCodec(), "a.txt")]:
        with pytest.raises(DataJointError, match="did not receive the configuration"):
            codec.encode(value, key={"subject_id": 7})
        with pytest.raises(DataJointError, match="did not receive the configuration"):
            codec.decode(stored)
    assert [p.name for p in global_store.iterdir()] == ["a.txt"]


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


def test_hash_codec_reads_the_schema_from_context(monkeypatch):
    stored = {}
    monkeypatch.setattr("datajoint.hash_registry.put_hash", lambda value, **kwargs: stored.update(kwargs))
    HashCodec().encode(b"x", key={"subject_id": 1}, context=CONTEXT)
    assert stored == {"schema_name": "lab", "store_name": None, "config": "CFG"}
