"""Tests for garbage collection module."""

import json
from pathlib import PurePosixPath, PureWindowsPath
from unittest.mock import MagicMock, patch

import fsspec
import pytest

from datajoint import storage
from datajoint.errors import DataJointError
from datajoint.gc import GarbageCollector
from datajoint.storage import StorageBackend


@pytest.mark.parametrize(
    ("path_cls", "location"),
    [
        pytest.param(PureWindowsPath, "data\\blobs", id="windows"),
        pytest.param(PurePosixPath, "data/blobs", id="posix"),
    ],
)
def test_delete_schema_path_prunes_parent_dir(monkeypatch, path_cls, location):
    """Pruning's `rsplit("/", 1)` needs forward slashes; `windows` param catches
    a regression to `str(Path(...))`, `posix` pins the already-correct case."""
    monkeypatch.setattr(storage, "Path", path_cls)
    backend = StorageBackend.__new__(StorageBackend)
    backend.spec = {"protocol": "file", "location": location}
    backend.protocol = "file"
    backend._fs = MagicMock()
    backend.fs.exists.return_value = True
    # Ensure rmdir called only once: non-empty dir stops the walk one level up
    backend.fs.ls.side_effect = lambda p: [] if p == "data/blobs/schema/ab/cd" else ["sibling"]
    collector = GarbageCollector.__new__(GarbageCollector)
    collector.backend = backend
    with pytest.warns(DeprecationWarning, match="delete_schema_path"):
        assert collector.delete_schema_path("schema/ab/cd/hash123") is True
    backend.fs.rm_file.assert_called_once_with("data/blobs/schema/ab/cd/hash123")
    backend.fs.rm.assert_not_called()  # rm may expand *, ? or [ as a pattern
    backend.fs.rmdir.assert_called_once_with("data/blobs/schema/ab/cd")


def _ref_collector(values=None, columns=None, store="st", configured=("st",)):
    """
    A collector over one mock schema ``s`` whose scan sees one ``<hash@st>``
    column ``s.t.a`` holding ``values`` (an iterable, which may raise partway
    through). Each value is its path; the codec reports it in store ``st``.
    """
    spec = {"protocol": "file", "location": "/store", "hash_prefix": "_hash", "schema_prefix": "_schema"}
    config = MagicMock()

    def get_store_spec(name=None):
        if name and name not in configured:
            raise DataJointError(f"Storage '{name}' is requested but not configured in stores")
        return spec

    config.get_store_spec.side_effect = get_store_spec
    schema = MagicMock()
    schema.database = "s"
    with patch("datajoint.gc.get_store_backend", return_value=MagicMock()):
        collector = GarbageCollector(schema, store=store, config=config)
    session = MagicMock()
    session.backend = "mysql"
    session.lost = False
    collector._open_session = lambda: session
    collector._is_replica = lambda s: False
    collector._reads_every_schema = lambda s: True
    collector._store_columns = lambda s: list(columns if columns is not None else [("s", "t", "a", ":<hash@st>:")])
    collector._column_values = lambda s, db, t, c: values if values is not None else iter([])
    return collector


def _meta(path, store="st"):
    return json.dumps({"path": path, "store": store})


def _values_then_error(*values, error):
    yield from values
    raise error


class TestReferenceScanErrors:
    """A schema, table or column whose references cannot be read leaves the
    reference set partial; the error is recorded so mark() and purge() fail
    closed (#1478), as list_*_paths walk failures already do."""

    def test_column_error_recorded_after_partial_rows(self):
        """A read that fails partway keeps the values read so far and records
        the error, naming the schema, table and column."""
        values = _values_then_error(_meta("_hash/s/live1"), error=ConnectionError("connection lost"))
        collector = _ref_collector(values=values)

        assert collector.hash_references() == {"_hash/s/live1"}
        assert collector._scan_errors == ["references(s.t.a): connection lost"]

    def test_codec_error_recorded(self):
        collector = _ref_collector(values=iter(["not json"]))

        assert collector.hash_references() == set()
        assert len(collector._scan_errors) == 1
        assert collector._scan_errors[0].startswith("references(s.t.a): ")

    def test_catalog_error_recorded(self):
        collector = _ref_collector()

        def fail(session):
            raise RuntimeError("catalog unavailable")

        collector._store_columns = fail
        assert collector.schema_references() == set()
        assert collector._scan_errors == ["references: catalog unavailable"]

    def test_unconfigured_store_is_a_scan_error_once(self):
        values = iter([_meta("_hash/s/a", store="gone"), _meta("_hash/s/b", store="gone")])
        collector = _ref_collector(values=values)

        assert collector.hash_references() == set()
        assert collector._scan_errors == ["references(store 'gone'): Storage 'gone' is requested but not configured in stores"]

    def test_reference_without_store_covers_every_store(self):
        values = iter([json.dumps({"path": "_hash/s/a"}), json.dumps({"path": "_hash/s/b", "store": ""})])
        collector = _ref_collector(values=values)

        assert collector.hash_references() == {"_hash/s/a", "_hash/s/b"}
        assert collector._scan_errors == []

    def test_replica_is_a_scan_error(self):
        collector = _ref_collector(values=iter([_meta("_hash/s/a")]))
        collector._is_replica = lambda s: True

        assert collector.hash_references() == set()
        assert len(collector._scan_errors) == 1 and "replica" in collector._scan_errors[0]

    def test_filepath_column_goes_to_filepath_references(self):
        collector = _ref_collector(values=iter([_meta("files/a.txt")]), columns=[("s", "t", "a", ":<filepath@st>:")])

        assert collector.filepath_references() == {"files/a.txt"}
        assert collector.hash_references() == set()

    def test_inline_codec_column_is_not_read(self):
        collector = _ref_collector(values=iter(["unparsable"]), columns=[("s", "t", "a", ":<blob>:")])

        assert collector.hash_references() == set()
        assert collector._scan_errors == []

    def test_references_match_by_location_not_name(self):
        """Two store names for one location count together; another location does not."""
        spec = {"protocol": "file", "location": "/store", "hash_prefix": "_hash", "schema_prefix": "_schema"}
        other = {"protocol": "file", "location": "/elsewhere", "hash_prefix": "_hash", "schema_prefix": "_schema"}
        values = iter([_meta("_hash/s/a", "st"), _meta("_hash/s/b", "alias"), _meta("_hash/s/c", "far")])
        collector = _ref_collector(values=values)
        collector.config.get_store_spec.side_effect = lambda name=None: other if name == "far" else spec

        assert collector.hash_references() == {"_hash/s/a", "_hash/s/b"}


class _Fs:
    """A filesystem offering only the operations named."""

    def __init__(self, *ops):
        for op in ops:
            setattr(self, op, MagicMock(name=op))


def _collector_over(fs):
    spec = {"protocol": "file", "location": "/store", "hash_prefix": "_hash", "schema_prefix": "_schema"}
    config = MagicMock()
    config.get_store_spec.return_value = spec
    schema = MagicMock()
    schema.database = "s"
    backend = MagicMock()
    backend.fs = fs
    with patch("datajoint.gc.get_store_backend", return_value=backend):
        return GarbageCollector(schema, store="st", config=config)


class TestFilesystemOperations:
    """The constructor raises if the store's filesystem lacks an operation collection needs."""

    def test_complete_filesystem_is_accepted(self):
        _collector_over(_Fs("ls", "exists", "size", "rm_file", "isdir"))

    def test_info_alone_is_accepted_for_sizes(self):
        _collector_over(_Fs("ls", "exists", "info", "rm_file", "isdir"))

    def test_missing_single_file_deletion_raises(self):
        with pytest.raises(DataJointError, match="rm_file"):
            _collector_over(_Fs("ls", "exists", "size", "isdir"))

    def test_missing_size_and_info_raises(self):
        with pytest.raises(DataJointError, match="size or info"):
            _collector_over(_Fs("ls", "exists", "rm_file", "isdir"))

    def test_missing_ls_or_exists_raises(self):
        with pytest.raises(DataJointError, match="needs: ls"):
            _collector_over(_Fs("exists", "size", "rm_file", "isdir"))
        with pytest.raises(DataJointError, match="exists"):
            _collector_over(_Fs("ls", "size", "rm_file", "isdir"))

    def test_walk_without_ls_raises(self):
        """Collection lists folders with ls; walk alone treats a folder it cannot list as empty."""
        with pytest.raises(DataJointError, match="needs: ls"):
            _collector_over(_Fs("walk", "exists", "size", "rm_file", "isdir"))

    def test_fsspec_filesystem_defining_walk_but_not_ls_raises(self):
        from fsspec.spec import AbstractFileSystem

        class WalkOnly(AbstractFileSystem):
            protocol = "walk_only_gc_test"

            def walk(self, path, **kwargs):
                return iter(())

            def info(self, path, **kwargs):
                return {"name": path, "type": "file", "size": 0}

            def rm_file(self, path):
                pass

        with pytest.raises(DataJointError, match="lacks operations that garbage collection needs: ls"):
            _collector_over(WalkOnly(skip_instance_cache=True))

    def test_fsspec_placeholders_do_not_count(self):
        """An fsspec subclass provides an operation only by defining a method that implements it."""
        from fsspec.spec import AbstractFileSystem

        class Bare(AbstractFileSystem):
            protocol = "bare_gc_test"

        with pytest.raises(DataJointError, match="ls, exists, rm_file, size or info"):
            _collector_over(Bare(skip_instance_cache=True))

    def test_fsspec_filesystem_overriding_rm_only_lacks_single_file_deletion(self):
        """Overriding rm (recursive removal) does not provide rm_file, which falls back to fsspec's _rm placeholder."""
        from fsspec.spec import AbstractFileSystem

        class RmOnly(AbstractFileSystem):
            protocol = "rm_only_gc_test"

            def ls(self, path, detail=True, **kwargs):
                return []

            def info(self, path, **kwargs):
                return {"name": path, "type": "file", "size": 0}

            def rm(self, path, recursive=False, **kwargs):
                pass

        with pytest.raises(DataJointError, match="lacks operations that garbage collection needs: rm_file"):
            _collector_over(RmOnly(skip_instance_cache=True))

        class WithRmFile(RmOnly):
            protocol = "with_rm_file_gc_test"

            def rm_file(self, path):
                pass

        _collector_over(WithRmFile(skip_instance_cache=True))

    @pytest.mark.parametrize(
        "protocol, kwargs",
        [
            ("file", {}),
            ("memory", {}),
            ("s3", {"key": "k", "secret": "s", "client_kwargs": {"endpoint_url": "http://localhost:9"}}),
            ("gcs", {"token": "anon"}),
            ("abfs", {"account_name": "acct", "account_key": "a2V5a2V5a2V5"}),
        ],
    )
    def test_built_in_filesystems_provide_every_operation(self, protocol, kwargs):
        from datajoint.gc import _missing_operations

        if protocol in ("s3", "gcs", "abfs"):
            pytest.importorskip({"s3": "s3fs", "gcs": "gcsfs", "abfs": "adlfs"}[protocol])
        assert _missing_operations(fsspec.filesystem(protocol, **kwargs)) == []

    def test_missing_isdir_raises(self):
        with pytest.raises(DataJointError, match="isdir"):
            _collector_over(_Fs("ls", "exists", "size", "rm_file"))

    def test_async_listing_alone_does_not_provide_exists_or_sizes(self):
        """For an async filesystem, exists, size and isdir are built on _info, not on _ls."""
        from fsspec.asyn import AsyncFileSystem

        class LsOnly(AsyncFileSystem):
            protocol = "ls_only_gc_test"

            async def _ls(self, path, detail=True, **kwargs):
                return []

            async def _rm_file(self, path, **kwargs):
                pass

        fs = LsOnly(skip_instance_cache=True)
        with pytest.raises(NotImplementedError):
            fs.exists("a")
        with pytest.raises(DataJointError, match="needs: exists, size or info, isdir"):
            _collector_over(fs)

    def test_async_filesystem_with_only_rm_lacks_single_file_deletion(self):
        """An async filesystem defining _rm but neither rm_file nor _rm_file is refused.

        Recent fsspec releases build its rm_file on _rm, which may expand the path as a pattern.
        """
        from fsspec.asyn import AsyncFileSystem

        class RmOnly(AsyncFileSystem):
            protocol = "async_rm_only_gc_test"

            async def _ls(self, path, detail=True, **kwargs):
                return []

            async def _info(self, path, **kwargs):
                return {"name": path, "type": "file", "size": 1}

            async def _rm(self, path, recursive=False, expand_path=True, **kwargs):
                pass

        with pytest.raises(DataJointError, match=r"needs: rm_file\. Upgrade the filesystem package \(for azure, adlfs"):
            _collector_over(RmOnly(skip_instance_cache=True))

    def test_azure_deletes_the_literal_path(self):
        """adlfs deletes one blob named by the path; a path with * or [ is not expanded as a pattern."""
        pytest.importorskip("adlfs")
        from unittest.mock import AsyncMock

        fs = fsspec.filesystem("abfs", account_name="acct", account_key="a2V5a2V5a2V5", skip_instance_cache=True)
        container = MagicMock()
        container.delete_blob = AsyncMock()
        container.__aenter__ = AsyncMock(return_value=container)
        container.__aexit__ = AsyncMock(return_value=False)
        fs.service_client = MagicMock()
        fs.service_client.close = AsyncMock()
        fs.service_client.get_container_client.return_value = container
        with patch.object(type(fs), "_expand_path", side_effect=AssertionError("expanded")):
            fs.rm_file("c/_hash/s/a*b[1]")
        fs.service_client.get_container_client.assert_called_once_with(container="c")
        container.delete_blob.assert_awaited_once_with("_hash/s/a*b[1]", version_id=None)

    def test_listing_errors_are_raised(self, tmp_path):
        """A folder that cannot be listed raises instead of counting as empty; a missing one is empty."""
        import os
        import sys

        from datajoint.gc_lock import walk_strict

        if sys.platform == "win32" or os.geteuid() == 0:
            pytest.skip("needs POSIX permissions enforced")
        (tmp_path / "s" / "a").mkdir(parents=True)
        (tmp_path / "s" / "b").mkdir()
        (tmp_path / "s" / "b" / "f").write_text("x")
        fs = fsspec.filesystem("file")
        assert list(walk_strict(fs, str(tmp_path / "missing"))) == []
        files = [f for _root, _dirs, fs_ in walk_strict(fs, str(tmp_path / "s")) for f in fs_]
        assert files == ["f"]
        (tmp_path / "s" / "b").chmod(0)
        try:
            with pytest.raises(PermissionError):
                list(walk_strict(fs, str(tmp_path / "s")))
        finally:
            (tmp_path / "s" / "b").chmod(0o755)

    def test_filesystem_outside_fsspec_is_listed_with_ls(self):
        """A filesystem that is not an fsspec subclass is listed with its ls, folder by folder."""
        from datajoint.gc_lock import walk_strict

        tree = {
            "/r/s": [{"name": "/r/s/a", "type": "directory"}, {"name": "/r/s/f", "type": "file"}],
            "/r/s/a": [{"name": "/r/s/a/g", "type": "file"}],
        }

        class Plain:
            def ls(self, path, detail=True):
                if path not in tree:
                    raise FileNotFoundError(path)
                return tree[path]

            def walk(self, path):
                raise AssertionError("walk must not be used")

        listed = sorted((root, tuple(files)) for root, _dirs, files in walk_strict(Plain(), "/r/s/"))
        assert listed == [("/r/s", ("f",)), ("/r/s/a", ("g",))]
        assert list(walk_strict(Plain(), "/r/missing")) == []

    def test_without_modified_temporary_files_are_kept(self):
        fs = _Fs("ls", "exists", "size", "rm_file", "isdir")
        collector = _collector_over(fs)
        collector.config.gc.grace_seconds = 0
        survey = MagicMock()
        survey.temp_files = {"_hash/s/.0123456789abcdef.tmp": "/store/_hash/s/.0123456789abcdef.tmp"}
        report = {"errors": 0}
        assert collector._remove_temp_files(survey, now=10**10, dry_run=False, report=report) == 0
        fs.rm_file.assert_not_called()

    def test_with_modified_old_temporary_files_are_removed(self):
        import datetime

        fs = _Fs("ls", "exists", "size", "rm_file", "isdir", "modified")
        fs.modified.return_value = datetime.datetime.fromtimestamp(1000, tz=datetime.timezone.utc)
        collector = _collector_over(fs)
        collector.config.gc.grace_seconds = 0
        survey = MagicMock()
        survey.temp_files = {"_hash/s/.0123456789abcdef.tmp": "/store/_hash/s/.0123456789abcdef.tmp"}
        report = {"errors": 0}
        assert collector._remove_temp_files(survey, now=10**6, dry_run=False, report=report) == 1
        fs.rm_file.assert_called_once_with("/store/_hash/s/.0123456789abcdef.tmp")


def test_bounded_s3_filesystem_ends_calls_within_the_limit():
    """The collector's S3 client bounds its timeouts and retries to end each call within the settle time."""
    pytest.importorskip("s3fs")
    import copy

    import botocore.config
    import botocore.session

    backend = StorageBackend.__new__(StorageBackend)
    backend.spec = {"protocol": "s3", "endpoint": "localhost:9", "bucket": "b", "location": "x"}
    backend.protocol = "s3"
    fs = backend._create_filesystem(call_limit_seconds=300)
    cfg = fs.config_kwargs
    assert fs.retries == 1
    # Read the total number of attempts as botocore resolves it: its "max_attempts"
    # counts retries after the first request, so {"max_attempts": 2} makes three.
    client = botocore.session.get_session().create_client(
        "s3",
        region_name="us-east-1",
        endpoint_url="http://localhost:9",
        aws_access_key_id="k",
        aws_secret_access_key="s",
        config=botocore.config.Config(**copy.deepcopy(cfg)),
    )
    attempts = client.meta.config.retries["total_max_attempts"]
    assert attempts == 2
    assert attempts * (cfg["connect_timeout"] + cfg["read_timeout"]) < 300
    unbounded = backend._create_filesystem()
    assert unbounded is not fs and "connect_timeout" not in (unbounded.config_kwargs or {})


def test_collector_bounds_its_s3_client():
    pytest.importorskip("s3fs")
    spec = {
        "protocol": "s3",
        "endpoint": "localhost:9",
        "bucket": "b",
        "location": "x",
        "hash_prefix": "_hash",
        "schema_prefix": "_schema",
        "access_key": "k",
        "secret_key": "s",
    }
    config = MagicMock()
    config.get_store_spec.return_value = spec
    schema = MagicMock()
    schema.database = "s"
    with patch("datajoint.gc.get_store_backend", return_value=StorageBackend(spec)):
        collector = GarbageCollector(schema, store="st", config=config)
    assert "connect_timeout" in collector.backend.fs.config_kwargs


def _bare_backend(spec):
    backend = StorageBackend.__new__(StorageBackend)
    backend.spec = spec
    backend.protocol = spec["protocol"]
    return backend


def test_bounded_gcs_filesystem_ends_calls_within_the_limit():
    """The collector's GCS client gives each request a total timeout that fits every attempt within the limit."""
    gcsfs = pytest.importorskip("gcsfs")
    import aiohttp

    backend = _bare_backend({"protocol": "gcs", "bucket": "b", "location": "x", "token": "anon", "project": "p"})
    fs = backend._create_filesystem(call_limit_seconds=300)
    timeout = fs.requests_timeout
    assert isinstance(timeout, aiohttp.ClientTimeout) and timeout.total
    attempts = gcsfs.GCSFileSystem.retries
    waits = sum(min(1 + 2 ** (n - 1), 32) for n in range(1, attempts))
    assert attempts * timeout.total + waits < 300
    unbounded = backend._create_filesystem()
    assert unbounded is not fs and unbounded.requests_timeout != timeout


def test_gcs_limit_too_short_raises():
    pytest.importorskip("gcsfs")
    with pytest.raises(DataJointError, match="no time"):
        storage._gcs_request_timeout(30)


AZURE_KEY = "a2V5a2V5a2V5"  # base64, never sent


@pytest.mark.parametrize(
    "credentials",
    [
        {"account_name": "acct", "account_key": AZURE_KEY},
        {
            "connection_string": f"DefaultEndpointsProtocol=https;AccountName=acct;AccountKey={AZURE_KEY};"
            "EndpointSuffix=core.windows.net"
        },
        {"connection_string": "BlobEndpoint=https://acct.blob.core.windows.net;SharedAccessSignature=sv=2020-08-04&sig=abc"},
    ],
    ids=["account_key", "connection_string", "sas"],
)
def test_bounded_azure_filesystem_ends_calls_within_the_limit(credentials):
    """The collector's Azure client makes two attempts in all, each with connect and read timeouts within the limit."""
    pytest.importorskip("adlfs")
    backend = _bare_backend({"protocol": "azure", "container": "c", "location": "x", **credentials})
    unbounded = backend._create_filesystem()
    fs = backend._create_filesystem(call_limit_seconds=300)
    assert fs is not unbounded
    client = fs.service_client
    # Same endpoint and credential as adlfs chose.
    assert client.url == unbounded.service_client.url
    assert type(client.credential) is type(unbounded.service_client.credential)
    # Container and blob clients made from it, which adlfs deletes through, share its retry policy and timeouts.
    for derived in (client, client.get_container_client("c"), client.get_blob_client("c", "f")):
        policies = derived._pipeline._impl_policies
        retry = next(p for p in policies if hasattr(p, "total_retries"))
        assert retry.total_retries == 1
        assert retry.initial_backoff + retry.increment_base + retry.random_jitter_range <= 5
        transport = derived._pipeline._transport
        while not hasattr(transport, "connection_config"):  # derived clients wrap the parent's transport
            transport = transport._transport
        connection = transport.connection_config
        attempts = retry.total_retries + 1
        assert attempts * (connection.timeout + connection.read_timeout) + 5 < 300
    # The unbounded filesystem keeps the client's defaults.
    default_retry = next(p for p in unbounded.service_client._pipeline._impl_policies if hasattr(p, "total_retries"))
    assert default_retry.total_retries > 1


@pytest.mark.parametrize(
    "spec, check",
    [
        (
            {"protocol": "gcs", "bucket": "b", "token": "anon", "project": "p"},
            lambda fs: fs.requests_timeout.total is not None,
        ),
        (
            {"protocol": "azure", "container": "c", "account_name": "acct", "account_key": AZURE_KEY},
            lambda fs: next(p for p in fs.service_client._pipeline._impl_policies if hasattr(p, "total_retries")).total_retries
            == 1,
        ),
    ],
    ids=["gcs", "azure"],
)
def test_collector_bounds_its_gcs_and_azure_clients(spec, check):
    pytest.importorskip({"gcs": "gcsfs", "azure": "adlfs"}[spec["protocol"]])
    spec = {**spec, "location": "x", "hash_prefix": "_hash", "schema_prefix": "_schema"}
    config = MagicMock()
    config.get_store_spec.return_value = spec
    schema = MagicMock()
    schema.database = "s"
    with patch("datajoint.gc.get_store_backend", return_value=_bare_backend(spec)):
        collector = GarbageCollector(schema, store="st", config=config)
    assert check(collector.backend.fs)


@pytest.mark.parametrize(
    "grants, reads_all",
    [
        (["GRANT USAGE ON *.* TO `u`@`%`", "GRANT SELECT ON `lab\\_%`.* TO `u`@`%`"], False),
        (["GRANT SELECT, INSERT ON *.* TO `u`@`%`"], True),
        (["GRANT ALL PRIVILEGES ON *.* TO `u`@`%` WITH GRANT OPTION"], True),
        # SHOW GRANTS of the current user lists the privileges of its active roles.
        (["GRANT SELECT ON *.* TO `u`@`%`", "GRANT `reader`@`%` TO `u`@`%`"], True),
        # A role that is granted but not active adds nothing to SHOW GRANTS.
        (["GRANT USAGE ON *.* TO `u`@`%`", "GRANT `reader`@`%` TO `u`@`%`"], False),
        # A partial revoke hides a schema, unless it is a system schema.
        (["GRANT SELECT ON *.* TO `u`@`%`", "REVOKE SELECT ON `lab`.* FROM `u`@`%`"], False),
        (["GRANT SELECT ON *.* TO `u`@`%`", "REVOKE SELECT ON `mysql`.* FROM `u`@`%`"], True),
        (["GRANT SELECT ON *.* TO `u`@`%`", "REVOKE INSERT ON `lab`.* FROM `u`@`%`"], True),
    ],
)
def test_mysql_scan_reads_every_schema_only_with_global_select(grants, reads_all):
    session = MagicMock()
    session.query.return_value.fetchall.return_value = [(line,) for line in grants]
    assert GarbageCollector._reads_every_schema(session) is reads_all
