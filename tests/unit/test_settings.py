"""Tests for DataJoint settings module."""

import json
import os
import signal
import stat
import subprocess
import sys
import warnings
from logging import DEBUG, ERROR, WARNING
from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError

import datajoint as dj
from datajoint import settings
from datajoint.errors import DataJointError
from datajoint.settings import (
    CONFIG_FILENAME,
    SECRETS_DIRNAME,
    find_config_file,
    find_secrets_dir,
    read_secret_file,
)


class TestConfigFileSearch:
    """Test recursive config file search."""

    def test_find_in_current_directory(self, tmp_path):
        """Config file in current directory is found."""
        config_file = tmp_path / CONFIG_FILENAME
        config_file.write_text("{}")

        found = find_config_file(tmp_path)
        assert found == config_file

    def test_find_in_parent_directory(self, tmp_path):
        """Config file in parent directory is found."""
        subdir = tmp_path / "src" / "pipeline"
        subdir.mkdir(parents=True)
        config_file = tmp_path / CONFIG_FILENAME
        config_file.write_text("{}")

        found = find_config_file(subdir)
        assert found == config_file

    def test_stop_at_git_boundary(self, tmp_path):
        """Search stops at .git directory."""
        (tmp_path / ".git").mkdir()
        subdir = tmp_path / "src"
        subdir.mkdir()
        # No config file - should return None, not search above .git

        found = find_config_file(subdir)
        assert found is None

    def test_stop_at_hg_boundary(self, tmp_path):
        """Search stops at .hg directory."""
        (tmp_path / ".hg").mkdir()
        subdir = tmp_path / "src"
        subdir.mkdir()

        found = find_config_file(subdir)
        assert found is None

    def test_config_found_before_git(self, tmp_path):
        """Config file found before reaching .git boundary."""
        (tmp_path / ".git").mkdir()
        config_file = tmp_path / CONFIG_FILENAME
        config_file.write_text("{}")
        subdir = tmp_path / "src"
        subdir.mkdir()

        found = find_config_file(subdir)
        assert found == config_file

    def test_returns_none_when_not_found(self, tmp_path):
        """Returns None when no config file exists."""
        (tmp_path / ".git").mkdir()  # Create boundary
        subdir = tmp_path / "src"
        subdir.mkdir()

        found = find_config_file(subdir)
        assert found is None


class TestSecretsDirectory:
    """Test secrets directory detection and loading."""

    def test_find_secrets_next_to_config(self, tmp_path):
        """Finds .secrets/ directory next to config file."""
        config_file = tmp_path / CONFIG_FILENAME
        config_file.write_text("{}")
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()

        found = find_secrets_dir(config_file)
        assert found == secrets_dir

    def test_no_secrets_dir_returns_none(self, tmp_path):
        """Returns None when no secrets directory exists."""
        config_file = tmp_path / CONFIG_FILENAME
        config_file.write_text("{}")

        found = find_secrets_dir(config_file)
        # May return system secrets dir if it exists, otherwise None
        if found is not None:
            assert found == settings.SYSTEM_SECRETS_DIR

    def test_read_secret_file(self, tmp_path):
        """Reads secret value from file."""
        (tmp_path / "database.password").write_text("my_secret\n")

        value = read_secret_file(tmp_path, "database.password")
        assert value == "my_secret"  # Strips whitespace

    def test_read_missing_secret_returns_none(self, tmp_path):
        """Returns None for missing secret file."""
        value = read_secret_file(tmp_path, "nonexistent")
        assert value is None

    def test_read_secret_from_none_dir(self):
        """Returns None when secrets_dir is None."""
        value = read_secret_file(None, "database.password")
        assert value is None


class TestSecretStr:
    """Test SecretStr handling for sensitive fields."""

    def test_password_is_secret_str(self):
        """Password field uses SecretStr type."""
        dj.config.database.password = "test_password"
        assert isinstance(dj.config.database.password, SecretStr)
        dj.config.database.password = None

    def test_secret_str_masked_in_repr(self):
        """SecretStr values are masked in repr."""
        dj.config.database.password = "super_secret"
        repr_str = repr(dj.config.database.password)
        assert "super_secret" not in repr_str
        assert "**" in repr_str
        dj.config.database.password = None

    def test_dict_access_unwraps_secret(self):
        """Dict-style access returns plain string for secrets."""
        dj.config.database.password = "unwrapped_secret"
        value = dj.config["database.password"]
        assert value == "unwrapped_secret"
        assert isinstance(value, str)
        assert not isinstance(value, SecretStr)
        dj.config.database.password = None

    def test_store_secret_key_is_secret_str(self):
        """Store secret key uses SecretStr type when set."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_store"] = {"secret_key": "aws_secret"}
            # SecretStr is handled by pydantic if defined, but stores dict doesn't enforce it
            assert dj.config.stores["test_store"]["secret_key"] == "aws_secret"
        finally:
            dj.config.stores = original_stores


class TestSettingsAccess:
    """Test accessing settings via different methods."""

    def test_attribute_access(self):
        """Test accessing settings via attributes."""
        # Host can be localhost or db (docker), just verify it's a string
        assert isinstance(dj.config.database.host, str)
        assert len(dj.config.database.host) > 0
        # Port may be the backend's default or a random port (testcontainers)
        assert isinstance(dj.config.database.port, int)
        assert 1 <= dj.config.database.port <= 65535
        # safemode may be modified by conftest fixtures
        assert isinstance(dj.config.safemode, bool)

    def test_dict_style_access(self):
        """Test accessing settings via dict-style notation."""
        # Host can be localhost or db (docker), just verify it's a string
        assert isinstance(dj.config["database.host"], str)
        assert len(dj.config["database.host"]) > 0
        # Port may be the backend's default or a random port (testcontainers)
        assert isinstance(dj.config["database.port"], int)
        assert 1 <= dj.config["database.port"] <= 65535
        # safemode may be modified by conftest fixtures
        assert isinstance(dj.config["safemode"], bool)

    def test_get_with_default(self):
        """Test get() method with default values."""
        # Host can be localhost or db (docker), just verify it exists
        assert dj.config.get("database.host") is not None
        assert dj.config.get("nonexistent.key", "default") == "default"
        assert dj.config.get("nonexistent.key") is None


class TestSettingsModification:
    """Test modifying settings."""

    def test_attribute_assignment(self):
        """Test setting values via attribute assignment."""
        original = dj.config.database.host
        try:
            dj.config.database.host = "testhost"
            assert dj.config.database.host == "testhost"
        finally:
            dj.config.database.host = original

    def test_dict_style_assignment(self):
        """Test setting values via dict-style notation."""
        original = dj.config["database.host"]
        try:
            dj.config["database.host"] = "testhost2"
            assert dj.config["database.host"] == "testhost2"
        finally:
            dj.config["database.host"] = original


class TestTypeValidation:
    """Test pydantic type validation."""

    def test_port_must_be_integer(self):
        """Test that port must be an integer."""
        with pytest.raises(ValidationError):
            dj.config.database.port = "not_an_integer"

    def test_loglevel_validation(self):
        """Test that loglevel must be a valid level."""
        with pytest.raises(ValidationError):
            dj.config.loglevel = "INVALID_LEVEL"

    def test_default_priority_fits_its_attribute(self):
        """The jobs table stores the priority as an int8."""
        cfg = settings.Config()
        cfg.jobs.default_priority = 127
        with pytest.raises(ValidationError):
            cfg.jobs.default_priority = 128

    def test_fetch_format_validation(self):
        """Test that fetch_format must be array or frame."""
        with pytest.raises(ValidationError):
            dj.config.fetch_format = "invalid"


class TestContextManager:
    """Test the override context manager."""

    @pytest.fixture(autouse=True)
    def _isolate_dj_env(self, monkeypatch):
        """Clear ambient DJ_* env vars, which ``Config()`` reads, so a backend or port set in the shell does not leak in."""
        for var in ("DJ_HOST", "DJ_USER", "DJ_PASS", "DJ_PORT", "DJ_BACKEND"):
            monkeypatch.delenv(var, raising=False)

    def test_override_simple_value(self):
        """Test overriding a simple value."""
        original = dj.config.safemode
        with dj.config.override(safemode=False):
            assert dj.config.safemode is False
        assert dj.config.safemode == original

    def test_override_nested_value(self):
        """Test overriding nested values with double underscore."""
        original = dj.config.database.host
        with dj.config.override(database__host="override_host"):
            assert dj.config.database.host == "override_host"
        assert dj.config.database.host == original

    def test_override_restores_fields_set(self):
        """A setting not set before the block is not set after it; a set one stays set."""
        from datajoint.settings import Config

        cfg = Config()
        assert "backend" not in cfg.database.model_fields_set
        with cfg.override(database__backend="mysql"):
            assert (cfg.database.backend, cfg.database.port) == ("mysql", 3306)
        assert (cfg.database.backend, cfg.database.port) == ("postgresql", 5432)
        assert "backend" not in cfg.database.model_fields_set
        assert "port" not in cfg.database.model_fields_set

        cfg.database.host = "db.example.com"
        with cfg.override(database__host="other", safemode=False):
            pass
        assert cfg.database.host == "db.example.com"
        assert "host" in cfg.database.model_fields_set
        assert "safemode" not in cfg.model_fields_set

    def test_override_rederives_port(self):
        """An overridden port that was not set returns to following the backend."""
        from datajoint.settings import Config

        cfg = Config()
        with cfg.override(database__port=3306, database__backend="mysql"):
            assert cfg.database.port == 3306
        assert (cfg.database.backend, cfg.database.port) == ("postgresql", 5432)
        assert "port" not in cfg.database.model_fields_set

        with cfg.override(database__port=6543):
            cfg.database.backend = "mysql"  # a lasting change made inside the block
        assert cfg.database.port == 3306
        assert "port" not in cfg.database.model_fields_set

    def test_override_restores_on_exception(self):
        """Test that override restores values even when exception occurs."""
        original = dj.config.safemode
        try:
            with dj.config.override(safemode=False):
                assert dj.config.safemode is False
                raise ValueError("test exception")
        except ValueError:
            pass
        assert dj.config.safemode == original


class TestLoad:
    """Test loading configuration."""

    def test_load_config_file(self, tmp_path, monkeypatch):
        """Test loading configuration from file.

        Note: Environment variables take precedence over config file values.
        We need to clear DJ_HOST to test file loading.
        """
        filename = tmp_path / "test_config.json"
        filename.write_text('{"database": {"host": "loaded_host"}}')
        original_host = dj.config.database.host

        # Clear env var so file value takes effect
        monkeypatch.delenv("DJ_HOST", raising=False)

        try:
            dj.config.load(filename)
            assert dj.config.database.host == "loaded_host"
        finally:
            dj.config.database.host = original_host

    def test_env_var_overrides_config_file(self, tmp_path, monkeypatch):
        """Test that environment variables take precedence over config file.

        When DJ_HOST is set, loading a config file should NOT override the value.
        The env var value should be preserved.
        """
        filename = tmp_path / "test_config.json"
        filename.write_text('{"database": {"host": "file_host"}}')
        original_host = dj.config.database.host

        # Set env var - it should take precedence over file
        monkeypatch.setenv("DJ_HOST", "env_host")
        # Reset config to pick up new env var
        dj.config.database.host = "env_host"

        try:
            dj.config.load(filename)
            # File value should be skipped because DJ_HOST is set
            # The env var value should be preserved
            assert dj.config.database.host == "env_host"
        finally:
            dj.config.database.host = original_host

    def test_load_nonexistent_file(self):
        """Test loading nonexistent file raises FileNotFoundError."""
        with pytest.raises(FileNotFoundError):
            dj.config.load("/nonexistent/path/config.json")


# Every setting that reads an environment variable: the variable, a value for
# it, and a different config file value. A setting added to the models must be
# added here too, or test_every_env_var_has_a_case fails.
ENV_PRECEDENCE_CASES = {
    "database.host": ("DJ_HOST", "env-host", "file-host"),
    "database.user": ("DJ_USER", "env-user", "file-user"),
    "database.password": ("DJ_PASS", "env-pass", "file-pass"),
    "database.backend": ("DJ_BACKEND", "mysql", "postgresql"),
    "database.port": ("DJ_PORT", "3307", 3308),
    "database.name": ("DJ_DATABASE_NAME", "env_db", "file_db"),
    "database.reconnect": ("DJ_RECONNECT", "false", True),
    "database.use_tls": ("DJ_USE_TLS", "false", True),
    "database.database_prefix": ("DJ_DATABASE_PREFIX", "env_", "file_"),
    "database.create_tables": ("DJ_CREATE_TABLES", "false", True),
    "database.duckdb.memory_limit": ("DJ_DUCKDB_MEMORY_LIMIT", "2GB", "1GB"),
    "database.duckdb.threads": ("DJ_DUCKDB_THREADS", "4", 2),
    "database.duckdb.temp_directory": ("DJ_DUCKDB_TEMP_DIRECTORY", "/env/spill", "/file/spill"),
    "display.diagram_direction": ("DJ_DIAGRAM_DIRECTION", "TB", "LR"),
    "display.diagram_theme": ("DJ_DIAGRAM_THEME", "dark", "light"),
    "display.diagram_fontname": ("DJ_DIAGRAM_FONTNAME", "Courier", "Times"),
    "jobs.auto_refresh": ("DJ_JOBS_AUTO_REFRESH", "false", True),
    "jobs.keep_completed": ("DJ_JOBS_KEEP_COMPLETED", "true", False),
    "jobs.stale_timeout": ("DJ_JOBS_STALE_TIMEOUT", "60", 120),
    "jobs.default_priority": ("DJ_JOBS_DEFAULT_PRIORITY", "1", 9),
    "jobs.version_method": ("DJ_JOBS_VERSION_METHOD", "git", "none"),
    "jobs.allow_new_pk_fields_in_computed_tables": ("DJ_JOBS_ALLOW_NEW_PK_FIELDS_IN_COMPUTED_TABLES", "true", False),
    "jobs.add_job_metadata": ("DJ_JOBS_ADD_JOB_METADATA", "true", False),
    "blob.max_decompressed_size": ("DJ_BLOB_MAX_DECOMPRESSED_SIZE", "1000", 2000),
    "gc.grace_seconds": ("DJ_GC_GRACE_SECONDS", "60", 120),
    "provenance.capture": ("DJ_PROVENANCE_CAPTURE", "true", False),
    "provenance.source": ("DJ_PROVENANCE_SOURCE", '{"system": "env"}', {"system": "file"}),
    "loglevel": ("DJ_LOG_LEVEL", "DEBUG", "ERROR"),
    "safemode": ("DJ_SAFEMODE", "false", True),
    "prune_subqueries": ("DJ_PRUNE_SUBQUERIES", "false", True),
    "ignore_config_file": ("DJ_IGNORE_CONFIG_FILE", "true", False),
    "query_cache": ("DJ_QUERY_CACHE", "/env/cache", "/file/cache"),
    "download_path": ("DJ_DOWNLOAD_PATH", "/env/downloads", "/file/downloads"),
    "allow_filepath_outside_store": ("DJ_ALLOW_FILEPATH_OUTSIDE_STORE", "true", False),
}


def _precedence_params():
    """One case per setting and config file layout: flat dot-notation, and nested for group settings."""
    for key, (env_var, env_value, file_value) in ENV_PRECEDENCE_CASES.items():
        yield pytest.param(key, env_var, env_value, {key: file_value}, id=f"{key}-flat")
        if "." in key:
            nested = file_value
            for part in reversed(key.split(".")):
                nested = {part: nested}
            yield pytest.param(key, env_var, env_value, nested, id=f"{key}-nested")


class TestEnvPrecedence:
    """Environment variables take precedence over datajoint.json for every setting."""

    @pytest.fixture(autouse=True)
    def _restore_log_level(self):
        """Setting ``loglevel`` sets the level of the datajoint logger; put it back."""
        level = settings.logger.level
        yield
        settings.logger.setLevel(level)

    def test_every_env_var_has_a_case(self):
        """ENV_VAR_MAPPING, derived from the models, lists exactly the settings above.

        A field's variable is its ``validation_alias``, else its model's
        ``env_prefix`` plus the field name. Fields of a model without an
        ``env_prefix`` (``display.limit``, ``connection.charset``) have none,
        and ``stores`` is applied after the file by ``_apply_stores_env``.
        """
        expected = {key: env_var for key, (env_var, _, _) in ENV_PRECEDENCE_CASES.items()}
        assert settings.ENV_VAR_MAPPING == expected

    @pytest.mark.parametrize("key, env_var, env_value, data", list(_precedence_params()))
    def test_env_var_beats_config_file(self, key, env_var, env_value, data, tmp_path, monkeypatch):
        """The value read from the environment survives loading a file that sets the key."""
        config_file = tmp_path / CONFIG_FILENAME
        config_file.write_text(json.dumps(data))

        monkeypatch.delenv(env_var, raising=False)
        unset = settings.Config()[key]
        monkeypatch.setenv(env_var, env_value)
        cfg = settings.Config()
        from_env = cfg[key]
        assert from_env != unset  # pydantic-settings reads the variable

        cfg.load(config_file)
        assert cfg[key] == from_env  # the file does not replace it

        monkeypatch.delenv(env_var)
        cfg.load(config_file)
        assert cfg[key] != from_env  # without the variable, the file applies

    def test_issue_reproduction(self, tmp_path, monkeypatch):
        """Settings that were missing from the hand-kept mapping now follow the environment."""
        (tmp_path / ".git").mkdir()
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(settings, "SYSTEM_SECRETS_DIR", tmp_path / "nonexistent-system-secrets")
        (tmp_path / CONFIG_FILENAME).write_text(
            json.dumps(
                {
                    "safemode": True,
                    "database.use_tls": True,
                    "jobs.keep_completed": False,
                    "provenance.capture": False,
                    "database.host": "file-host",
                }
            )
        )
        for var, value in {
            "DJ_SAFEMODE": "false",
            "DJ_USE_TLS": "false",
            "DJ_JOBS_KEEP_COMPLETED": "true",
            "DJ_PROVENANCE_CAPTURE": "true",
            "DJ_HOST": "env-host",
        }.items():
            monkeypatch.setenv(var, value)

        cfg = settings._create_config()

        assert cfg.database.host == "env-host"
        assert cfg.safemode is False
        assert cfg.database.use_tls is False
        assert cfg.jobs.keep_completed is True
        assert cfg.provenance.capture is True


class TestStoreSpec:
    """Test external store configuration."""

    def test_get_store_spec_not_configured(self):
        """Test getting unconfigured store raises error."""
        with pytest.raises(DataJointError, match="not configured"):
            dj.config.get_store_spec("nonexistent_store")

    def test_get_store_spec_file_protocol(self):
        """Test file protocol store spec validation."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_file"] = {
                "protocol": "file",
                "location": "/tmp/test",
            }
            spec = dj.config.get_store_spec("test_file")
            assert spec["protocol"] == "file"
            assert spec["location"] == "/tmp/test"
            # Default is now None (no subfolding) instead of DEFAULT_SUBFOLDING
            assert spec["subfolding"] is None
            assert spec["partition_pattern"] is None
            assert spec["token_length"] == 8
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_s3_without_credentials(self):
        """s3 no longer requires access_key/secret_key (#1537) — matches gcs/azure."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_s3"] = {
                "protocol": "s3",
                "endpoint": "s3.amazonaws.com",
                "bucket": "my-bucket",
                "location": "prefix",
            }
            spec = dj.config.get_store_spec("test_s3")
            assert spec["protocol"] == "s3"
            assert "access_key" not in spec and "secret_key" not in spec
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_s3_missing_bucket(self):
        """endpoint/bucket/location stay required for s3."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["bad_s3"] = {
                "protocol": "s3",
                "endpoint": "s3.amazonaws.com",
                "location": "prefix",
                # missing bucket
            }
            with pytest.raises(DataJointError, match="missing"):
                dj.config.get_store_spec("bad_s3")
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_missing_required(self):
        """Test missing required keys raises error."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["bad_store"] = {
                "protocol": "file",
                # missing location
            }
            with pytest.raises(DataJointError, match="missing"):
                dj.config.get_store_spec("bad_store")
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_default_store(self):
        """Test getting default store when store=None."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["default"] = "my_default"
            dj.config.stores["my_default"] = {
                "protocol": "file",
                "location": "/tmp/default",
            }
            # Calling with None should use stores.default
            spec = dj.config.get_store_spec(None)
            assert spec["protocol"] == "file"
            assert spec["location"] == "/tmp/default"
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_empty_name_is_default_store(self):
        """An empty store name (the bare ``@`` in ``<npy@>``) resolves to stores.default."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["default"] = "my_default"
            dj.config.stores["my_default"] = {
                "protocol": "file",
                "location": "/tmp/default",
            }
            assert dj.config.get_store_spec("") == dj.config.get_store_spec(None)
            assert dj.config.get_store_spec("")["location"] == "/tmp/default"
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_empty_name_without_default_raises(self):
        """With no stores.default, the bare ``@`` form names no store: an error, not a guess."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores = {"main": {"protocol": "file", "location": "/tmp/main"}}
            with pytest.raises(DataJointError, match="stores.default is not configured"):
                dj.config.get_store_spec("")
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_empty_name_is_filepath_default(self):
        """For filepath references, an empty store name resolves to stores.filepath_default."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["filepath_default"] = "raw_data"
            dj.config.stores["raw_data"] = {
                "protocol": "file",
                "location": "/data/acquisition",
            }
            spec = dj.config.get_store_spec("", use_filepath_default=True)
            assert spec["location"] == "/data/acquisition"
        finally:
            dj.config.stores = original_stores

    def test_resolve_store_name(self):
        """An empty or missing name resolves to the configured default; a name to itself."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores = {
                "default": "main",
                "filepath_default": "raw_data",
                "main": {"protocol": "file", "location": "/tmp/main"},
                "raw_data": {"protocol": "file", "location": "/data/acquisition"},
                "archive": {"protocol": "file", "location": "/tmp/archive"},
            }
            assert dj.config.resolve_store_name("") == "main"
            assert dj.config.resolve_store_name(None) == "main"
            assert dj.config.resolve_store_name("archive") == "archive"
            assert dj.config.resolve_store_name("", use_filepath_default=True) == "raw_data"
            assert dj.config.resolve_store_name("archive", use_filepath_default=True) == "archive"
        finally:
            dj.config.stores = original_stores

    def test_resolve_store_name_without_default_raises(self):
        """The bare ``@`` form with no stores.default configured is an error."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores = {"main": {"protocol": "file", "location": "/tmp/main"}}
            with pytest.raises(DataJointError, match="stores.default is not configured"):
                dj.config.resolve_store_name("")
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_no_default_configured(self):
        """Test error when stores.default is not configured."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores = {}  # Clear stores
            with pytest.raises(DataJointError, match="stores.default is not configured"):
                dj.config.get_store_spec(None)
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_filepath_default(self):
        """Test filepath_default for filepath references (not part of OAS)."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["default"] = "integrated"
            dj.config.stores["filepath_default"] = "raw_data"
            dj.config.stores["integrated"] = {
                "protocol": "s3",
                "endpoint": "s3.amazonaws.com",
                "bucket": "my-bucket",
                "location": "processed",
                "access_key": "xxx",
                "secret_key": "yyy",
            }
            dj.config.stores["raw_data"] = {
                "protocol": "file",
                "location": "/data/acquisition",
            }

            # Regular default for integrated storage
            spec = dj.config.get_store_spec(None, use_filepath_default=False)
            assert spec["protocol"] == "s3"
            assert spec["location"] == "processed"

            # Filepath default for filepath references
            spec = dj.config.get_store_spec(None, use_filepath_default=True)
            assert spec["protocol"] == "file"
            assert spec["location"] == "/data/acquisition"
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_no_filepath_default(self):
        """Test error when filepath_default not configured but requested."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["default"] = "integrated"
            dj.config.stores["integrated"] = {
                "protocol": "file",
                "location": "/data/store",
            }
            # No filepath_default configured

            with pytest.raises(DataJointError, match="stores.filepath_default is not configured"):
                dj.config.get_store_spec(None, use_filepath_default=True)
        finally:
            dj.config.stores = original_stores

    def test_get_store_spec_explicit_store_ignores_defaults(self):
        """Test that explicit store name bypasses both defaults."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["default"] = "store_a"
            dj.config.stores["filepath_default"] = "store_b"
            dj.config.stores["store_a"] = {"protocol": "file", "location": "/a"}
            dj.config.stores["store_b"] = {"protocol": "file", "location": "/b"}
            dj.config.stores["store_c"] = {"protocol": "file", "location": "/c"}

            # Explicitly naming store_c should work regardless of use_filepath_default
            spec = dj.config.get_store_spec("store_c", use_filepath_default=False)
            assert spec["location"] == "/c"

            spec = dj.config.get_store_spec("store_c", use_filepath_default=True)
            assert spec["location"] == "/c"
        finally:
            dj.config.stores = original_stores


class TestStoreSecrets:
    """Test loading store credentials from secrets directory."""

    def test_load_store_credentials_from_secrets(self, tmp_path):
        """Test loading per-store credentials from .secrets/ directory."""
        # Create secrets directory with store credentials
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        (secrets_dir / "stores.main.access_key").write_text("test_access_key")
        (secrets_dir / "stores.main.secret_key").write_text("test_secret_key")

        # Create a fresh config instance
        cfg = settings.Config()
        original_stores = cfg.stores.copy()
        try:
            # Load secrets
            cfg._load_secrets(secrets_dir)

            # Verify credentials were loaded
            assert "main" in cfg.stores
            assert cfg.stores["main"]["access_key"] == "test_access_key"
            assert cfg.stores["main"]["secret_key"] == "test_secret_key"
        finally:
            cfg.stores = original_stores

    def test_secrets_do_not_override_existing(self, tmp_path):
        """Test that secrets don't override already-configured store settings."""
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        (secrets_dir / "stores.main.access_key").write_text("secret_key")

        cfg = settings.Config()
        original_stores = cfg.stores.copy()
        try:
            # Pre-configure the store with a key
            cfg.stores["main"] = {"access_key": "existing_key"}

            # Load secrets - should not override
            cfg._load_secrets(secrets_dir)

            # Existing key should be preserved
            assert cfg.stores["main"]["access_key"] == "existing_key"
        finally:
            cfg.stores = original_stores

    def test_load_store_arbitrary_attr(self, tmp_path):
        """Plugin-registered adapters can use arbitrary secret-field names."""
        # e.g. an HTTP-based protocol that authenticates with a Bearer token
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        (secrets_dir / "stores.bearer_store.token").write_text("dapibdfXXXX")
        (secrets_dir / "stores.bearer_store.api_key").write_text("ak_yyy")

        cfg = settings.Config()
        original_stores = cfg.stores.copy()
        try:
            cfg._load_secrets(secrets_dir)

            assert cfg.stores["bearer_store"]["token"] == "dapibdfXXXX"
            assert cfg.stores["bearer_store"]["api_key"] == "ak_yyy"
        finally:
            cfg.stores = original_stores


class TestStoreEnv:
    """Test DJ_STORES env var and DJ_IGNORE_CONFIG_FILE flag."""

    @pytest.fixture(autouse=True)
    def _isolate_dj_env(self, monkeypatch):
        """Clear ambient DJ_* env vars so tests are isolated from the developer's shell.

        pydantic-settings reads any DJ_* prefixed variable and merges it into the
        settings object; a developer with ``DJ_HOST``/``DJ_USER``/``DJ_PASS``/
        ``DJ_PORT``/``DJ_BACKEND`` exported (e.g. from a local ``.env``) would
        otherwise see assertions on the config's defaults or file-loaded values
        fail here even though the test's own contract is unrelated.
        """
        for var in ("DJ_HOST", "DJ_USER", "DJ_PASS", "DJ_PORT", "DJ_BACKEND"):
            monkeypatch.delenv(var, raising=False)

    def _isolate_filesystem(self, monkeypatch, tmp_path):
        """chdir into a tmp_path with a .git sentinel so find_config_file stops there."""
        (tmp_path / ".git").mkdir()
        monkeypatch.chdir(tmp_path)
        # Defend against a /run/secrets/datajoint/ on the host
        monkeypatch.setattr(settings, "SYSTEM_SECRETS_DIR", tmp_path / "nonexistent-system-secrets")

    def test_dj_stores_sets_stores_dict(self, monkeypatch, tmp_path):
        self._isolate_filesystem(monkeypatch, tmp_path)
        monkeypatch.setenv(
            "DJ_STORES",
            '{"uc":{"protocol":"http","token":"dapibd","workspace_url":"https://x"}}',
        )

        with pytest.warns(UserWarning):  # "No datajoint.json found"
            cfg = settings._create_config()

        assert cfg.stores["uc"]["protocol"] == "http"
        assert cfg.stores["uc"]["token"] == "dapibd"
        assert cfg.stores["uc"]["workspace_url"] == "https://x"

    def test_dj_stores_overrides_config_file(self, monkeypatch, tmp_path):
        self._isolate_filesystem(monkeypatch, tmp_path)
        (tmp_path / CONFIG_FILENAME).write_text('{"stores": {"main": {"protocol": "s3", "location": "from-file"}}}')
        monkeypatch.setenv(
            "DJ_STORES",
            '{"main": {"protocol": "http", "location": "from-env"}}',
        )

        cfg = settings._create_config()

        assert cfg.stores["main"]["protocol"] == "http"
        assert cfg.stores["main"]["location"] == "from-env"

    def test_dj_stores_invalid_json_raises(self, monkeypatch, tmp_path):
        self._isolate_filesystem(monkeypatch, tmp_path)
        monkeypatch.setenv("DJ_STORES", "{not json")
        with pytest.raises(ValueError, match="DJ_STORES.*invalid JSON"):
            settings._create_config()

    def test_dj_stores_non_object_raises(self, monkeypatch, tmp_path):
        self._isolate_filesystem(monkeypatch, tmp_path)
        monkeypatch.setenv("DJ_STORES", '["a", "b"]')
        with pytest.raises(ValueError, match="DJ_STORES must be a JSON object"):
            settings._create_config()

    def test_dj_stores_plus_secrets_dir(self, monkeypatch, tmp_path):
        """Secrets dir fills attrs that DJ_STORES omits."""
        self._isolate_filesystem(monkeypatch, tmp_path)
        # config file lets find_secrets_dir locate .secrets/ next to it
        (tmp_path / CONFIG_FILENAME).write_text("{}")
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        (secrets_dir / "stores.uc.token").write_text("from-secrets")
        monkeypatch.setenv("DJ_STORES", '{"uc": {"protocol": "http"}}')

        cfg = settings._create_config()

        assert cfg.stores["uc"]["protocol"] == "http"
        assert cfg.stores["uc"]["token"] == "from-secrets"

    def test_ignore_config_file_skips_json(self, monkeypatch, tmp_path):
        self._isolate_filesystem(monkeypatch, tmp_path)
        (tmp_path / CONFIG_FILENAME).write_text('{"database": {"host": "should-not-load"}}')
        monkeypatch.setenv("DJ_IGNORE_CONFIG_FILE", "true")

        cfg = settings._create_config()

        assert cfg.database.host == "localhost"

    def test_ignore_config_file_skips_secrets(self, monkeypatch, tmp_path):
        self._isolate_filesystem(monkeypatch, tmp_path)
        # Place secrets where find_secrets_dir would find them if not ignored
        monkeypatch.setattr(settings, "SYSTEM_SECRETS_DIR", tmp_path / SECRETS_DIRNAME)
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        (secrets_dir / "database.password").write_text("should-not-load")
        monkeypatch.setenv("DJ_IGNORE_CONFIG_FILE", "true")

        cfg = settings._create_config()

        assert cfg.database.password is None

    def test_ignore_config_file_default_loads_both(self, monkeypatch, tmp_path):
        """Default (env unset) preserves today's behavior."""
        self._isolate_filesystem(monkeypatch, tmp_path)
        (tmp_path / CONFIG_FILENAME).write_text('{"database": {"host": "from-file"}}')
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        (secrets_dir / "database.user").write_text("dbuser")
        monkeypatch.delenv("DJ_IGNORE_CONFIG_FILE", raising=False)

        cfg = settings._create_config()

        assert cfg.database.host == "from-file"
        assert cfg.database.user == "dbuser"


class TestDisplaySettings:
    """Test display-related settings."""

    def test_display_limit(self):
        """Test display limit setting."""
        original = dj.config.display.limit
        try:
            dj.config.display.limit = 50
            assert dj.config.display.limit == 50
        finally:
            dj.config.display.limit = original

    def test_diagram_fontname_default(self, monkeypatch):
        """Diagram labels default to Helvetica."""
        from datajoint.settings import DisplaySettings

        monkeypatch.delenv("DJ_DIAGRAM_FONTNAME", raising=False)
        assert DisplaySettings().diagram_fontname == "Helvetica"

    def test_diagram_fontname_from_env(self, monkeypatch):
        """DJ_DIAGRAM_FONTNAME sets display.diagram_fontname, and outranks a config file value."""
        from datajoint.settings import ENV_VAR_MAPPING, DisplaySettings

        monkeypatch.setenv("DJ_DIAGRAM_FONTNAME", "Roboto Slab")
        assert DisplaySettings().diagram_fontname == "Roboto Slab"
        assert ENV_VAR_MAPPING["display.diagram_fontname"] == "DJ_DIAGRAM_FONTNAME"

    def test_diagram_fontname_rejects_empty(self):
        """An empty name would let Graphviz fall back to Times."""
        with pytest.raises(ValidationError):
            dj.config.display.diagram_fontname = ""
        assert dj.config.display.diagram_fontname == "Helvetica"


class TestCachePaths:
    """Test cache path settings."""

    def test_query_cache_path_string(self):
        """Test setting query_cache path as string."""
        original = dj.config.query_cache
        try:
            dj.config.query_cache = "/tmp/cache"
            assert dj.config.query_cache == Path("/tmp/cache")
        finally:
            dj.config.query_cache = original

    def test_query_cache_path_none(self):
        """Test query_cache path can be None."""
        original = dj.config.query_cache
        try:
            dj.config.query_cache = None
            assert dj.config.query_cache is None
        finally:
            dj.config.query_cache = original


class TestSaveTemplate:
    """Test save_template method for creating configuration templates."""

    def test_save_minimal_template(self, tmp_path):
        """Test creating a minimal template."""
        config_path = tmp_path / "datajoint.json"
        result = dj.config.save_template(config_path, minimal=True, create_secrets_dir=False)

        assert result == config_path.absolute()
        assert config_path.exists()

        import json

        with open(config_path) as f:
            content = json.load(f)

        assert "database" in content
        assert content["database"]["backend"] == "postgresql"
        assert content["database"]["host"] == "localhost"
        # No port: it follows the backend, so changing only the backend selects MySQL's port
        assert "port" not in content["database"]
        # Minimal template should not have credentials
        assert "password" not in content["database"]
        assert "user" not in content["database"]

    def test_save_full_template(self, tmp_path):
        """Test creating a full template."""
        config_path = tmp_path / "datajoint.json"
        result = dj.config.save_template(config_path, minimal=False, create_secrets_dir=False)

        assert result == config_path.absolute()
        assert config_path.exists()

        import json

        with open(config_path) as f:
            content = json.load(f)

        # Full template should have all settings groups
        assert "database" in content
        assert content["database"]["backend"] == "postgresql"
        assert "port" not in content["database"]
        assert "connection" in content
        assert "display" in content
        assert "stores" in content
        assert "loglevel" in content
        assert "safemode" in content
        # Verify stores structure
        assert "default" in content["stores"]
        assert "main" in content["stores"]
        assert content["stores"]["default"] == "main"
        assert content["stores"]["main"]["protocol"] == "file"
        # But still no credentials
        assert "password" not in content["database"]
        assert "user" not in content["database"]

    def test_save_template_creates_secrets_dir(self, tmp_path):
        """Test that save_template creates .secrets/ directory."""
        config_path = tmp_path / "datajoint.json"
        dj.config.save_template(config_path, create_secrets_dir=True)

        secrets_dir = tmp_path / SECRETS_DIRNAME
        assert secrets_dir.exists()
        assert secrets_dir.is_dir()

        # Check placeholder files created
        assert (secrets_dir / "database.user").exists()
        assert (secrets_dir / "database.password").exists()

        # Check .gitignore created
        gitignore = secrets_dir / ".gitignore"
        assert gitignore.exists()
        assert "*" in gitignore.read_text()

    def test_save_template_refuses_overwrite(self, tmp_path):
        """Test that save_template won't overwrite existing file."""
        config_path = tmp_path / "datajoint.json"
        config_path.write_text("{}")

        with pytest.raises(FileExistsError, match="already exists"):
            dj.config.save_template(config_path)

    def test_save_template_secrets_dir_idempotent(self, tmp_path):
        """Test that creating secrets dir doesn't overwrite existing secrets."""
        config_path = tmp_path / "datajoint.json"
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()

        # Pre-populate a secret
        password_file = secrets_dir / "database.password"
        password_file.write_text("existing_password")

        dj.config.save_template(config_path, create_secrets_dir=True)

        # Original password should be preserved
        assert password_file.read_text() == "existing_password"


class TestStorePrefixes:
    """Tests for storage section prefix configuration and validation."""

    def test_default_prefixes(self):
        """Test that default prefixes are set correctly."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_store"] = {
                "protocol": "file",
                "location": "/tmp/test",
            }

            spec = dj.config.get_store_spec("test_store")
            assert spec["hash_prefix"] == "_hash"
            assert spec["schema_prefix"] == "_schema"
            assert spec["filepath_prefix"] is None
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)

    def test_custom_prefixes(self):
        """Test configuring custom prefixes."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_store"] = {
                "protocol": "file",
                "location": "/tmp/test",
                "hash_prefix": "content_addressed",
                "schema_prefix": "structured_data",
                "filepath_prefix": "user_files",
            }

            spec = dj.config.get_store_spec("test_store")
            assert spec["hash_prefix"] == "content_addressed"
            assert spec["schema_prefix"] == "structured_data"
            assert spec["filepath_prefix"] == "user_files"
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)

    def test_prefix_overlap_hash_and_schema(self):
        """Test that overlapping hash and schema prefixes are rejected."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_store"] = {
                "protocol": "file",
                "location": "/tmp/test",
                "hash_prefix": "managed",
                "schema_prefix": "managed/schema",  # Nested under hash
            }

            with pytest.raises(DataJointError, match=r"overlap.*mutually exclusive"):
                dj.config.get_store_spec("test_store")
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)

    def test_prefix_overlap_schema_and_filepath(self):
        """Test that overlapping schema and filepath prefixes are rejected."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_store"] = {
                "protocol": "file",
                "location": "/tmp/test",
                "schema_prefix": "data",
                "filepath_prefix": "data/files",  # Nested under schema
            }

            with pytest.raises(DataJointError, match=r"overlap.*mutually exclusive"):
                dj.config.get_store_spec("test_store")
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)

    def test_prefix_overlap_reverse_nesting(self):
        """Test that parent-child relationship is detected in either direction."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_store"] = {
                "protocol": "file",
                "location": "/tmp/test",
                "hash_prefix": "dj/managed/hash",  # Child
                "schema_prefix": "dj/managed",  # Parent
            }

            with pytest.raises(DataJointError, match=r"overlap.*mutually exclusive"):
                dj.config.get_store_spec("test_store")
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)

    def test_non_overlapping_prefixes_accepted(self):
        """Test that non-overlapping prefixes are accepted."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_store"] = {
                "protocol": "file",
                "location": "/tmp/test",
                "hash_prefix": "hash_store",
                "schema_prefix": "schema_store",
                "filepath_prefix": "user_files",
            }

            # Should not raise
            spec = dj.config.get_store_spec("test_store")
            assert spec["hash_prefix"] == "hash_store"
            assert spec["schema_prefix"] == "schema_store"
            assert spec["filepath_prefix"] == "user_files"
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)

    def test_similar_prefix_names_allowed(self):
        """Test that prefixes with similar names but no nesting are allowed."""
        original_stores = dj.config.stores.copy()
        try:
            dj.config.stores["test_store"] = {
                "protocol": "file",
                "location": "/tmp/test",
                "hash_prefix": "managed_hash",
                "schema_prefix": "managed_schema",  # Similar name, but separate
                "filepath_prefix": None,
            }

            # Should not raise - these are separate paths
            spec = dj.config.get_store_spec("test_store")
            assert spec["hash_prefix"] == "managed_hash"
            assert spec["schema_prefix"] == "managed_schema"
        finally:
            dj.config.stores.clear()
            dj.config.stores.update(original_stores)


class TestDatabaseNameConfiguration:
    """Test database.name configuration."""

    def test_database_name_default_is_none(self):
        """Database name defaults to None when not configured."""
        from datajoint.settings import DatabaseSettings

        s = DatabaseSettings()
        assert s.name is None

    def test_database_name_env_var(self, monkeypatch):
        """DJ_DATABASE_NAME environment variable sets database name."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_DATABASE_NAME", "my_database")
        s = DatabaseSettings()
        assert s.name == "my_database"

    def test_database_name_from_config_file(self, tmp_path, monkeypatch):
        """Load database name from config file."""
        import json

        from datajoint.settings import Config

        config_file = tmp_path / "test_config.json"
        config_file.write_text(json.dumps({"database": {"name": "custom_db", "host": "localhost"}}))

        monkeypatch.delenv("DJ_DATABASE_NAME", raising=False)
        monkeypatch.delenv("DJ_HOST", raising=False)

        cfg = Config()
        cfg.load(config_file)
        assert cfg.database.name == "custom_db"

    def test_database_name_dict_access(self):
        """Dict-style access reads and writes database name."""
        original = dj.config.database.name
        try:
            dj.config.database.name = "test_db"
            assert dj.config["database.name"] == "test_db"
        finally:
            dj.config.database.name = original

    def test_database_name_override_context_manager(self):
        """Override context manager temporarily sets database name."""
        original = dj.config.database.name
        with dj.config.override(database__name="override_db"):
            assert dj.config.database.name == "override_db"
        assert dj.config.database.name == original

    def test_database_prefix_empty_no_warning(self):
        """Empty database_prefix does not emit DeprecationWarning at config load."""
        import warnings

        from datajoint.settings import DatabaseSettings

        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            DatabaseSettings()
            deprecation_warnings = [
                x for x in w if issubclass(x.category, DeprecationWarning) and "database_prefix" in str(x.message)
            ]
            assert len(deprecation_warnings) == 0


class TestBackendConfiguration:
    """Test database backend configuration and port auto-detection."""

    @pytest.fixture(autouse=True)
    def _isolate_dj_env(self, monkeypatch):
        """Clear ambient DJ_* env vars so tests are isolated from the developer's shell.

        ``DatabaseSettings()`` reads ``DJ_HOST``/``DJ_USER``/``DJ_PASS``/
        ``DJ_PORT``/``DJ_BACKEND`` from the process env; leaked values would
        otherwise fail assertions on backend defaults and auto-detected ports.
        Individual tests may still ``monkeypatch.setenv(...)`` to test explicit
        settings — the fixture runs first, so their setenv wins.
        """
        for var in ("DJ_HOST", "DJ_USER", "DJ_PASS", "DJ_PORT", "DJ_BACKEND"):
            monkeypatch.delenv(var, raising=False)

    def test_backend_default(self):
        """Test default backend is postgresql on port 5432."""
        from datajoint.settings import DatabaseSettings

        settings = DatabaseSettings()
        assert settings.backend == "postgresql"
        assert settings.port == 5432
        assert "backend" not in settings.model_fields_set

    def test_backend_mysql_env_var(self, monkeypatch):
        """DJ_BACKEND=mysql selects MySQL on port 3306 and counts as set explicitly."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", "mysql")
        settings = DatabaseSettings()
        assert settings.backend == "mysql"
        assert settings.port == 3306
        assert "backend" in settings.model_fields_set

    @pytest.mark.parametrize(("backend", "port"), [(None, 5432), ("postgresql", 5432), ("mysql", 3306)])
    def test_created_config_port_follows_dj_backend(self, monkeypatch, backend, port):
        """The config that connections read takes its port from DJ_BACKEND when DJ_PORT is unset."""
        from datajoint.settings import _create_config

        monkeypatch.setenv("DJ_IGNORE_CONFIG_FILE", "true")
        if backend is not None:
            monkeypatch.setenv("DJ_BACKEND", backend)
        cfg = _create_config()
        assert cfg.database.backend == (backend or "postgresql")
        assert cfg.database.port == port
        assert cfg["database.port"] == port
        assert "port" not in cfg.database.model_fields_set

    def test_backend_postgresql(self, monkeypatch):
        """Test PostgreSQL backend with auto port."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", "postgresql")
        settings = DatabaseSettings()
        assert settings.backend == "postgresql"
        assert settings.port == 5432

    def test_backend_explicit_port_overrides(self, monkeypatch):
        """Test explicit port overrides auto-detection."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", "postgresql")
        monkeypatch.setenv("DJ_PORT", "9999")
        settings = DatabaseSettings()
        assert settings.backend == "postgresql"
        assert settings.port == 9999

    def test_backend_env_var(self, monkeypatch):
        """Test DJ_BACKEND environment variable."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", "postgresql")
        settings = DatabaseSettings()
        assert settings.backend == "postgresql"
        assert settings.port == 5432

    def test_port_env_var_overrides_backend_default(self, monkeypatch):
        """Test DJ_PORT overrides backend auto-detection."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", "postgresql")
        monkeypatch.setenv("DJ_PORT", "8888")
        settings = DatabaseSettings()
        assert settings.backend == "postgresql"
        assert settings.port == 8888

    def test_invalid_backend(self, monkeypatch):
        """An invalid backend raises a DataJointError that lists the valid values."""
        # Imported here: another unit test re-imports the datajoint modules.
        from datajoint.errors import DataJointError
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", "sqlite")
        with pytest.raises(DataJointError, match="Valid values: 'mysql', 'postgresql', 'duckdb'"):
            DatabaseSettings()

    def test_invalid_backend_assignment(self):
        """Assigning an invalid backend raises the same error and keeps the backend."""
        # Imported here: another unit test re-imports the datajoint modules.
        from datajoint.errors import DataJointError
        from datajoint.settings import DatabaseSettings

        settings = DatabaseSettings()
        with pytest.raises(DataJointError, match="'oracle'.*Valid values: 'mysql', 'postgresql'"):
            settings.backend = "oracle"
        with pytest.raises(DataJointError, match="Valid values"):
            settings.backend = ""
        assert settings.backend == "postgresql"
        assert "backend" not in settings.model_fields_set

    @pytest.mark.parametrize("value", ["MySQL", "MYSQL", " mysql "])
    def test_backend_env_any_case(self, monkeypatch, value):
        """DJ_BACKEND is read in any case and normalized to lowercase."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", value)
        settings = DatabaseSettings()
        assert settings.backend == "mysql"
        assert settings.port == 3306
        assert "backend" in settings.model_fields_set

    def test_backend_assignment_any_case(self):
        from datajoint.settings import DatabaseSettings

        settings = DatabaseSettings()
        settings.backend = "MySQL"
        assert (settings.backend, settings.port) == ("mysql", 3306)
        settings.backend = "PostgreSQL"
        assert (settings.backend, settings.port) == ("postgresql", 5432)

    @pytest.mark.parametrize("value", ["", "  "])
    def test_empty_backend_env_is_not_set(self, monkeypatch, value):
        """An empty DJ_BACKEND counts as not set: the default backend, not set explicitly."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", value)
        settings = DatabaseSettings()
        assert settings.backend == "postgresql"
        assert settings.port == 5432
        assert "backend" not in settings.model_fields_set

    def test_empty_backend_env_does_not_hide_config_file(self, monkeypatch, tmp_path):
        """With DJ_BACKEND empty, the backend in datajoint.json applies."""
        import json

        from datajoint.settings import Config

        monkeypatch.setenv("DJ_BACKEND", "")
        config_file = tmp_path / "datajoint.json"
        config_file.write_text(json.dumps({"database": {"backend": "mysql"}}))
        cfg = Config()
        cfg.load(config_file)
        assert (cfg.database.backend, cfg.database.port) == ("mysql", 3306)

    def test_config_file_backend(self, tmp_path, monkeypatch):
        """Test loading backend from config file."""
        import json

        from datajoint.settings import Config

        config_file = tmp_path / "test_config.json"
        config_file.write_text(json.dumps({"database": {"backend": "postgresql", "host": "db.example.com", "port": 5432}}))

        # Clear env vars so file values take effect
        monkeypatch.delenv("DJ_BACKEND", raising=False)
        monkeypatch.delenv("DJ_HOST", raising=False)
        monkeypatch.delenv("DJ_PORT", raising=False)

        cfg = Config()
        cfg.load(config_file)
        assert cfg.database.backend == "postgresql"
        assert cfg.database.port == 5432
        assert cfg.database.host == "db.example.com"

    def test_global_config_backend(self):
        """Test global config has backend configuration."""
        # Global config has a backend field (conftest fixtures may have set it)
        assert hasattr(dj.config.database, "backend")
        # Backend should be one of the valid values
        assert dj.config.database.backend in ["mysql", "postgresql"]
        # Port should be set (either 3306 or 5432 or custom)
        assert isinstance(dj.config.database.port, int)
        assert 1 <= dj.config.database.port <= 65535

    def test_port_follows_backend_when_not_set(self):
        """A port that was not set follows changes of the backend on a live config."""
        from datajoint.settings import DatabaseSettings

        settings = DatabaseSettings()
        assert settings.port == 5432

        settings.backend = "mysql"
        assert settings.port == 3306
        settings.backend = "postgresql"
        assert settings.port == 5432
        assert "port" not in settings.model_fields_set

    def test_explicit_port_survives_backend_change(self, monkeypatch):
        """A port that was set, by assignment or DJ_PORT, is kept when the backend changes."""
        from datajoint.settings import DatabaseSettings

        settings = DatabaseSettings()
        settings.port = 6543
        settings.backend = "mysql"
        assert settings.port == 6543

        monkeypatch.setenv("DJ_PORT", "3307")
        settings = DatabaseSettings()
        settings.backend = "mysql"
        assert settings.port == 3307

    def test_port_none_returns_to_backend_default(self):
        """Setting the port to None makes it follow the backend again."""
        from datajoint.settings import DatabaseSettings

        settings = DatabaseSettings()
        settings.port = 6543
        settings.port = None
        assert settings.port == 5432
        settings.backend = "mysql"
        assert settings.port == 3306

    def test_config_file_mysql_backend_without_port(self, tmp_path):
        """backend: mysql in datajoint.json, without a port, connects on port 3306."""
        import json

        from datajoint.settings import Config

        config_file = tmp_path / "datajoint.json"
        config_file.write_text(json.dumps({"database": {"backend": "mysql", "host": "db.example.com"}}))

        cfg = Config()
        assert cfg.database.port == 5432
        cfg.load(config_file)
        assert cfg.database.backend == "mysql"
        assert cfg.database.port == 3306
        assert "backend" in cfg.database.model_fields_set

    def test_mysql_backend_with_explicit_port(self, monkeypatch):
        """Test MySQL backend with explicit non-default port."""
        from datajoint.settings import DatabaseSettings

        monkeypatch.setenv("DJ_BACKEND", "mysql")
        monkeypatch.setenv("DJ_PORT", "3307")
        settings = DatabaseSettings()
        assert settings.backend == "mysql"
        assert settings.port == 3307

    def test_backend_field_in_env_var_mapping(self):
        """Test that backend is mapped to DJ_BACKEND in ENV_VAR_MAPPING."""
        from datajoint.settings import ENV_VAR_MAPPING

        assert "database.backend" in ENV_VAR_MAPPING
        assert ENV_VAR_MAPPING["database.backend"] == "DJ_BACKEND"


class TestInMemoryResourceSettings:
    """database.duckdb.memory_limit, threads and temp_directory of the in-memory backend."""

    @pytest.fixture(autouse=True)
    def _isolate_dj_env(self, monkeypatch):
        for var in ("DJ_DUCKDB_MEMORY_LIMIT", "DJ_DUCKDB_THREADS", "DJ_DUCKDB_TEMP_DIRECTORY"):
            monkeypatch.delenv(var, raising=False)

    def test_defaults_keep_duckdb_defaults(self):
        from datajoint.settings import DatabaseSettings

        settings = DatabaseSettings().duckdb
        assert (settings.memory_limit, settings.threads, settings.temp_directory) == (None, None, None)

    @pytest.mark.parametrize(
        "value",
        [
            "4GB",
            "512MiB",
            "1.5gb",
            "50%",
            "100%",
            " 2 GB ",
            "100B",
            "4G",
            "4g",
            "4 gigabytes",
            "1 terabyte",
            "1e9B",
            "1E3MB",
            ".5GB",
            "4 GiB",
            "2tib",
            "800 bytes",
        ],
    )
    def test_memory_limit_accepted(self, value):
        from datajoint.settings import DuckDBSettings

        assert DuckDBSettings(memory_limit=value).memory_limit == value.strip()

    @pytest.mark.parametrize(
        "value", ["4", "1e9", "lots", "-1GB", "+4GB", "0GB", "150%", "4 GBs", "4PB", "4gi", "4 gigs", "4 kibibytes"]
    )
    def test_memory_limit_refused(self, value):
        from datajoint.settings import DuckDBSettings

        with pytest.raises(ValidationError, match="memory_limit"):
            DuckDBSettings(memory_limit=value)

    @pytest.mark.parametrize("value", [0, -2, "many"])
    def test_threads_refused(self, value):
        from datajoint.settings import DuckDBSettings

        with pytest.raises(ValidationError):
            DuckDBSettings(threads=value)

    def test_temp_directory_refuses_empty(self):
        from datajoint.settings import DuckDBSettings

        with pytest.raises(ValidationError):
            DuckDBSettings(temp_directory="")

    def test_read_from_environment(self, monkeypatch):
        monkeypatch.setenv("DJ_DUCKDB_MEMORY_LIMIT", "2GB")
        monkeypatch.setenv("DJ_DUCKDB_THREADS", "4")
        monkeypatch.setenv("DJ_DUCKDB_TEMP_DIRECTORY", "/scratch/spill")
        cfg = settings.Config()
        assert (
            cfg["database.duckdb.memory_limit"],
            cfg["database.duckdb.threads"],
            cfg["database.duckdb.temp_directory"],
        ) == ("2GB", 4, "/scratch/spill")

    def test_generic_variable_names_are_not_read(self, monkeypatch):
        """Variables of other tools with the same short names do not reach these settings."""
        monkeypatch.setenv("DJ_THREADS", "abc")
        monkeypatch.setenv("DJ_TEMP_DIRECTORY", "")
        monkeypatch.setenv("DJ_MEMORY_LIMIT", "lots")
        cfg = settings.Config()
        assert cfg["database.duckdb.threads"] is None

    def test_config_file_sets_them(self, tmp_path):
        config_file = tmp_path / CONFIG_FILENAME
        config_file.write_text(json.dumps({"database": {"duckdb": {"threads": 2}}, "database.duckdb.memory_limit": "1GB"}))
        cfg = settings.Config()
        cfg.load(config_file)
        assert (cfg["database.duckdb.threads"], cfg["database.duckdb.memory_limit"]) == (2, "1GB")

    def test_assignment_is_validated(self):
        with pytest.raises(ValidationError):
            dj.config.database.duckdb.threads = 0
        with pytest.raises(ValidationError):
            dj.config["database.duckdb.memory_limit"] = "lots"
        with dj.config.override(database__duckdb__memory_limit="1GB"):
            assert dj.config["database.duckdb.memory_limit"] == "1GB"
        assert dj.config["database.duckdb.memory_limit"] is None


class TestInMemoryBackendPort:
    """The in-memory backend has no port, and a port that was not set follows the backend."""

    @pytest.fixture(autouse=True)
    def _isolate_dj_env(self, monkeypatch):
        for var in ("DJ_BACKEND", "DJ_PORT"):
            monkeypatch.delenv(var, raising=False)

    def test_port_follows_the_backend(self):
        database = settings.DatabaseSettings()
        ports = {}
        for backend in ("duckdb", "mysql", "DuckDB", "postgresql"):
            database.backend = backend
            ports[backend] = database.port
        assert ports == {"duckdb": None, "mysql": 3306, "DuckDB": None, "postgresql": 5432}
        assert "port" not in database.model_fields_set

    def test_override_restores_a_nested_setting_as_not_set(self):
        cfg = settings.Config()
        with cfg.override(database__backend="duckdb", database__duckdb__threads=2):
            assert (cfg.database.port, cfg.database.duckdb.threads) == (None, 2)
        assert (cfg.database.backend, cfg.database.port, cfg.database.duckdb.threads) == ("postgresql", 5432, None)
        assert "backend" not in cfg.database.model_fields_set
        assert "threads" not in cfg.database.duckdb.model_fields_set


class TestBackendEnvAtImport:
    """DJ_BACKEND as set before ``import datajoint``, checked in a fresh interpreter."""

    SCRIPT = "import datajoint as dj\ndb = dj.config.database\nprint(db.backend, db.port, 'backend' in db.model_fields_set)\n"

    @staticmethod
    def _import_with(tmp_path, backend):
        import os
        import subprocess
        import sys

        env = {k: v for k, v in os.environ.items() if not k.startswith("DJ_")}
        env.update(DJ_BACKEND=backend, DJ_IGNORE_CONFIG_FILE="true")
        return subprocess.run(
            [sys.executable, "-c", TestBackendEnvAtImport.SCRIPT],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )

    @pytest.mark.parametrize(
        ("backend", "expected"),
        [
            ("MySQL", "mysql 3306 True"),
            ("POSTGRESQL", "postgresql 5432 True"),
            ("", "postgresql 5432 False"),
        ],
    )
    def test_import_succeeds(self, tmp_path, backend, expected):
        result = self._import_with(tmp_path, backend)
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip().splitlines()[-1] == expected

    def test_import_invalid_backend_lists_valid_values(self, tmp_path):
        result = self._import_with(tmp_path, "oracle")
        assert result.returncode != 0
        assert "DataJointError" in result.stderr
        assert "Invalid database backend 'oracle'" in result.stderr
        assert "Valid values: 'mysql', 'postgresql'" in result.stderr
        assert "literal_error" not in result.stderr


class TestLogLevel:
    """The log level setting accepts any case (DJ_LOG_LEVEL=error)."""

    @pytest.fixture(autouse=True)
    def _restore_log_level(self):
        level = settings.logger.level
        yield
        settings.logger.setLevel(level)

    @pytest.mark.parametrize("value", ["error", "Error", "ERROR"])
    def test_env_var_in_any_case(self, monkeypatch, value):
        monkeypatch.setenv("DJ_LOG_LEVEL", value)
        cfg = settings.Config()
        assert cfg.loglevel == "ERROR"
        assert settings.logger.level == ERROR

    def test_assignment_in_any_case(self):
        cfg = settings.Config()
        cfg.loglevel = "debug"
        assert cfg.loglevel == "DEBUG"
        cfg["loglevel"] = "warning"
        assert cfg.loglevel == "WARNING"

    def test_unknown_level_still_rejected(self):
        cfg = settings.Config()
        with pytest.raises(ValidationError):
            cfg.loglevel = "verbose"


def _import_datajoint(cwd, code="import datajoint", **env):
    """Run ``code`` (by default, import datajoint) in a new process in ``cwd``; return the completed process."""
    src = Path(dj.__file__).resolve().parents[1]
    environ = {k: v for k, v in os.environ.items() if not k.startswith("DJ_")}
    environ.update(PYTHONPATH=str(src), DJ_LOG_STREAM="stdout", **env)
    result = subprocess.run([sys.executable, "-c", code], cwd=cwd, env=environ, capture_output=True, text=True, timeout=120)
    return result


_PRINT_LEVEL = "import datajoint; print(datajoint.logger.getEffectiveLevel())"


class TestImportTimeLogging:
    """Settings loaded at import: their records reach the datajoint handler, and their log level applies."""

    @pytest.fixture
    def project(self, tmp_path):
        (tmp_path / ".git").mkdir()
        (tmp_path / CONFIG_FILENAME).write_text('{"safemode": true}')
        return tmp_path

    def test_lowercase_log_level_does_not_break_import(self, project):
        result = _import_datajoint(project, DJ_LOG_LEVEL="error")
        assert result.returncode == 0, result.stderr

    @pytest.mark.parametrize("value", ["bogus", " info", "jobs"])
    def test_invalid_log_level_at_import_names_the_variable(self, project, value):
        """An invalid DJ_LOG_LEVEL fails at import with the settings error that names it and lists the levels."""
        result = _import_datajoint(project, DJ_LOG_LEVEL=value)
        assert result.returncode != 0
        assert "Unknown level" not in result.stderr
        assert "DJ_LOG_LEVEL" in result.stderr
        assert "'DEBUG', 'INFO', 'WARNING', 'ERROR' or 'CRITICAL'" in result.stderr

    def test_import_is_quiet_at_default_level(self, project):
        """Loading the config file found at import prints nothing at the default INFO level."""
        result = _import_datajoint(project)
        assert result.returncode == 0, result.stderr
        assert result.stdout == ""

    def test_config_file_loaded_at_import_is_logged_at_debug(self, project):
        result = _import_datajoint(project, DJ_LOG_LEVEL="debug")
        assert result.returncode == 0, result.stderr
        assert f"Loading configuration from {project / CONFIG_FILENAME}" in result.stdout

    @pytest.mark.parametrize("name, level", [("WARNING", WARNING), ("debug", DEBUG)])
    def test_log_level_from_config_file_applies_at_import(self, project, name, level):
        """A loglevel set in datajoint.json is the logger's level after import (it used to be reset to INFO)."""
        (project / CONFIG_FILENAME).write_text(f'{{"loglevel": "{name}"}}')
        result = _import_datajoint(project, code=_PRINT_LEVEL)
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines()[-1] == str(level)

    def test_env_var_log_level_beats_config_file_at_import(self, project):
        (project / CONFIG_FILENAME).write_text('{"loglevel": "DEBUG"}')
        result = _import_datajoint(project, code=_PRINT_LEVEL, DJ_LOG_LEVEL="error")
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines()[-1] == str(ERROR)

    def test_explicit_load_is_logged_at_info(self, tmp_path, caplog):
        path = tmp_path / CONFIG_FILENAME
        path.write_text('{"safemode": true}')
        cfg = settings.Config()
        with caplog.at_level("INFO", logger="datajoint"):
            cfg.load(path)
        assert any(r.levelname == "INFO" and f"Loading configuration from {path}" in r.message for r in caplog.records)


@pytest.mark.skipif(not hasattr(os, "getuid"), reason="requires POSIX file ownership")
class TestDiscoveredFileOwnership:
    """The config search skips files another user could have placed where they are found."""

    FOREIGN_UID = 54321

    @pytest.fixture
    def mark(self, monkeypatch, tmp_path):
        """Patch ``os.stat``/``lstat``/``fstat`` to report chosen owners and permissions.

        Returns ``mark(path, uid=None, world_writable=False, sticky=False, only=None)``,
        which applies to the directory entry at ``path`` itself (a symbolic link
        is marked, not its target). ``only`` limits the change to the named
        functions. Entries not marked keep their real owner and lose any
        world-write and sticky bits, so the host's own ``/tmp`` does not affect
        the outcome.
        """
        real = {name: getattr(os, name) for name in ("stat", "lstat", "fstat")}
        overrides: dict[tuple[int, int], dict] = {}

        def wrap(name):
            def fake(*args, **kwargs):
                st = real[name](*args, **kwargs)
                fields = list(st)
                mode = fields[stat.ST_MODE] & ~(stat.S_IWOTH | stat.S_ISVTX)
                spec = overrides.get((st.st_dev, st.st_ino))
                if spec is not None and name in spec["only"]:
                    mode |= spec["bits"]
                    if spec["uid"] is not None:
                        fields[stat.ST_UID] = spec["uid"]
                fields[stat.ST_MODE] = mode
                return os.stat_result(fields)

            return fake

        for name in real:
            monkeypatch.setattr(os, name, wrap(name))
        monkeypatch.setattr(settings, "SYSTEM_SECRETS_DIR", tmp_path / "nonexistent-system-secrets")

        def mark(path, *, uid=None, world_writable=False, sticky=False, only=("stat", "lstat", "fstat")):
            st = real["lstat"](path)
            bits = (stat.S_IWOTH if world_writable else 0) | (stat.S_ISVTX if sticky else 0)
            overrides[(st.st_dev, st.st_ino)] = {"uid": uid, "bits": bits, "only": only}

        return mark

    @pytest.fixture
    def shared(self, tmp_path):
        """A shared directory holding a config file, with the user's project below it."""
        shared = tmp_path / "shared"
        project = shared / "project"
        project.mkdir(parents=True)
        (shared / CONFIG_FILENAME).write_text('{"database": {"host": "from-shared"}}')
        return shared

    def test_foreign_config_in_world_writable_dir_skipped(self, mark, shared, caplog):
        """Another user's datajoint.json directly in /tmp (world-writable, sticky) is skipped."""
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        with caplog.at_level("WARNING", logger="datajoint"):
            found = find_config_file(shared / "project")

        assert found is None
        messages = [r.message for r in caplog.records]
        assert any(str(shared / CONFIG_FILENAME) in m and "DJ_CONFIG_FILE" in m for m in messages)

    def test_group_config_under_sticky_world_writable_root_used(self, mark, tmp_path):
        """/scratch (1777) / lab (2770, PI-owned) / datajoint.json owned by the PI is used."""
        scratch = tmp_path / "scratch"
        lab = scratch / "lab"
        (lab / "project").mkdir(parents=True)
        (lab / CONFIG_FILENAME).write_text("{}")
        mark(scratch, world_writable=True, sticky=True)
        mark(lab, uid=self.FOREIGN_UID)
        mark(lab / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        assert find_config_file(lab / "project") == lab / CONFIG_FILENAME

    def test_foreign_config_below_non_sticky_world_writable_dir_skipped(self, mark, tmp_path):
        """A world-writable ancestor without the sticky bit lets anyone replace what is below it."""
        open_dir = tmp_path / "open"
        lab = open_dir / "lab"
        (lab / "project").mkdir(parents=True)
        (lab / CONFIG_FILENAME).write_text("{}")
        mark(open_dir, world_writable=True)
        mark(lab / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        assert find_config_file(lab / "project") is None

    def test_foreign_config_in_non_sticky_world_writable_dir_skipped(self, mark, shared):
        """Another user's datajoint.json in a directory anyone can write (e.g. a 0777 volume) is skipped."""
        mark(shared, world_writable=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        assert find_config_file(shared / "project") is None

    def test_foreign_config_in_protected_dir_used(self, mark, shared):
        """Another user's file in a directory only its owners can write (e.g. a lab share) is used."""
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        assert find_config_file(shared / "project") == shared / CONFIG_FILENAME

    def test_root_owned_config_in_world_writable_dir_used(self, mark, shared):
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=0)

        assert find_config_file(shared / "project") == shared / CONFIG_FILENAME

    def test_foreign_config_in_world_writable_dir_skipped_as_root(self, mark, shared, monkeypatch):
        """Running as root does not make another user's file in a world-writable directory trusted."""
        monkeypatch.setattr(os, "geteuid", lambda: 0)
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        assert find_config_file(shared / "project") is None

    def test_foreign_config_in_protected_dir_used_as_root(self, mark, shared, monkeypatch):
        monkeypatch.setattr(os, "geteuid", lambda: 0)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        assert find_config_file(shared / "project") == shared / CONFIG_FILENAME

    def test_own_config_in_world_writable_dir_used(self, mark, shared, caplog):
        mark(shared, world_writable=True, sticky=True)

        with caplog.at_level("WARNING", logger="datajoint"):
            found = find_config_file(shared / "project")

        assert found == shared / CONFIG_FILENAME
        assert not caplog.records

    def test_ownership_compared_with_effective_user(self, mark, shared, monkeypatch):
        """A file owned by the effective user is the user's own, even when the real user ID differs (setuid)."""
        mark(shared, world_writable=True, sticky=True)
        monkeypatch.setattr(os, "getuid", lambda: self.FOREIGN_UID + 1)

        assert find_config_file(shared / "project") == shared / CONFIG_FILENAME

    def test_foreign_file_owned_by_real_user_is_foreign(self, mark, shared, monkeypatch):
        """After a process changes its effective user, a file owned by its real user is another user's file."""
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)
        monkeypatch.setattr(os, "getuid", lambda: self.FOREIGN_UID)

        with pytest.warns(UserWarning, match="Ignoring"):
            assert find_config_file(shared / "project") is None

    def test_skipped_file_also_issues_warning(self, mark, shared, caplog):
        """A skipped file is reported through warnings too, so a logging setup that hides warnings does not hide it."""
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)
        settings.logger.disabled = True
        try:
            with pytest.warns(UserWarning) as record:
                assert find_config_file(shared / "project") is None
        finally:
            settings.logger.disabled = False
        messages = [str(w.message) for w in record]
        assert any(str(shared / CONFIG_FILENAME) in m and "DJ_CONFIG_FILE" in m for m in messages)

    def test_skipped_secrets_dir_also_issues_warning(self, mark, tmp_path):
        project = tmp_path / "project"
        secrets = project / SECRETS_DIRNAME
        secrets.mkdir(parents=True)
        mark(project, world_writable=True, sticky=True)
        mark(secrets, uid=self.FOREIGN_UID)

        with pytest.warns(UserWarning, match=f"Ignoring {secrets}"):
            assert find_secrets_dir(project / CONFIG_FILENAME) is None

    def test_foreign_file_used_is_logged(self, mark, shared, caplog):
        """Reading another user's file from a protected directory is logged at info level, with path and owner."""
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        with caplog.at_level("INFO", logger="datajoint"):
            assert find_config_file(shared / "project") == shared / CONFIG_FILENAME

        used = [r for r in caplog.records if r.levelname == "INFO" and "owned by another user" in r.message]
        assert len(used) == 1
        assert str(shared / CONFIG_FILENAME) in used[0].message and f"uid {self.FOREIGN_UID}" in used[0].message

    def test_foreign_secrets_dir_used_is_logged(self, mark, tmp_path, caplog):
        project = tmp_path / "project"
        secrets = project / SECRETS_DIRNAME
        secrets.mkdir(parents=True)
        mark(secrets, uid=self.FOREIGN_UID)

        with caplog.at_level("INFO", logger="datajoint"):
            assert find_secrets_dir(project / CONFIG_FILENAME) == secrets

        assert any(str(secrets) in r.message and "owned by another user" in r.message for r in caplog.records)

    def test_own_file_used_is_not_logged(self, mark, shared, caplog):
        with caplog.at_level("INFO", logger="datajoint"):
            assert find_config_file(shared / "project") == shared / CONFIG_FILENAME
        assert not [r for r in caplog.records if "owned by another user" in r.message]

    @pytest.mark.parametrize("loop", ["self", "pair"])
    def test_symlink_loop_at_secret_name_skipped(self, mark, tmp_path, caplog, loop):
        """A symbolic-link loop (ELOOP) at a secret file name is skipped with a warning; it does not raise."""
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        secret = secrets_dir / "database.password"
        if loop == "self":
            secret.symlink_to(secret)
        else:
            other = secrets_dir / "other"
            secret.symlink_to(other)
            other.symlink_to(secret)

        with caplog.at_level("WARNING", logger="datajoint"):
            assert read_secret_file(secrets_dir, "database.password") is None

        assert any(str(secret) in r.message and "Could not read" in r.message for r in caplog.records)

    def test_world_writable_own_config_warns(self, mark, shared, caplog):
        mark(shared / CONFIG_FILENAME, world_writable=True)

        with caplog.at_level("WARNING", logger="datajoint"):
            found = find_config_file(shared / "project")

        assert found == shared / CONFIG_FILENAME
        assert any("writable by all users" in r.message for r in caplog.records)

    def test_foreign_symlink_to_own_file_skipped(self, mark, tmp_path):
        """A link owned by another user in a world-writable directory is skipped, whatever it points at."""
        own = tmp_path / "own"
        own.mkdir()
        target = own / "mine.json"
        target.write_text("{}")
        shared = tmp_path / "shared"
        (shared / "project").mkdir(parents=True)
        link = shared / CONFIG_FILENAME
        link.symlink_to(target)
        mark(shared, world_writable=True, sticky=True)
        mark(link, uid=self.FOREIGN_UID)

        assert find_config_file(shared / "project") is None

    def test_own_symlink_to_foreign_file_skipped(self, mark, tmp_path):
        """A link in a world-writable directory to another user's file is judged by where it was found."""
        protected = tmp_path / "protected"
        protected.mkdir()
        target = protected / CONFIG_FILENAME
        target.write_text("{}")
        shared = tmp_path / "shared"
        (shared / "project").mkdir(parents=True)
        (shared / CONFIG_FILENAME).symlink_to(target)
        mark(shared, world_writable=True, sticky=True)
        mark(target, uid=self.FOREIGN_UID)

        assert find_config_file(shared / "project") is None

    def test_owner_checked_on_opened_file(self, mark, shared):
        """The owner is taken from the opened file, so a file replaced after the search is still checked."""
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID, only=("fstat",))

        assert find_config_file(shared / "project") is None

    def test_foreign_secrets_dir_in_world_writable_dir_skipped(self, mark, tmp_path):
        config_file = tmp_path / CONFIG_FILENAME
        config_file.write_text("{}")
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        mark(tmp_path, world_writable=True, sticky=True)
        mark(secrets_dir, uid=self.FOREIGN_UID)

        assert find_secrets_dir(config_file) is None

    def test_foreign_secret_file_in_world_writable_secrets_dir_skipped(self, mark, tmp_path):
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        (secrets_dir / "database.password").write_text("from-other-user")
        (secrets_dir / "stores.main.secret_key").write_text("from-other-user")
        (secrets_dir / "database.user").write_text("mine")
        mark(secrets_dir, world_writable=True)
        mark(secrets_dir / "database.password", uid=self.FOREIGN_UID)
        mark(secrets_dir / "stores.main.secret_key", uid=self.FOREIGN_UID)

        assert read_secret_file(secrets_dir, "database.password") is None
        assert read_secret_file(secrets_dir, "database.user") == "mine"

        cfg = settings.Config()
        cfg._load_secrets(secrets_dir)
        assert cfg.database.password is None
        assert "main" not in cfg.stores

    def test_root_owned_sticky_system_secrets_dir_used_without_warning(self, mark, tmp_path, monkeypatch, caplog):
        """A Kubernetes secret volume (root-owned, mode 1777) is used; only the files in it are checked."""
        secrets_dir = tmp_path / "system-secrets"
        secrets_dir.mkdir()
        (secrets_dir / "database.password").write_text("from-root")
        monkeypatch.setattr(settings, "SYSTEM_SECRETS_DIR", secrets_dir)
        mark(secrets_dir, uid=0, world_writable=True, sticky=True)
        mark(secrets_dir / "database.password", uid=0)

        with caplog.at_level("WARNING", logger="datajoint"):
            found = find_secrets_dir(None)
            value = read_secret_file(found, "database.password")

        assert found == secrets_dir
        assert value == "from-root"
        assert not any("writable by all users" in r.message for r in caplog.records)

    def test_root_owned_non_sticky_system_secrets_dir_warns(self, mark, tmp_path, monkeypatch, caplog):
        secrets_dir = tmp_path / "system-secrets"
        secrets_dir.mkdir()
        (secrets_dir / "database.password").write_text("from-root")
        monkeypatch.setattr(settings, "SYSTEM_SECRETS_DIR", secrets_dir)
        mark(secrets_dir, uid=0, world_writable=True)
        mark(secrets_dir / "database.password", uid=0)

        with caplog.at_level("WARNING", logger="datajoint"):
            found = find_secrets_dir(None)
            value = read_secret_file(found, "database.password")

        assert found == secrets_dir
        assert value == "from-root"
        assert any(str(secrets_dir) in r.message and "writable by all users" in r.message for r in caplog.records)

    def test_fifo_secret_file_not_read(self, tmp_path):
        """A named pipe in place of a secret file is skipped without waiting for a writer."""
        secrets_dir = tmp_path / SECRETS_DIRNAME
        secrets_dir.mkdir()
        os.mkfifo(secrets_dir / "database.password")

        def blocked(signum, frame):
            pytest.fail("opening the named pipe blocked")

        previous = signal.signal(signal.SIGALRM, blocked)
        signal.alarm(5)
        try:
            value = read_secret_file(secrets_dir, "database.password")
        finally:
            signal.alarm(0)
            signal.signal(signal.SIGALRM, previous)

        assert value is None

    def test_no_posix_ownership_keeps_search(self, mark, shared, monkeypatch):
        """Without os.geteuid (Windows) the search behaves as before."""
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)
        monkeypatch.delattr(os, "geteuid", raising=False)

        assert find_config_file(shared / "project") == shared / CONFIG_FILENAME

    def test_create_config_skips_foreign_config_with_one_warning(self, mark, shared, monkeypatch, caplog):
        for var in ("DJ_HOST", "DJ_CONFIG_FILE", "DJ_IGNORE_CONFIG_FILE"):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.chdir(shared / "project")
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        with warnings.catch_warnings(record=True) as caught, caplog.at_level("WARNING", logger="datajoint"):
            warnings.simplefilter("always")
            cfg = settings._create_config()

        assert cfg.database.host == "localhost"
        assert not [w for w in caught if "No datajoint.json found" in str(w.message)]
        skipped = [r.message for r in caplog.records if "Ignoring" in r.message]
        assert len(skipped) == 1
        assert "DJ_CONFIG_FILE" in skipped[0] and "dj.config.load()" in skipped[0]

    def test_dj_config_file_names_file_explicitly(self, mark, shared, monkeypatch, tmp_path):
        """DJ_CONFIG_FILE loads the named file, without searching and without the ownership check."""
        monkeypatch.delenv("DJ_HOST", raising=False)
        monkeypatch.delenv("DJ_IGNORE_CONFIG_FILE", raising=False)
        elsewhere = tmp_path / "elsewhere"
        (elsewhere / ".git").mkdir(parents=True)
        monkeypatch.chdir(elsewhere)
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)
        monkeypatch.setenv("DJ_CONFIG_FILE", str(shared / CONFIG_FILENAME))

        cfg = settings._create_config()

        assert cfg.database.host == "from-shared"

    def test_dj_config_file_missing_raises(self, mark, monkeypatch, tmp_path):
        monkeypatch.delenv("DJ_IGNORE_CONFIG_FILE", raising=False)
        monkeypatch.setenv("DJ_CONFIG_FILE", str(tmp_path / "missing.json"))

        with pytest.raises(FileNotFoundError, match="DJ_CONFIG_FILE"):
            settings._create_config()

    def test_dj_config_file_ignored_with_ignore_config_file(self, mark, shared, monkeypatch):
        monkeypatch.delenv("DJ_HOST", raising=False)
        monkeypatch.setenv("DJ_CONFIG_FILE", str(shared / CONFIG_FILENAME))
        monkeypatch.setenv("DJ_IGNORE_CONFIG_FILE", "true")

        cfg = settings._create_config()

        assert cfg.database.host == "localhost"

    def test_explicit_load_uses_foreign_file(self, mark, shared, monkeypatch):
        """dj.config.load(path) is an explicit choice and is not checked."""
        monkeypatch.delenv("DJ_HOST", raising=False)
        mark(shared, world_writable=True, sticky=True)
        mark(shared / CONFIG_FILENAME, uid=self.FOREIGN_UID)

        cfg = settings.Config()
        cfg.load(shared / CONFIG_FILENAME)

        assert cfg.database.host == "from-shared"


class TestPruneSubqueries:
    """Test the prune_subqueries switch (#1665)."""

    def test_default_on(self, monkeypatch):
        monkeypatch.delenv("DJ_PRUNE_SUBQUERIES", raising=False)
        assert settings.Config().prune_subqueries is True

    @pytest.mark.parametrize("value, expected", [("0", False), ("false", False), ("1", True), ("true", True)])
    def test_env_var(self, monkeypatch, value, expected):
        monkeypatch.setenv("DJ_PRUNE_SUBQUERIES", value)
        assert settings.Config().prune_subqueries is expected

    def test_override(self):
        original = dj.config.prune_subqueries
        with dj.config.override(prune_subqueries=not original):
            assert dj.config["prune_subqueries"] is (not original)
        assert dj.config.prune_subqueries is original
