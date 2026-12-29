"""
Unit tests for refusing MySQL's default port when the backend is not set.

PostgreSQL is the default backend, and DataJoint never infers the backend from
the port. A connection on port 3306 whose backend was left at the default raises
a DataJointError before any network access, whichever way the port was given:
``DJ_PORT``, ``datajoint.json``, ``dj.config`` assignment, ``dj.Instance`` and
``dj.Connection`` arguments, or ``host:port``. A backend set explicitly, to
``"mysql"`` or to ``"postgresql"``, allows port 3306. The message suggests
``dj.config`` for a connection that reads the global config, and the Instance's
own sources (keywords, ``DJ_BACKEND``, ``datajoint.json``) for a ``dj.Instance``.
A ``backend`` passed to ``dj.Connection`` without a port connects on that
backend's default port unless the config sets a port. No database server is
needed.
"""

import importlib
import json
from unittest.mock import patch

import pytest


def _module(name):
    """
    The module as currently imported.

    Another unit test removes the datajoint modules from ``sys.modules`` and imports
    them again, so classes and patch targets are looked up at test time.
    """
    return importlib.import_module(name)


def Config():
    return _module("datajoint.settings").Config()


def Connection(*args, **kwargs):
    return _module("datajoint.connection").Connection(*args, **kwargs)


def Instance(**kwargs):
    return _module("datajoint.instance").Instance(**kwargs)


class _Reached(Exception):
    """Raised by the adapter stub: the connection got past the port check."""

    def __init__(self, backend, kwargs):
        super().__init__(f"reached {backend} adapter")
        self.backend = backend
        self.kwargs = kwargs


class _RecordingAdapter:
    """Adapter stub that records the connect arguments and stops there."""

    connects_to_server = True

    def __init__(self, backend):
        # The PostgreSQL adapter reports its own name when it is selected as "postgres"
        self.backend = "postgresql" if backend == "postgres" else backend

    def connect(self, **kwargs):
        raise _Reached(self.backend, kwargs)


@pytest.fixture(autouse=True)
def _isolate(monkeypatch, tmp_path):
    """Keep the shell environment and any datajoint.json from setting a backend or port."""
    monkeypatch.setenv("DJ_THREAD_SAFE", "false")
    monkeypatch.setenv("DJ_IGNORE_CONFIG_FILE", "true")
    for var in ("DJ_BACKEND", "DJ_PORT"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.chdir(tmp_path)
    with patch.object(_module("datajoint.connection"), "get_adapter", side_effect=_RecordingAdapter) as get_adapter:
        yield get_adapter


def _reached(connect):
    """Run ``connect``, which must get past the port check; return (backend, port) it used."""
    with pytest.raises(Exception) as info:
        connect()
    error = info.value
    if isinstance(error, _module("datajoint.errors").DataJointError):
        # The default backend adds a hint to a failed connection and chains the original error.
        assert _module("datajoint.connection").DEFAULT_BACKEND_HINT in str(error)
        error = error.__cause__
    assert isinstance(error, _Reached), f"expected the adapter to be reached, got {info.value!r}"
    return error.backend, error.kwargs["port"]


def _refused(connect, get_adapter):
    """Run ``connect``, which must stop at the port check; return the error message."""
    with pytest.raises(_module("datajoint.errors").DataJointError) as info:
        connect()
    assert not isinstance(info.value.__cause__, _Reached)
    get_adapter.assert_not_called()
    return str(info.value)


def _connection(config, *args, **kwargs):
    kwargs.setdefault("use_tls", False)
    return lambda: Connection("localhost", "user", "password", *args, config_override=config, **kwargs)


def _instance(**kwargs):
    return lambda: Instance(host="localhost", user="user", password="password", use_tls=False, **kwargs)


# --- The error message ------------------------------------------------------------

REWORDED = (
    "PostgreSQL's default port is 5432. To reach a PostgreSQL server on port 3306, set the backend to 'postgresql' explicitly."
)


def _use_global_config(monkeypatch):
    """Give dj.conn and dj.Connection a fresh global config, shared as in a real session."""
    config = Config()
    monkeypatch.setattr(_module("datajoint.connection"), "config", config)
    monkeypatch.setattr(_module("datajoint"), "_global_config", config)
    monkeypatch.setattr(_module("datajoint.instance"), "_global_config", config)
    monkeypatch.setattr(_module("datajoint.instance"), "_singleton_connection", None)
    return config


def test_message_for_global_config(monkeypatch, _isolate):
    """Through dj.config, the message names port 3306 as MySQL's, each fix including dj.config, and 5432."""
    _use_global_config(monkeypatch)
    message = _refused(lambda: Connection("localhost", "user", "password", 3306, use_tls=False), _isolate)
    assert "localhost:3306" in message
    assert "MySQL's default port" in message
    assert "backend not set" in message
    assert "defaults to PostgreSQL" in message and "2.4" in message
    assert "DJ_BACKEND=mysql" in message
    assert '{"database": {"backend": "mysql"}}' in message
    assert "dj.config['database.backend'] = 'mysql'" in message
    assert "backend='mysql'" in message
    assert "dj.Instance" not in message
    assert message.endswith(REWORDED)


def test_message_for_dj_conn(monkeypatch, _isolate):
    """dj.conn reads the global config, so its message suggests dj.config."""
    dj = _module("datajoint")
    config = _use_global_config(monkeypatch)
    config["database.port"] = 3306
    message = _refused(lambda: dj.conn("localhost", "user", "password", reset=True, use_tls=False), _isolate)
    assert "dj.config['database.backend'] = 'mysql'" in message
    assert "dj.Instance" not in message
    assert message.endswith(REWORDED)


def test_message_for_instance(_isolate):
    """An Instance's config is not dj.config, so the message names the Instance's own sources."""
    message = _refused(_instance(port=3306), _isolate)
    assert "localhost:3306" in message
    assert "MySQL's default port" in message
    assert (
        "dj.Instance, which reads its settings only from the environment, datajoint.json, and its keyword arguments"
    ) in message
    assert "dj.config does not reach it" in message
    assert "dj.Instance(..., backend='mysql')" in message
    assert "database__backend='mysql'" in message
    assert "DJ_BACKEND=mysql" in message
    assert "dj.config['database.backend']" not in message
    assert message.endswith(REWORDED)


def test_message_for_instance_from_env_port(monkeypatch, _isolate):
    monkeypatch.setenv("DJ_PORT", "3306")
    message = _refused(_instance(), _isolate)
    assert "dj.Instance(..., backend='mysql')" in message
    assert "dj.config['database.backend']" not in message


# --- The port is compared as a number ------------------------------------------------


@pytest.mark.parametrize("port", [3306, "3306", "03306", 3306.0])
def test_port_compared_numerically(port):
    check = _module("datajoint.connection")._check_mysql_port_without_backend
    with pytest.raises(_module("datajoint.errors").DataJointError, match="MySQL's default port"):
        check("localhost", port, True)


@pytest.mark.parametrize("port", [None, "", "mysql", 3307, "5432"])
def test_other_or_unparsable_port_passes(port):
    check = _module("datajoint.connection")._check_mysql_port_without_backend
    check("localhost", port, True)
    check("localhost", 3306, False)


# --- override() leaves no backend set behind ---------------------------------------


def test_override_backend_then_port_3306_raises(_isolate):
    """After an override of the backend ends, the backend is not set, so port 3306 is refused."""
    config = Config()
    with config.override(database__backend="mysql"):
        pass
    config["database.port"] = 3306
    assert "backend" not in config.database.model_fields_set
    _refused(_connection(config), _isolate)


# --- Each way of setting port 3306 without a backend raises ---------------------


def test_dj_port_env_raises(monkeypatch, _isolate):
    monkeypatch.setenv("DJ_PORT", "3306")
    config = Config()
    assert config.database.port == 3306
    _refused(_connection(config), _isolate)


def test_dj_port_env_raises_for_instance(monkeypatch, _isolate):
    monkeypatch.setenv("DJ_PORT", "3306")
    _refused(_instance(), _isolate)


def test_config_file_port_raises(tmp_path, _isolate):
    config_file = tmp_path / "datajoint.json"
    config_file.write_text(json.dumps({"database": {"port": 3306}}))
    config = Config()
    config.load(config_file)
    _refused(_connection(config), _isolate)


def test_config_assignment_raises(_isolate):
    config = Config()
    config["database.port"] = 3306
    _refused(_connection(config), _isolate)


def test_instance_port_argument_raises(_isolate):
    _refused(_instance(port=3306), _isolate)


def test_instance_port_kwarg_override_raises(_isolate):
    _refused(_instance(database__port=3306), _isolate)


def test_connection_port_argument_raises(_isolate):
    _refused(_connection(Config(), 3306), _isolate)


def test_port_in_host_raises(_isolate):
    config = Config()
    _refused(lambda: Connection("localhost:3306", "user", "password", use_tls=False, config_override=config), _isolate)


def test_dj_conn_raises(monkeypatch, _isolate):
    """dj.conn takes no port, but a port in the host or in config counts."""
    dj = _module("datajoint")
    config = _use_global_config(monkeypatch)
    _refused(lambda: dj.conn("localhost:3306", "user", "password", use_tls=False), _isolate)
    config["database.port"] = 3306
    _refused(lambda: dj.conn("localhost", "user", "password", reset=True, use_tls=False), _isolate)


def test_port_set_before_backend_is_not_refused_by_config(tmp_path):
    """The settings accept port 3306 first and the backend second: the check is on connecting."""
    config = Config()
    config["database.port"] = 3306
    config["database.backend"] = "mysql"
    assert (config.database.backend, config.database.port) == ("mysql", 3306)
    config_file = tmp_path / "datajoint.json"
    config_file.write_text(json.dumps({"database": {"port": 3306, "backend": "mysql"}}))
    loaded = Config()
    loaded.load(config_file)
    assert (loaded.database.backend, loaded.database.port) == ("mysql", 3306)


# --- An explicit mysql backend resolves and allows 3306 --------------------------


def test_mysql_env_resolves_3306(monkeypatch):
    monkeypatch.setenv("DJ_BACKEND", "mysql")
    assert _reached(_connection(Config())) == ("mysql", 3306)


def test_mysql_env_with_dj_port_3306(monkeypatch):
    monkeypatch.setenv("DJ_BACKEND", "mysql")
    monkeypatch.setenv("DJ_PORT", "3306")
    assert _reached(_connection(Config())) == ("mysql", 3306)


def test_mysql_config_file_resolves_3306(tmp_path):
    config_file = tmp_path / "datajoint.json"
    config_file.write_text(json.dumps({"database": {"backend": "mysql", "port": 3306}}))
    config = Config()
    config.load(config_file)
    assert _reached(_connection(config)) == ("mysql", 3306)


def test_mysql_config_assignment_resolves_3306():
    config = Config()
    config["database.backend"] = "mysql"
    assert _reached(_connection(config)) == ("mysql", 3306)


def test_mysql_instance_resolves_3306():
    assert _reached(_instance(backend="mysql")) == ("mysql", 3306)
    assert _reached(_instance(backend="mysql", port=3306)) == ("mysql", 3306)


def test_mysql_connection_argument_with_3306():
    assert _reached(_connection(Config(), 3306, backend="mysql")) == ("mysql", 3306)


# --- A backend passed to Connection without a port takes that backend's port --------


def test_connection_backend_argument_without_port():
    """backend= with no port connects on that backend's default port, not the config's."""
    assert _reached(_connection(Config(), backend="mysql")) == ("mysql", 3306)
    config = Config()
    config["database.backend"] = "mysql"
    assert _reached(_connection(config, backend="postgresql")) == ("postgresql", 5432)
    assert _reached(_connection(config, backend="postgres")) == ("postgresql", 5432)


def test_connection_backend_argument_without_port_global_config(monkeypatch):
    """dj.Connection(..., backend="mysql") with no port, reading the global config, uses 3306."""
    _use_global_config(monkeypatch)
    connect = lambda: Connection("localhost", "user", "password", use_tls=False, backend="mysql")  # noqa: E731
    assert _reached(connect) == ("mysql", 3306)


def test_connection_backend_argument_keeps_configured_port(monkeypatch):
    """A port set in config, by DJ_PORT or assignment, is kept when backend= is passed."""
    monkeypatch.setenv("DJ_PORT", "3307")
    assert _reached(_connection(Config(), backend="mysql")) == ("mysql", 3307)
    monkeypatch.delenv("DJ_PORT")
    config = Config()
    config["database.port"] = 5433
    assert _reached(_connection(config, backend="mysql")) == ("mysql", 5433)


def test_connection_backend_argument_with_config_file_without_port(tmp_path):
    """A datajoint.json that sets the backend but no port leaves backend= its own default port."""
    config_file = tmp_path / "datajoint.json"
    config_file.write_text(json.dumps({"database": {"backend": "postgresql", "host": "localhost"}}))
    config = Config()
    config.load(config_file)
    assert _reached(_connection(config, backend="mysql")) == ("mysql", 3306)


def test_connection_backend_argument_with_config_file_port(tmp_path):
    """A port set in datajoint.json is kept when backend= is passed."""
    config_file = tmp_path / "datajoint.json"
    config_file.write_text(json.dumps({"database": {"backend": "postgresql", "port": 5433}}))
    config = Config()
    config.load(config_file)
    assert _reached(_connection(config, backend="mysql")) == ("mysql", 5433)


def test_connection_backend_argument_with_template(tmp_path):
    """The datajoint.json written by save_template sets no port, so backend="mysql" connects on 3306."""
    config_file = tmp_path / "datajoint.json"
    _module("datajoint.settings").Config.save_template(config_file, create_secrets_dir=False)
    config = Config()
    config.load(config_file)
    assert _reached(_connection(config)) == ("postgresql", 5432)
    assert _reached(_connection(config, backend="mysql")) == ("mysql", 3306)


# --- An explicit postgresql backend allows 3306 -------------------------------------


def test_postgresql_env_allows_3306(monkeypatch):
    monkeypatch.setenv("DJ_BACKEND", "postgresql")
    monkeypatch.setenv("DJ_PORT", "3306")
    assert _reached(_connection(Config())) == ("postgresql", 3306)


def test_postgresql_config_file_allows_3306(tmp_path):
    config_file = tmp_path / "datajoint.json"
    config_file.write_text(json.dumps({"database": {"backend": "postgresql", "port": 3306}}))
    config = Config()
    config.load(config_file)
    assert _reached(_connection(config)) == ("postgresql", 3306)


def test_postgresql_config_assignment_allows_3306():
    config = Config()
    config["database.backend"] = "postgresql"
    config["database.port"] = 3306
    assert _reached(_connection(config)) == ("postgresql", 3306)


def test_postgresql_instance_allows_3306():
    assert _reached(_instance(backend="postgresql", port=3306)) == ("postgresql", 3306)


def test_postgresql_connection_argument_allows_3306():
    assert _reached(_connection(Config(), 3306, backend="postgresql")) == ("postgresql", 3306)
    config = Config()
    connect = lambda: Connection("localhost:3306", "u", "p", use_tls=False, backend="postgresql", config_override=config)  # noqa: E731
    assert _reached(connect) == ("postgresql", 3306)


# --- The default backend without port 3306 is unaffected ----------------------------


def test_default_without_port_resolves_5432():
    assert _reached(_connection(Config())) == ("postgresql", 5432)
    assert _reached(_instance()) == ("postgresql", 5432)


def test_default_with_port_5432(monkeypatch):
    assert _reached(_connection(Config(), 5432)) == ("postgresql", 5432)
    assert _reached(_instance(port=5432)) == ("postgresql", 5432)
    monkeypatch.setenv("DJ_PORT", "5432")
    assert _reached(_connection(Config())) == ("postgresql", 5432)


def test_default_with_other_port():
    """Only MySQL's default port is refused; any other port with the default backend connects."""
    assert _reached(_connection(Config(), 3307)) == ("postgresql", 3307)
