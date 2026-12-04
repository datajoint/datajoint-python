"""TLS connection tests.

The official MySQL images generate a CA and a server certificate when the
server first starts, so every test server, from testcontainers or from
docker-compose, accepts TLS connections.
"""

import pytest
from pymysql.err import OperationalError

import datajoint as dj


def test_explicit_ssl_connection(db_creds_test, connection_test):
    """When use_tls=True is specified, SSL must be active."""
    result = dj.conn(use_tls=True, reset=True, **db_creds_test).query("SHOW STATUS LIKE 'Ssl_cipher';").fetchone()[1]
    assert len(result) > 0, "SSL should be active when use_tls=True"


def test_ssl_auto_detect(db_creds_test, connection_test):
    """When use_tls is not specified, SSL is used if the server supports it."""
    conn = dj.conn(reset=True, **db_creds_test)
    result = conn.query("SHOW STATUS LIKE 'Ssl_cipher';").fetchone()[1]
    assert len(result) > 0, "SSL should be active when the server supports it"


def test_insecure_connection(db_creds_test, connection_test):
    """When use_tls=False, DataJoint must not configure client-side TLS.

    This test checks the connection settings DataJoint passes to the driver.
    test_insecure_connection_full_sha2_login checks that the session itself
    has no TLS (``Ssl_cipher`` is empty): use_tls=False sets ``ssl_disabled``,
    so PyMySQL does not negotiate TLS even when the server offers it.
    """
    conn = dj.conn(use_tls=False, reset=True, **db_creds_test)
    # DataJoint sent no client-side SSL configuration.
    assert conn.conn_info.get("ssl_input") is False
    assert "ssl" not in conn.conn_info
    # The connection is usable without client TLS.
    assert conn.query("SELECT 1").fetchone()[0] == 1


def test_reject_insecure(db_creds_test, connection_test):
    """Users with REQUIRE SSL cannot connect without SSL."""
    with pytest.raises(OperationalError):
        dj.conn(
            db_creds_test["host"],
            user="djssl",
            password="djssl",
            use_tls=False,
            reset=True,
        ).query("SHOW STATUS LIKE 'Ssl_cipher';").fetchone()[1]


def test_require_ssl_user_connects_with_tls(db_creds_test, connection_test):
    """A user with REQUIRE SSL connects with use_tls=True, and the session is encrypted.

    A dedicated connection is used so that the shared connection from dj.conn()
    is not replaced by one for djssl, which has only the SELECT privilege.
    """
    conn = dj.Connection(db_creds_test["host"], "djssl", "djssl", use_tls=True)
    try:
        result = conn.query("SHOW STATUS LIKE 'Ssl_cipher';").fetchone()[1]
    finally:
        conn.close()
    assert len(result) > 0, "SSL should be active for a REQUIRE SSL user with use_tls=True"


def test_insecure_connection_full_sha2_login(connection_root, db_creds_test):
    """use_tls=False logs in with caching_sha2_password when the server has no cached login.

    A new account has no cached login, so the server asks for the full
    exchange. Without TLS, PyMySQL encrypts the password with the server's RSA
    key, which needs the cryptography package and PyMySQL 1.2.4 or later
    (1.2.1 to 1.2.3 fail this login). See
    https://github.com/datajoint/datajoint-python/issues/1750.
    """
    user = "djsha2"
    connection_root.query(f"DROP USER IF EXISTS '{user}'@'%%'")
    connection_root.query(f"CREATE USER '{user}'@'%%' IDENTIFIED WITH caching_sha2_password BY '{user}'")
    try:
        conn = dj.Connection(db_creds_test["host"], user, user, use_tls=False, backend="mysql")
        try:
            # No TLS, so the login took the RSA path this test is about
            assert conn.query("SHOW SESSION STATUS LIKE 'Ssl_cipher'").fetchone()[1] == ""
            assert conn.query("SELECT 1").fetchone()[0] == 1
        finally:
            conn.close()
    finally:
        connection_root.query(f"DROP USER IF EXISTS '{user}'@'%%'")
