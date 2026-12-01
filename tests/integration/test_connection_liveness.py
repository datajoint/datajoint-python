"""
A connection reports whether the server still holds it (#1775).
"""

import time

import pytest

import datajoint as dj
from datajoint.errors import LostConnectionError


def _drop_from_server(conn, db_creds_by_backend):
    """End ``conn``'s session from a second connection, as a server restart or timeout would."""
    admin = dj.Connection(
        host=db_creds_by_backend["host"],
        user=db_creds_by_backend["user"],
        password=db_creds_by_backend["password"],
    )
    if db_creds_by_backend["backend"] == "mysql":
        admin.query(f"KILL {conn.connection_id}")
    else:
        admin.query(f"SELECT pg_terminate_backend({conn.connection_id})")
    admin.close()
    time.sleep(0.5)  # the server ends the session asynchronously


def test_connection_dropped_by_server_is_not_connected(connection_by_backend, db_creds_by_backend):
    conn = connection_by_backend
    assert conn.is_connected
    _drop_from_server(conn, db_creds_by_backend)
    with pytest.raises(LostConnectionError):
        conn.ping()
    assert not conn.is_connected
    assert "(disconnected)" in repr(conn)
    conn.connect()  # the fixture closes the connection at teardown


def test_closed_connection_ping_raises(connection_by_backend):
    conn = connection_by_backend
    conn.close()
    with pytest.raises(LostConnectionError):
        conn.ping()
    assert not conn.is_connected
    conn.connect()


def test_in_transaction_does_not_ping(connection_by_backend, monkeypatch):
    conn = connection_by_backend

    def fail(connection):
        raise AssertionError("in_transaction pinged the server")

    monkeypatch.setattr(conn.adapter, "ping", fail)
    assert not conn.in_transaction
    conn.start_transaction()
    assert conn.in_transaction
    monkeypatch.undo()
    conn.cancel_transaction()


def test_transaction_lost_with_connection_is_not_continued(connection_by_backend, db_creds_by_backend):
    """A transaction the server ended is never continued in autocommit after a reconnect."""
    conn = connection_by_backend
    conn.start_transaction()
    _drop_from_server(conn, db_creds_by_backend)
    assert conn.in_transaction  # the loss is not known until the connection is used
    assert not conn.is_connected
    with pytest.raises(Exception) as caught:
        conn.query("SELECT 1", reconnect=True)
    if db_creds_by_backend["backend"] == "mysql":
        # PostgreSQL raises the driver's error and does not reconnect until #1776 is fixed.
        assert isinstance(caught.value, LostConnectionError)
        assert "during a transaction" in str(caught.value)
        assert not conn.in_transaction
        assert conn.query("SELECT 1").fetchone()[0] == 1


def test_use_tls_change_refused_after_transaction_lost(connection_by_backend, db_creds_by_backend):
    """Changing use_tls reconnects, so it is refused while a lost transaction is still recorded."""
    conn = connection_by_backend
    conn.start_transaction()
    _drop_from_server(conn, db_creds_by_backend)
    assert not conn.is_connected
    with pytest.raises(dj.DataJointError, match="during a transaction"):
        conn._ensure_tls({"ca": "/nonexistent/ca.pem"})


def test_failed_transaction_keeps_connection_alive(connection_by_backend):
    """An error inside a transaction leaves the connection alive; PostgreSQL aborts the transaction."""
    conn = connection_by_backend
    conn.start_transaction()
    with pytest.raises(Exception):
        conn.query("SELECT * FROM no_such_table_1775")
    assert conn.is_connected
    assert conn.in_transaction
    conn.cancel_transaction()
    assert conn.is_connected
    assert not conn.in_transaction
    assert conn.query("SELECT 1").fetchone()[0] == 1
