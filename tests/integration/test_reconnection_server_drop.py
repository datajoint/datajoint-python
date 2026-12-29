"""
A query after the server dropped the connection reconnects, on both backends (#1776).
"""

import time

import pytest

import datajoint as dj
from datajoint.errors import LostConnectionError

pytestmark = pytest.mark.requires_server(reason="the tests drop the session from the server")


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


def test_query_reconnects_after_server_drop(connection_by_backend, db_creds_by_backend):
    conn = connection_by_backend
    old_id = conn.connection_id
    _drop_from_server(conn, db_creds_by_backend)
    assert conn.query("SELECT 1", reconnect=True).fetchone()[0] == 1
    assert conn.adapter.get_connection_id(conn._conn) != old_id


def test_server_drop_in_transaction_raises(connection_by_backend, db_creds_by_backend):
    """The transaction is reported lost, never continued in autocommit on the new connection."""
    conn = connection_by_backend
    conn.start_transaction()
    _drop_from_server(conn, db_creds_by_backend)
    with pytest.raises(LostConnectionError, match="during a transaction"):
        conn.query("SELECT 1", reconnect=True)
    assert not conn.in_transaction
    assert conn.query("SELECT 1").fetchone()[0] == 1


def test_server_drop_without_reconnect_raises_lost_connection(connection_by_backend, db_creds_by_backend):
    conn = connection_by_backend
    _drop_from_server(conn, db_creds_by_backend)
    with pytest.raises(LostConnectionError):
        conn.query("SELECT 1", reconnect=False)
    # The client now knows the connection is closed; the next query says so too.
    with pytest.raises(LostConnectionError):
        conn.query("SELECT 1", reconnect=False)
    conn.connect()  # the fixture closes the connection at teardown
