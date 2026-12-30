"""On MySQL, a set database.name warns that it has no effect and points to a separate server per project."""

import warnings
from unittest import mock

import pytest

from datajoint.connection import Connection


class _Stop(Exception):
    """Raised in place of connecting, once the constructor is past the database.name check."""


def _construct(backend, database_name):
    with mock.patch.object(Connection, "connect", side_effect=_Stop):
        with warnings.catch_warnings(record=True) as record:
            warnings.simplefilter("always")
            with pytest.raises(_Stop):
                Connection("localhost", "user", "pass", port=1, database_name=database_name, backend=backend)
    return [str(w.message) for w in record if "database.name" in str(w.message)]


def test_mysql_warns_and_points_to_own_server():
    messages = _construct("mysql", "lab")
    assert len(messages) == 1
    assert "has no effect on MySQL" in messages[0]
    assert "only on PostgreSQL" in messages[0]
    assert "its own server" in messages[0]


def test_postgresql_does_not_warn():
    assert not _construct("postgresql", "lab")
