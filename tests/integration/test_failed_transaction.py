"""
A transaction in which a statement failed and the error was caught.

PostgreSQL refuses every later statement of such a transaction and carries out its
COMMIT as a ROLLBACK, without an error. MySQL keeps the transaction and commits it.
"""

import time

import pytest

import datajoint as dj
from datajoint.errors import DataJointError, DuplicateError


@pytest.fixture
def schema(connection_by_backend, db_creds_by_backend):
    backend = db_creds_by_backend["backend"]
    name = f"djtest_failed_transaction_{backend}_{str(int(time.time() * 1000))[-8:]}"
    schema = dj.Schema(name, connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


@pytest.fixture
def Source(schema):
    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    return Source


def test_commit_after_a_caught_error(schema, Source):
    """The commit either keeps the rows inserted before the failure, or raises."""
    connection = schema.connection
    postgres = connection.adapter.backend == "postgresql"

    def insert():
        with connection.transaction:
            Source.insert1({"source_id": 2})
            with pytest.raises(DuplicateError):
                Source.insert1({"source_id": 1})

    if postgres:
        with pytest.raises(DataJointError, match="not committed"):
            insert()
    else:
        insert()
    assert not connection.in_transaction
    assert len(Source()) == (1 if postgres else 2)
    Source.insert1({"source_id": 3})  # the connection still works
    assert len(Source & "source_id = 3") == 1


def test_make_that_catches_an_error_is_not_reported_as_done(schema, Source):
    """populate() reports an error for a key whose rows the server did not commit."""
    postgres = schema.connection.adapter.backend == "postgresql"

    @schema
    class Result(dj.Compute):
        definition = """
        -> Source
        """

        def make(self, key):
            self.insert1(key)
            try:
                Source.insert1(key)
            except DuplicateError:
                pass

    result = Result.populate(suppress_errors=True, reserve_jobs=True)
    assert result["success_count"] == len(Result()) == (0 if postgres else 1)
    if postgres:
        assert "not committed" in (Result.jobs & "status = 'error'").fetch1("error_message")
