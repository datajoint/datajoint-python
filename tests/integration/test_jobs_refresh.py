"""
Cleanup in ``Job.refresh()`` (#1577).

``refresh(*restrictions)`` narrows the keys it adds, but the cleanup must judge
which keys have vanished against the full ``key_source``: jobs outside the
restriction -- reserved by other workers, or recording errors -- are not stale.
``success`` and ``error`` records whose key has left both ``key_source`` and the
target are removed on refresh, in one statement rather than one per key.
``stale_timeout=0`` means no grace period for other jobs whose key has left
``key_source``: they are removed on that refresh, not kept indefinitely.
"""

import time
from datetime import datetime

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """Create a fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_jobsrefresh_{backend}_{test_id}"[:64]

    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(
                f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}"
            )
        except Exception:
            pass

    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema

    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(
                f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}"
            )
        except Exception:
            pass


@pytest.fixture
def pipeline(schema_by_backend):
    @schema_by_backend
    class Raw(dj.Entry):
        definition = """
        raw_id : int32
        ---
        v : float32
        """

    @schema_by_backend
    class Proc(dj.Compute):
        definition = """
        -> Raw
        ---
        w : float32
        """

        def make(self, key):
            self.insert1(dict(key, w=2 * (Raw & key).fetch1("v")))

    return Raw, Proc


def _statuses(jobs):
    """Map raw_id to job status."""
    return {row["raw_id"]: row["_status"] for row in jobs.proj("_status").to_dicts()}


def _backdate(jobs):
    """Make every job older than the default stale_timeout."""
    for key in jobs.keys():
        jobs.update1({**key, "_created_time": datetime(2000, 1, 1)})


def test_restricted_refresh_keeps_jobs_outside_restriction(pipeline):
    """A restricted refresh leaves other workers' reservations and errors alone."""
    Raw, Proc = pipeline
    Raw.insert([dict(raw_id=i, v=float(i)) for i in range(4)])
    Proc.jobs.refresh()
    assert Proc.jobs.reserve({"raw_id": 1})  # held by another worker
    assert Proc.jobs.reserve({"raw_id": 2})
    Proc.jobs.error({"raw_id": 2}, "failed")
    (Raw & {"raw_id": 3}).delete(prompt=False)  # pending job for a vanished key
    _backdate(Proc.jobs)

    result = Proc.jobs.refresh({"raw_id": 0})

    assert _statuses(Proc.jobs) == {0: "pending", 1: "reserved", 2: "error"}
    assert result["removed"] == 1


def test_restricted_populate_keeps_jobs_outside_restriction(pipeline):
    """``populate(restriction, reserve_jobs=True)`` refreshes with the restriction."""
    Raw, Proc = pipeline
    Raw.insert([dict(raw_id=i, v=float(i)) for i in range(3)])
    Proc.jobs.refresh()
    assert Proc.jobs.reserve({"raw_id": 1})
    assert Proc.jobs.reserve({"raw_id": 2})
    Proc.jobs.error({"raw_id": 2}, "failed")
    _backdate(Proc.jobs)

    Proc.populate({"raw_id": 0}, reserve_jobs=True)

    assert len(Proc()) == 1
    assert _statuses(Proc.jobs) == {1: "reserved", 2: "error"}


def test_refresh_removes_records_of_vanished_keys(pipeline):
    """Success and error records whose upstream row was deleted go on the next refresh."""
    Raw, Proc = pipeline
    with dj.config.override(jobs={"keep_completed": True}):
        Raw.insert([dict(raw_id=i, v=float(i)) for i in range(3)])
        Proc.populate(reserve_jobs=True)
        Raw.insert1(dict(raw_id=3, v=3.0))
        Proc.jobs.refresh()
        assert Proc.jobs.reserve({"raw_id": 3})
        Proc.jobs.error({"raw_id": 3}, "failed")
        assert _statuses(Proc.jobs) == {0: "success", 1: "success", 2: "success", 3: "error"}

        (Raw & "raw_id in (0, 3)").delete(prompt=False)
        result = Proc.jobs.refresh()  # records are fresh: no stale_timeout involved

        assert _statuses(Proc.jobs) == {1: "success", 2: "success"}
        assert result["removed"] == 2


def test_refresh_keeps_success_records_of_existing_rows(schema_by_backend):
    """A fresh success record stays while its row exists, even if its key leaves key_source."""

    @schema_by_backend
    class Raw(dj.Entry):
        definition = """
        raw_id : int32
        ---
        v : float32
        """

    @schema_by_backend
    class Gated(dj.Compute):
        definition = """
        -> Raw
        ---
        w : float32
        """

        key_scope = Raw & "v >= 0"

        def make(self, key):
            self.insert1(dict(key, w=2 * (Raw & key).fetch1("v")))

    with dj.config.override(jobs={"keep_completed": True}):
        Raw.insert([dict(raw_id=i, v=float(i)) for i in range(2)])
        Gated.populate(reserve_jobs=True)
        Raw.update1(dict(raw_id=0, v=-1.0))  # leaves key_source; Gated row remains

        Gated.jobs.refresh()

        assert _statuses(Gated.jobs) == {0: "success", 1: "success"}


def test_stale_timeout_zero_means_no_grace_period(pipeline):
    """``stale_timeout=0`` removes vanished pending jobs at once; the default keeps them for its grace period."""
    Raw, Proc = pipeline
    Raw.insert([dict(raw_id=i, v=float(i)) for i in range(3)])
    Proc.jobs.refresh()
    (Raw & "raw_id in (1, 2)").delete(prompt=False)

    result = Proc.jobs.refresh()  # stale_timeout=None: the configured grace period applies
    assert _statuses(Proc.jobs) == {0: "pending", 1: "pending", 2: "pending"}
    assert result["removed"] == 0

    result = Proc.jobs.refresh(stale_timeout=0)
    assert _statuses(Proc.jobs) == {0: "pending"}
    assert result["removed"] == 2


def test_configured_stale_timeout_zero_means_no_grace_period(pipeline):
    """``config.jobs.stale_timeout = 0`` makes the refresh in ``populate()`` remove vanished jobs at once."""
    Raw, Proc = pipeline
    Raw.insert([dict(raw_id=i, v=float(i)) for i in range(2)])
    Proc.jobs.refresh()
    assert Proc.jobs.reserve({"raw_id": 0})  # keeps populate() from computing raw_id=0
    (Raw & {"raw_id": 1}).delete(prompt=False)

    with dj.config.override(jobs={"stale_timeout": 0}):
        Proc.populate(reserve_jobs=True, suppress_errors=True)

    assert _statuses(Proc.jobs) == {0: "reserved"}


def test_refresh_cleanup_is_set_based(pipeline, monkeypatch):
    """Cleanup issues a fixed number of statements, not one per vanished key."""
    Raw, Proc = pipeline
    n = 40
    with dj.config.override(jobs={"keep_completed": True}):
        Raw.insert([dict(raw_id=i, v=float(i)) for i in range(n)])
        Proc.populate(reserve_jobs=True)
        Raw.delete(prompt=False)
        _backdate(Proc.jobs)  # also past stale_timeout: both cleanup steps apply

        jobs = Proc.jobs
        queries = []
        query = jobs.connection.query

        def counting_query(sql, *args, **kwargs):
            queries.append(sql)
            return query(sql, *args, **kwargs)

        monkeypatch.setattr(jobs.connection, "query", counting_query)
        result = jobs.refresh()
        monkeypatch.undo()

        assert result["removed"] == n
        assert len(Proc.jobs) == 0
        deletes = [sql for sql in queries if sql.lstrip().upper().startswith("DELETE")]
        assert 1 <= len(deletes) <= 3  # vanished records, stale jobs, pending jobs already in the target
        assert len(queries) < n


def test_refresh_keeps_completed_jobs_with_namesake_target_attributes(schema_by_backend):
    """
    Refresh with keep_completed matches the target by primary key only.

    The target's secondary attributes duration and version had the names of
    jobs columns before 2.4. Matched on them, a completed job looked missing from the target and
    was re-pended.
    """

    @schema_by_backend
    class Raw(dj.Entry):
        definition = """
        raw_id : int32
        ---
        v : float32
        """

    @schema_by_backend
    class Timed(dj.Compute):
        definition = """
        -> Raw
        ---
        duration = null : float64
        version = null : varchar(64)
        """

        def make(self, key):
            self.insert1(dict(key, duration=None if key["raw_id"] % 2 else 1.5, version="1"))

    with dj.config.override(jobs={"keep_completed": True}):
        Raw.insert([dict(raw_id=i, v=float(i)) for i in range(4)])
        Timed.populate(reserve_jobs=True)
        assert len(Timed()) == 4
        assert _statuses(Timed.jobs) == {i: "success" for i in range(4)}

        result = Timed.jobs.refresh()

        assert result["re_pended"] == 0
        assert _statuses(Timed.jobs) == {i: "success" for i in range(4)}
        # a deleted row is still re-pended
        (Timed & "raw_id = 0").delete_quick()
        assert Timed.jobs.refresh()["re_pended"] == 1
        assert _statuses(Timed.jobs) == {0: "pending", 1: "success", 2: "success", 3: "success"}


def test_refresh_keeps_completed_jobs_with_namesake_key_source_attributes(schema_by_backend):
    """An overridden key_source whose secondary attribute had the name of a jobs column before 2.4."""

    @schema_by_backend
    class Raw(dj.Entry):
        definition = """
        raw_id : int32
        ---
        user : varchar(255)
        """

    @schema_by_backend
    class Owned(dj.Compute):
        definition = """
        -> Raw
        """

        @property
        def key_source(self):  # not a key_scope: only an override can have secondary attributes
            return Raw & "raw_id >= 0"

        def make(self, key):
            self.insert1(key)

    with dj.config.override(jobs={"keep_completed": True}):
        Raw.insert([dict(raw_id=i, user="someone-else") for i in range(3)])
        with pytest.warns(DeprecationWarning, match="Owned overrides `key_source`"):
            Owned.populate(reserve_jobs=True)
        (Owned & "raw_id = 0").delete_quick()

        result = Owned.jobs.refresh()

        # matched on user too, the success record of raw_id 0 would not be re-pended
        assert result["re_pended"] == 1
        assert _statuses(Owned.jobs) == {0: "pending", 1: "success", 2: "success"}


def test_refresh_keeps_completed_jobs_with_varchar_status_in_target(schema_by_backend):
    """
    The target's NOT NULL secondary attributes status, user, host and priority had
    the names of jobs columns before 2.4, and its status is a varchar where the jobs status is an enum.

    Matched on them, PostgreSQL could not compare varchar with the enum, and MySQL
    found no match and re-pended every completed job.
    """

    @schema_by_backend
    class Raw(dj.Entry):
        definition = """
        raw_id : int32
        ---
        v : float32
        """

    @schema_by_backend
    class Reviewed(dj.Compute):
        definition = """
        -> Raw
        ---
        status : varchar(16)
        user : varchar(255)
        host : varchar(255)
        priority : int8
        """

        def make(self, key):
            self.insert1(dict(key, status="approved", user="alice", host="lab-1", priority=1))

    with dj.config.override(jobs={"keep_completed": True}):
        Raw.insert([dict(raw_id=i, v=float(i)) for i in range(5)])
        Reviewed.populate(reserve_jobs=True)
        assert len(Reviewed()) == 5
        assert _statuses(Reviewed.jobs) == {i: "success" for i in range(5)}

        result = Reviewed.jobs.refresh()

        assert result["re_pended"] == 0
        assert _statuses(Reviewed.jobs) == {i: "success" for i in range(5)}
        # a deleted row is still re-pended
        (Reviewed & "raw_id = 0").delete_quick()
        assert Reviewed.jobs.refresh()["re_pended"] == 1
        assert _statuses(Reviewed.jobs) == {0: "pending", **{i: "success" for i in range(1, 5)}}
