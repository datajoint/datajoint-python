"""
``populate(reserve_jobs=True)`` takes from the job queue only keys that are still to do (#1769).

A pending job is reserved and passed to ``make()`` only when its key is in the current
``key_source`` and not yet in the target, with or without restrictions. Pending jobs
outside that set are left for ``Job.refresh()``: one whose key has left ``key_source``
is removed after ``stale_timeout``, as before, and one whose key is already in the
target is removed on the next refresh.
"""

import time

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """Create a fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema_name = f"djtest_reservejobs_{backend}_{test_id}"[:64]
    drop = f"DROP DATABASE IF EXISTS {connection_by_backend.adapter.quote_identifier(schema_name)}"

    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(drop)
        except Exception:
            pass

    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema

    if connection_by_backend.is_connected:
        try:
            connection_by_backend.query(drop)
        except Exception:
            pass


@pytest.fixture
def gated(schema_by_backend):
    """A table whose key_source is restricted by a condition on its parent."""

    @schema_by_backend
    class Raw(dj.Manual):
        definition = """
        raw_id : int32
        ---
        v : float32
        """

    @schema_by_backend
    class Gated(dj.Computed):
        definition = """
        -> Raw
        ---
        w : float32
        """

        made = []

        @property
        def key_source(self):
            return Raw & "v >= 0"

        def make(self, key):
            type(self).made.append(key["raw_id"])
            self.insert1(dict(key, w=2 * (Raw & key).fetch1("v")))

    Gated.made = []
    return Raw, Gated


def _statuses(jobs):
    """Map raw_id to job status."""
    return {row["raw_id"]: row["_status"] for row in jobs.proj("_status").to_dicts()}


@pytest.mark.parametrize("restricted", [False, True])
def test_job_outside_key_source_is_not_made(gated, restricted):
    """A pending job whose key has left key_source is not reserved or made; refresh removes it after the grace period."""
    Raw, Gated = gated
    Raw.insert([dict(raw_id=i, v=1.0) for i in range(2)])
    Gated.jobs.refresh(delay=-1)  # queues raw_id 0 and 1
    Raw.update1(dict(raw_id=0, v=-1.0))  # raw_id=0 leaves key_source

    restrictions = ("raw_id < 10",) if restricted else ()
    with dj.config.override(jobs={"keep_completed": True}):
        result = Gated.populate(*restrictions, reserve_jobs=True)

    assert Gated.made == [1]
    assert result == {"success_count": 1, "error_list": []}
    assert Gated.keys(order_by="raw_id") == [{"raw_id": 1}]
    # The stale job stays pending until refresh removes it, as refresh does without populate.
    assert _statuses(Gated.jobs) == {0: "pending", 1: "success"}
    Gated.jobs.refresh(stale_timeout=0)
    assert _statuses(Gated.jobs) == {1: "success"}


@pytest.mark.parametrize("restricted", [False, True])
def test_job_of_deleted_upstream_row_is_not_made(gated, restricted):
    """A pending job whose upstream row was deleted does not reach make() or record an error."""
    Raw, Gated = gated
    Raw.insert([dict(raw_id=i, v=1.0) for i in range(2)])
    Gated.jobs.refresh(delay=-1)
    (Raw & {"raw_id": 0}).delete(prompt=False)

    restrictions = ("raw_id < 10",) if restricted else ()
    result = Gated.populate(*restrictions, reserve_jobs=True, suppress_errors=True)

    assert Gated.made == [1]
    assert result == {"success_count": 1, "error_list": []}
    assert _statuses(Gated.jobs) == {0: "pending"}  # within stale_timeout; keep_completed=False removed raw_id=1


@pytest.mark.parametrize("restricted", [False, True])
def test_job_already_in_target_is_not_reserved(gated, restricted):
    """A pending job whose key is already in the target is not reserved; the next refresh removes it."""
    Raw, Gated = gated
    Raw.insert([dict(raw_id=i, v=1.0) for i in range(2)])
    Gated.jobs.refresh(delay=-1)
    Gated.insert1(dict(raw_id=0, w=5.0), allow_direct_insert=True)  # computed elsewhere

    restrictions = ("raw_id < 10",) if restricted else ()
    with dj.config.override(jobs={"keep_completed": True}):
        result = Gated.populate(*restrictions, reserve_jobs=True, refresh=False)
        assert Gated.made == [1]
        assert result == {"success_count": 1, "error_list": []}
        assert (Gated & {"raw_id": 0}).fetch1("w") == 5.0
        assert _statuses(Gated.jobs) == {0: "pending", 1: "success"}

        assert Gated.jobs.refresh()["removed"] == 1
        assert _statuses(Gated.jobs) == {1: "success"}


def test_refresh_in_populate_removes_job_already_in_target(gated):
    """With auto_refresh, populate() itself clears a pending job whose key is already in the target."""
    Raw, Gated = gated
    Raw.insert([dict(raw_id=i, v=1.0) for i in range(2)])
    Gated.jobs.refresh(delay=-1)
    Gated.insert1(dict(raw_id=0, w=5.0), allow_direct_insert=True)

    with dj.config.override(jobs={"keep_completed": True}):
        Gated.populate(reserve_jobs=True)

    assert Gated.made == [1]
    assert _statuses(Gated.jobs) == {1: "success"}


def test_refresh_keeps_reserved_job_already_in_target(gated):
    """Refresh removes only pending jobs in the target: a reserved job belongs to its worker."""
    Raw, Gated = gated
    Raw.insert([dict(raw_id=i, v=1.0) for i in range(2)])
    Gated.jobs.refresh(delay=-1)
    assert Gated.jobs.reserve({"raw_id": 0})
    Gated.insert1(dict(raw_id=0, w=5.0), allow_direct_insert=True)

    assert Gated.jobs.refresh()["removed"] == 0
    assert _statuses(Gated.jobs) == {0: "reserved", 1: "pending"}


@pytest.mark.parametrize("restricted", [False, True])
def test_valid_jobs_are_made(gated, restricted):
    """Pending jobs in key_source and not in the target are made as before, in queue order."""
    Raw, Gated = gated
    Raw.insert([dict(raw_id=i, v=float(i)) for i in range(4)])

    restrictions = ("raw_id >= 2",) if restricted else ()
    with dj.config.override(jobs={"keep_completed": True}):
        result = Gated.populate(*restrictions, reserve_jobs=True)

    expected = [2, 3] if restricted else [0, 1, 2, 3]
    assert sorted(Gated.made) == expected
    assert result == {"success_count": len(expected), "error_list": []}
    assert [k["raw_id"] for k in Gated.keys(order_by="raw_id")] == expected
    assert {k for k, s in _statuses(Gated.jobs).items() if s == "success"} == set(expected)


def test_max_calls_counts_only_jobs_to_do(gated):
    """max_calls limits the jobs to do: stale jobs ahead in the queue do not use it up."""
    Raw, Gated = gated
    Raw.insert([dict(raw_id=i, v=1.0) for i in range(4)])
    Gated.jobs.refresh(delay=-1, priority=5)
    Raw.update1(dict(raw_id=0, v=-1.0))
    Raw.update1(dict(raw_id=1, v=-1.0))
    for raw_id in (0, 1):  # put the stale jobs first in the queue
        Gated.jobs.update1(dict(raw_id=raw_id, _priority=0))

    result = Gated.populate(reserve_jobs=True, max_calls=2, refresh=False)

    assert sorted(Gated.made) == [2, 3]
    assert result["success_count"] == 2
