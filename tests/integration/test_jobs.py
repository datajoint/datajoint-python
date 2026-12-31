"""Tests for per-table Job management (AutoPopulate 2.0)."""

import datetime
import random
import string
import time

import pytest

import datajoint as dj
from datajoint.jobs import ERROR_MESSAGE_LENGTH, TRUNCATION_APPENDIX

from tests import schema
from tests.schema_uuid import BasicComputed


def test_reserve_job(clean_jobs, subject, experiment):
    """Test job reservation, completion, and error workflows."""
    assert subject

    # Refresh jobs to create pending entries
    experiment.jobs.refresh()
    pending_count = len(experiment.jobs.pending)
    assert pending_count > 0, "no pending jobs created"

    # Reserve all pending jobs
    keys = experiment.jobs.pending.keys()
    for key in keys:
        assert experiment.jobs.reserve(key), "failed to reserve a job"

    # Try to reserve already-reserved jobs - should fail
    for key in keys:
        assert not experiment.jobs.reserve(key), "failed to respect reservation"

    # Complete jobs
    for key in keys:
        experiment.jobs.complete(key)

    # Check jobs are completed (or deleted if keep_completed=False)
    if dj.config.jobs.keep_completed:
        assert len(experiment.jobs.completed) == len(keys)
    else:
        assert len(experiment.jobs) == 0, "failed to free jobs"

    # Refresh again to create new pending jobs
    experiment.jobs.refresh()
    keys = experiment.jobs.pending.keys()

    # Reserve and mark as error
    for key in keys:
        experiment.jobs.reserve(key)
        experiment.jobs.error(key, "error message")

    # Try to reserve error jobs - should fail
    for key in keys:
        assert not experiment.jobs.reserve(key), "failed to ignore error jobs"

    # Clear error jobs
    experiment.jobs.errors.delete()
    assert len(experiment.jobs) == 0, "failed to clear error jobs"


def test_job_status_filters(clean_jobs, subject, experiment):
    """Test job status filter properties."""
    # Refresh to create pending jobs
    experiment.jobs.refresh()

    # All should be pending
    total = len(experiment.jobs)
    assert total > 0
    assert len(experiment.jobs.pending) == total
    assert len(experiment.jobs.reserved) == 0
    assert len(experiment.jobs.errors) == 0

    # Reserve some jobs
    keys = experiment.jobs.pending.keys(limit=2)
    for key in keys:
        experiment.jobs.reserve(key)

    assert len(experiment.jobs.reserved) == 2

    # Mark one as error
    experiment.jobs.error(keys[0], "test error")
    assert len(experiment.jobs.errors) == 1


def test_sigint(clean_jobs, schema_any):
    """Test that KeyboardInterrupt is recorded as error."""
    sig_int_table = schema.SigIntTable()
    try:
        sig_int_table.populate(reserve_jobs=True)
    except KeyboardInterrupt:
        pass

    assert len(sig_int_table.jobs.errors) > 0, "SigInt job error not recorded"
    status, error_message = sig_int_table.jobs.errors.fetch1("_status", "_error_message")
    assert status == "error"
    assert "KeyboardInterrupt" in error_message


def test_sigterm(clean_jobs, schema_any):
    """Test that SystemExit is recorded as error."""
    sig_term_table = schema.SigTermTable()
    try:
        sig_term_table.populate(reserve_jobs=True)
    except SystemExit:
        pass

    assert len(sig_term_table.jobs.errors) > 0, "SigTerm job error not recorded"
    status, error_message = sig_term_table.jobs.errors.fetch1("_status", "_error_message")
    assert status == "error"
    assert "SIGTERM" in error_message or "SystemExit" in error_message


def test_suppress_dj_errors(clean_jobs, schema_any):
    """Test that DataJoint errors are suppressible."""
    error_class = schema.ErrorClass()
    error_class.populate(reserve_jobs=True, suppress_errors=True)
    assert len(schema.DjExceptionName()) == len(error_class.jobs.errors) > 0


def test_long_error_message(clean_jobs, subject, experiment):
    """Test that long error messages are truncated."""
    # Create long and short error messages
    long_error_message = "".join(random.choice(string.ascii_letters) for _ in range(ERROR_MESSAGE_LENGTH + 100))
    short_error_message = "".join(random.choice(string.ascii_letters) for _ in range(ERROR_MESSAGE_LENGTH // 2))

    # Refresh to create pending jobs
    experiment.jobs.refresh()
    key = experiment.jobs.pending.keys(limit=1)[0]

    # Test long error message truncation
    experiment.jobs.reserve(key)
    experiment.jobs.error(key, long_error_message)
    error_message = experiment.jobs.errors.fetch1("_error_message")
    assert len(error_message) == ERROR_MESSAGE_LENGTH, "error message is longer than max allowed"
    assert error_message.endswith(TRUNCATION_APPENDIX), "appropriate ending missing for truncated error message"
    experiment.jobs.delete()

    # Refresh and test short error message (not truncated)
    experiment.jobs.refresh()
    key = experiment.jobs.pending.keys(limit=1)[0]
    experiment.jobs.reserve(key)
    experiment.jobs.error(key, short_error_message)
    error_message = experiment.jobs.errors.fetch1("_error_message")
    assert error_message == short_error_message, "error messages do not agree"
    assert not error_message.endswith(TRUNCATION_APPENDIX), "error message should not be truncated"


def test_long_error_stack(clean_jobs, subject, experiment):
    """Test that long error stacks are stored correctly."""
    # Create long error stack
    STACK_SIZE = 89942  # Does not fit into small blob (should be 64k, but found to be higher)
    long_error_stack = "".join(random.choice(string.ascii_letters) for _ in range(STACK_SIZE))

    # Refresh to create pending jobs
    experiment.jobs.refresh()
    key = experiment.jobs.pending.keys(limit=1)[0]

    # Test long error stack
    experiment.jobs.reserve(key)
    experiment.jobs.error(key, "error message", long_error_stack)
    error_stack = experiment.jobs.errors.fetch1("_error_stack")
    assert error_stack == long_error_stack, "error stacks do not agree"


def test_populate_reserve_jobs_with_keep_completed(clean_jobs, subject, experiment):
    """Test populate(reserve_jobs=True) with keep_completed=True.

    Regression test for https://github.com/datajoint/datajoint-python/issues/1379
    The bug was that the `-` operator in jobs.refresh() didn't pass semantic_check=False,
    causing a DataJointError about different lineages when keep_completed=True.
    """
    # Clear experiment data to ensure there's work to do
    experiment.delete()

    with dj.config.override(jobs={"keep_completed": True, "add_job_metadata": True}):
        # Should not raise DataJointError about semantic matching
        experiment.populate(reserve_jobs=True)

        # Verify jobs completed successfully
        assert len(experiment) > 0, "No data was populated"
        assert len(experiment.jobs.errors) == 0, "Unexpected errors during populate"

        # With keep_completed=True, completed jobs should be retained
        assert len(experiment.jobs.completed) > 0, "Completed jobs not retained"


def test_jobs_refresh_with_keep_completed(clean_jobs, subject, experiment):
    """Test that jobs.refresh() works with keep_completed=True.

    Regression test for https://github.com/datajoint/datajoint-python/issues/1379
    """
    # Clear experiment data and jobs
    experiment.delete()
    experiment.jobs.delete()

    with dj.config.override(jobs={"keep_completed": True, "add_job_metadata": True}):
        # Refresh should create pending jobs without semantic matching error
        experiment.jobs.refresh()
        pending_before = len(experiment.jobs.pending)
        assert pending_before > 0, "No pending jobs created"

        # Manually reserve and complete a job
        key = experiment.jobs.pending.keys(limit=1)[0]
        experiment.jobs.reserve(key)
        experiment.jobs.complete(key)

        # Job should now be completed
        assert len(experiment.jobs.completed) == 1, "Job not marked as completed"

        # Calling refresh again should not raise semantic matching error
        experiment.jobs.refresh()  # This was failing before the fix


def test_jobs_table_uuid_fk_derived_pk(schema_uuid):
    """Jobs table generation must handle uuid-typed FK-derived primary keys (#1515).

    The auto-generated jobs table definition previously leaked the resolved SQL
    type (binary(16)) for a uuid PK attribute instead of the DataJoint alias
    (uuid), so declaring the ~~table raised
    "Unsupported attribute type binary(16)" on first .jobs access.
    """
    # Definition must carry the DataJoint alias, not the resolved SQL type.
    definition = BasicComputed.jobs.definition
    assert "uuid" in definition
    assert "binary(16)" not in definition

    # First .jobs access declares the ~~table; this is where the bug fired.
    BasicComputed.jobs.refresh()
    assert BasicComputed.jobs.is_declared

    # The declared PK attribute round-trips back to uuid / binary(16).
    pk = BasicComputed.jobs.heading.primary_key
    assert "item" in pk
    assert BasicComputed.jobs.heading["item"].original_type == "uuid"


# Each make() below sleeps this long between reserve() and complete()/error().
MAKE_SECONDS = 0.15


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """Create a fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema = dj.Schema(f"djtest_jobs_{backend}_{test_id}"[:64], connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


def test_completed_time_precision(schema_by_backend):
    """_completed_time keeps datetime(3) precision on success, so it never precedes _reserved_time (#1600)."""

    @schema_by_backend
    class Item(dj.Manual):
        definition = """
        item : int32
        """

    @schema_by_backend
    class Result(dj.Computed):
        definition = """
        -> Item
        ---
        value : int32
        """

        def make(self, key):
            time.sleep(MAKE_SECONDS)
            self.insert1(dict(key, value=key["item"]))

    Item.insert({"item": i} for i in range(3))
    with dj.config.override(jobs__keep_completed=True):
        Result.populate(reserve_jobs=True)
    jobs = Result.jobs.completed.to_dicts()
    assert len(jobs) == 3
    for job in jobs:
        # Truncated to the second, _completed_time falls before _reserved_time or short of make()'s sleep
        assert job["_completed_time"] - job["_reserved_time"] >= datetime.timedelta(seconds=0.1), job


def test_error_time_precision(schema_by_backend):
    """_completed_time keeps datetime(3) precision on error, so it never precedes _reserved_time (#1600)."""

    @schema_by_backend
    class Item(dj.Manual):
        definition = """
        item : int32
        """

    @schema_by_backend
    class Result(dj.Computed):
        definition = """
        -> Item
        ---
        value : int32
        """

        def make(self, key):
            time.sleep(MAKE_SECONDS)
            raise RuntimeError("not ready")

    Item.insert({"item": i} for i in range(3))
    Result.populate(reserve_jobs=True, suppress_errors=True)
    jobs = Result.jobs.errors.to_dicts()
    assert len(jobs) == 3
    for job in jobs:
        # Error records carry no duration, so this difference is the only record of how long make() ran
        assert job["_completed_time"] - job["_reserved_time"] >= datetime.timedelta(seconds=0.1), job
