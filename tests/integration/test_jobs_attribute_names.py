"""
The attributes of a jobs table start with an underscore, which no other table can
declare, so a key attribute may be named status, priority, or pid (#1840). A jobs
table whose attributes are not those it would be declared with now is refused until
it is dropped and declared again.
"""

import logging
import time
from unittest import mock

import pytest

import datajoint as dj
from datajoint.errors import DataJointError
from datajoint.jobs import JOBS_ATTRIBUTE_NAMES, Job

EARLIER_NAMES = [name.removeprefix("_") for name in JOBS_ATTRIBUTE_NAMES]


@pytest.fixture
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    schema = dj.Schema(f"djtest_jobnames_{backend}_{str(time.time_ns())[-10:]}", connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


def _pipeline(schema, name, fail=False):
    @schema
    class Recording(dj.Entry):
        definition = f"""
        {name} : int32
        """

    @schema
    class Summary(dj.Compute):
        definition = """
        -> Recording
        ---
        n : int32
        """

        def make(self, key):
            if fail:
                raise ValueError("no summary")
            self.insert1(dict(key, n=1))

    Recording.insert([{name: i} for i in (7, 8, 9)])
    return Recording, Summary


_definition = Job._generate_definition


def _definition_without_an_attribute(self):
    lines = _definition(self).splitlines()
    return "\n".join(line for line in lines if not line.strip().startswith("_host"))


def _definition_with_another_attribute(self):
    return _definition(self).replace("    INDEX", '    _node="" : varchar(16)\n    INDEX')


def _definition_of_2_3(self):
    key = "\n".join(f"{name} : {dtype}" for name, dtype in self._pk_attrs)
    return f"""
    # Job queue for {self._target.full_table_name}
    {key}
    ---
    status          : enum('pending', 'reserved', 'success', 'error', 'ignore')
    priority        : int8
    created_time=CURRENT_TIMESTAMP(3) : datetime(3)
    scheduled_time=CURRENT_TIMESTAMP(3) : datetime(3)
    reserved_time=null  : datetime(3)
    completed_time=null : datetime(3)
    duration=null   : float64
    error_message="" : varchar(2047)
    error_stack=null : <blob>
    user=""         : varchar(255)
    host=""         : varchar(255)
    pid=0           : int32
    connection_id=0 : int64
    version=""      : varchar(64)
    INDEX (status, priority, scheduled_time)
    """


@pytest.mark.parametrize("name", EARLIER_NAMES)
def test_key_may_have_any_name(schema_by_backend, name):
    _, Summary = _pipeline(schema_by_backend, name)
    with dj.config.override(jobs={"keep_completed": True}):
        Summary.populate(reserve_jobs=True)
    assert set(Summary.to_arrays(name)) == set(Summary.jobs.completed.to_arrays(name)) == {7, 8, 9}
    assert Summary.jobs.progress()["total"] == 3


@pytest.mark.parametrize("name", ["status", "priority", "pid"])
def test_errors_and_ignored_jobs_keep_their_keys(schema_by_backend, name):
    _, Summary = _pipeline(schema_by_backend, name, fail=True)
    Summary.jobs.ignore({name: 7})
    Summary.populate(reserve_jobs=True, suppress_errors=True)
    assert set(Summary.jobs.errors.to_arrays(name)) == {8, 9}
    assert set(Summary.jobs.ignored.to_arrays(name)) == {7}
    Summary.jobs.errors.delete()
    assert Summary.jobs.refresh()["added"] == 2


@pytest.mark.parametrize(
    "name, declared_as",
    [
        ("recording_id", _definition_of_2_3),
        ("status", _definition_of_2_3),
        ("recording_id", _definition_without_an_attribute),
        ("recording_id", _definition_with_another_attribute),
    ],
)
def test_mismatched_jobs_table_is_refused_until_declared_again(schema_by_backend, caplog, name, declared_as):
    with mock.patch.object(Job, "_generate_definition", declared_as):
        _, Summary = _pipeline(schema_by_backend, name)
    message = r"does not match .*\.drop_quick\(\), then .* schema\.declare_jobs\(\)"

    for use in (
        lambda: Summary.populate(reserve_jobs=True),
        lambda: Summary.jobs,
        lambda: schema_by_backend.jobs[0].refresh(),
        lambda: schema_by_backend.jobs[0].progress(),
    ):
        with pytest.raises(DataJointError, match=message):
            use()
    with caplog.at_level(logging.WARNING, logger="datajoint"):
        assert schema_by_backend.declare_jobs() == []
    assert "does not match" in caplog.text

    # populate() without jobs does not depend on them
    Summary.populate({name: 7})
    assert set(Summary.to_arrays(name)) == {7}

    for jobs in schema_by_backend.jobs:
        jobs.drop()
    assert [jobs.table_name for jobs in schema_by_backend.declare_jobs()] == ["~~summary"]
    Summary.populate(reserve_jobs=True)
    assert set(Summary.to_arrays(name)) == {7, 8, 9}


def test_attributes_of_a_jobs_table_are_visible(schema_by_backend):
    """The leading underscore hides an attribute in other tables, not in a jobs table."""
    _, Summary = _pipeline(schema_by_backend, "status", fail=True)
    Summary.populate(reserve_jobs=True, suppress_errors=True)
    assert Summary.jobs.heading.names == ["status", *JOBS_ATTRIBUTE_NAMES]
    assert "_status" in repr(Summary.jobs) and "ValueError: no" in repr(Summary.jobs)
    assert len(Summary.jobs & {"_status": "error"}) == len(Summary.jobs & "_status = 'error'") == 3
    assert len(Summary.jobs & {"_status": "pending"}) == 0
    assert (Summary.jobs & {"status": 7}).fetch1("_error_message") == "ValueError: no summary"
    free = dj.FreeTable(schema_by_backend.connection, Summary.jobs.full_table_name)
    assert set(free.proj(state="_status").to_arrays("state")) == {"error"}


@pytest.mark.parametrize("attribute", ["_status : int32", "-> Recording.proj(_status='recording_id')"])
def test_no_other_table_can_declare_the_names(schema_by_backend, attribute):
    Recording, _ = _pipeline(schema_by_backend, "recording_id")

    class Other(dj.Entry):
        definition = f"""
        {attribute}
        """

    with pytest.raises(DataJointError, match="underscore"):
        schema_by_backend(Other, context=dict(Recording=Recording))
