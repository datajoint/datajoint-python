"""``populate()`` when a row that a key references is deleted by another session, and keys that must not look like it."""

import time
import uuid
from unittest import mock

import pytest

import datajoint as dj


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema = dj.Schema(f"djtest_vanish_{backend}_{test_id}"[:64], connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


def _other_session(db_creds_by_backend):
    """A second connection, standing for another session."""
    return dj.Connection(
        host=db_creds_by_backend["host"],
        user=db_creds_by_backend["user"],
        password=db_creds_by_backend["password"],
    )


@pytest.mark.requires_server(reason="the test opens a second session on the same database")
@pytest.mark.parametrize("reads_parent", [True, False])
def test_vanished_parent_skips_the_key(schema_by_backend, db_creds_by_backend, reads_parent):
    """A key whose parent row another session deletes while make() runs is skipped, with no error job."""
    schema = schema_by_backend
    other = _other_session(db_creds_by_backend)

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        """

    Subject.insert([(1,), (2,)])
    subject = Subject.full_table_name

    @schema
    class Summary(dj.Compute):
        definition = """
        -> Subject
        """

        def make(self, key):
            if key["subject_id"] == 1:
                other.query(f"DELETE FROM {subject} WHERE subject_id = %s", args=(1,))  # committed at once
            if reads_parent:
                (Subject & key).to_dicts()
            self.insert1(key)

    try:
        Summary.populate(reserve_jobs=True, suppress_errors=False)
    finally:
        other.close()
    assert Summary.keys() == [{"subject_id": 2}]
    assert len(Summary.jobs.errors) == 0


def test_vanished_parent_skipped_before_make(schema_by_backend):
    """A key whose parent row is gone before make() runs is skipped without calling make()."""
    schema = schema_by_backend
    calls = []

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        """

    Subject.insert([(1,), (2,)])

    @schema
    class Summary(dj.Compute):
        definition = """
        -> Subject
        """

        def make(self, key):
            calls.append(key["subject_id"])
            self.insert1(key)

    original = Summary._vanished_parent

    def vanish_first(self, key):
        if key["subject_id"] == 1:
            (Subject & key).delete_quick()  # the key left the key source after it was read
        return original(self, key)

    with mock.patch.object(Summary, "_vanished_parent", vanish_first):
        Summary.populate(suppress_errors=False)
    assert calls == [2]
    assert Summary.keys() == [{"subject_id": 2}]


def test_failed_make_with_its_parents_present_records_an_error(schema_by_backend):
    """A make() that fails while every row its key references exists is an error, not a skipped key."""
    schema = schema_by_backend

    @schema
    class Subject(dj.Entry):
        definition = """
        subject_id : int32
        """

    Subject.insert1((1,))

    @schema
    class Summary(dj.Compute):
        definition = """
        -> Subject
        """

        def make(self, key):
            raise ValueError("bad data")

    Summary.populate(reserve_jobs=True, suppress_errors=True)
    assert len(Summary.jobs.errors) == 1


# --- key values --------------------------------------------------------------------


def test_backslash_key_is_made(schema_by_backend):
    """A key whose value holds a backslash or a quote is made, and not skipped as if its parent were gone."""
    schema = schema_by_backend

    @schema
    class Item(dj.Lookup):
        definition = """
        name : varchar(16)
        """
        contents = [("plain",), ("back\\slash",), ("it's",)]

    @schema
    class Derived(dj.Compute):
        definition = """
        -> Item
        ---
        n : int32
        """

        def make(self, key):
            self.insert1({**key, "n": 1})

    Derived.populate(suppress_errors=False)
    assert {row["name"] for row in Derived.to_dicts()} == {"plain", "back\\slash", "it's"}


def test_uuid_key_is_made(schema_by_backend, db_creds_by_backend):
    """A key below a uuid primary key is made, and not skipped as if its parent were gone."""
    if db_creds_by_backend["backend"] == "postgresql":
        pytest.skip("insert sends a uuid as bytes, which a PostgreSQL uuid column refuses")
    schema = schema_by_backend

    @schema
    class Topic(dj.Lookup):
        definition = """
        topic_id : uuid
        """
        contents = [(uuid.UUID(int=1),), (uuid.UUID(int=2),)]

    @schema
    class Words(dj.Compute):
        definition = """
        -> Topic
        ---
        n : int32
        """

        def make(self, key):
            self.insert1({**key, "n": len(Topic & key)})

    Words.populate(suppress_errors=False)
    assert set(Words.to_arrays("n")) == {1}
    assert Words.progress() == (0, 2)


# --- a row read by make_fetch


@pytest.mark.requires_server(reason="the test opens a second session on the same database")
def test_tripartite_referenced_row_deleted_between_runs(schema_by_backend, db_creds_by_backend):
    """A row read in the first make_fetch and deleted before the second makes the job fail."""
    schema = schema_by_backend
    other = _other_session(db_creds_by_backend)

    @schema
    class Model(dj.Lookup):
        definition = """
        model_id : int32
        ---
        model_name : varchar(16)
        """
        contents = [(1, "small"), (2, "large")]

    @schema
    class Params(dj.Lookup):
        definition = """
        params_id : int32
        ---
        model_choice : int32      # the model these parameters are for (not a foreign key)
        """
        contents = [(1, 2)]

    model = Model.full_table_name

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        """

        def make_fetch(self, key):
            choice = (Params & key).fetch1("model_choice")
            return ((Model & {"model_id": choice}).fetch1("model_id"),)

        def make_compute(self, key, model_id):
            # another session deletes the model while the job computes outside the transaction
            other.query(f"DELETE FROM {model} WHERE model_id = %s", args=(model_id,))
            return (model_id,)

        def make_insert(self, key, model_id):
            self.insert1({**key, "model_id": model_id})

    try:
        Fit.populate(reserve_jobs=True, suppress_errors=True)
    finally:
        other.close()
    assert len(Fit()) == 0
    assert len(Fit.jobs.errors) == 1
