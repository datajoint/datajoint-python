"""
Inserts into the parts of auto-populated tables (#1768, item 1).

The parts of an Ingest or Compute master are filled by the master's ``make()``.
An insert into one of them from anywhere else issues a FutureWarning that names
the caller's line, and proceeds. ``allow_direct_insert=True`` silences it.
"""

import inspect
import time
import warnings

import pandas
import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture
def schema(connection_by_backend):
    schema = dj.Schema(f"djtest_part_insert_{str(int(time.time() * 1000))[-8:]}", connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


@pytest.fixture
def session(schema):
    @schema
    class Session(dj.Entry):
        definition = """
        session_id : int32
        """

        class Trial(dj.Part):
            definition = """
            -> master
            trial_id : int32
            """

    with warnings.catch_warnings():
        warnings.simplefilter("error", FutureWarning)  # a part of an Entry master
        Session.insert([{"session_id": 1}, {"session_id": 2}])
        Session.Trial.insert([{"session_id": s, "trial_id": t} for s in (1, 2) for t in (1, 2)])
    return Session


def _declare(schema, session, tier):
    """An auto-populated table with a part."""

    class Segmentation(tier):
        definition = """
        -> Session
        """

        class Roi(dj.Part):
            definition = """
            -> master
            roi_id : int32
            """

        def make(self, key):
            self.insert1(key)
            self.Roi.insert1({**key, "roi_id": 1})

    return schema(Segmentation, context=dict(Session=session))


@pytest.mark.parametrize("tier", [dj.Ingest, dj.Compute])
def test_direct_insert_warns_and_proceeds(schema, session, tier):
    Segmentation = _declare(schema, session, tier)
    Segmentation.populate()

    with pytest.warns(FutureWarning) as caught:
        Segmentation.Roi.insert1({"session_id": 1, "roi_id": 2})
        first = inspect.currentframe().f_lineno
        Segmentation.Roi.insert([{"session_id": 1, "roi_id": 3}])
        Segmentation.Roi().insert_dataframe(pandas.DataFrame({"session_id": [1], "roi_id": [4]}))
        with Segmentation.Roi.staged_insert1 as staged:
            staged.rec.update(session_id=1, roi_id=5)
        Segmentation.Roi.insert(Segmentation.Roi.proj() & {"roi_id": 5}, skip_duplicates=True)
    assert len(caught) == 5
    assert {w.filename for w in caught} == {__file__}
    assert [w.lineno - first for w in caught][:3] == [-1, 1, 2]
    message = str(caught[0].message)
    assert "Segmentation.Roi" in message
    assert "Insert part rows in the master's make(), or pass allow_direct_insert=True" in message
    assert "A later release will raise an error" in message
    assert set((Segmentation.Roi & {"session_id": 1}).to_arrays("roi_id")) == {1, 2, 3, 4, 5}

    with pytest.raises(DataJointError, match="allow_direct_insert"):  # the master still refuses
        Segmentation.insert1({"session_id": 3})


@pytest.mark.filterwarnings("error::FutureWarning")
def test_allow_direct_insert_is_silent(schema, session):
    Segmentation = _declare(schema, session, dj.Compute)
    Segmentation.populate()
    Segmentation.Roi.insert1({"session_id": 1, "roi_id": 2}, allow_direct_insert=True)
    Segmentation.Roi.insert([{"session_id": 1, "roi_id": 3}], allow_direct_insert=True)
    Segmentation.Roi().insert_dataframe(pandas.DataFrame({"session_id": [1], "roi_id": [4]}), allow_direct_insert=True)
    assert len(Segmentation.Roi & {"session_id": 1}) == 4


@pytest.mark.filterwarnings("error::FutureWarning")
@pytest.mark.parametrize("reserve_jobs", [False, True])
@pytest.mark.parametrize("form", ["plain", "three-part", "generator"])
def test_inserts_in_make_are_silent(schema, session, form, reserve_jobs):
    Session = session  # the name in the definition

    @schema
    class Segmentation(dj.Compute):
        definition = """
        -> Session
        """

        class Roi(dj.Part):
            definition = """
            -> master
            roi_id : int32
            """

        class Copy(dj.Part):
            definition = """
            -> master
            trial_id : int32
            """

        def _write(self, key):
            self.insert1(key)
            self.Roi.insert1({**key, "roi_id": 1})
            self.Roi().insert([{**key, "roi_id": 2}])
            self.Roi().insert_dataframe(pandas.DataFrame([{**key, "roi_id": 3}]))
            with self.Roi.staged_insert1 as staged:
                staged.rec.update(key, roi_id=4)
            self.Copy.insert(Session.Trial & key)

        if form == "plain":

            def make(self, key):
                self._write(key)

        elif form == "three-part":

            def make_fetch(self, key):
                return ((Session & key).fetch1("session_id"),)

            def make_compute(self, key, session_id):
                return (session_id,)

            def make_insert(self, key, session_id):
                self._write(key)

        else:

            def make(self, key):
                fetched = (Session & key).fetch1("session_id")
                computed = yield fetched
                if computed is None:
                    yield fetched + 1
                assert computed == fetched + 1
                self._write(key)
                yield

    Segmentation.populate(reserve_jobs=reserve_jobs)
    assert len(Segmentation()) == 2
    assert len(Segmentation.Roi()) == 8
    assert len(Segmentation.Copy()) == 4

    with pytest.raises(FutureWarning):  # make() has returned
        Segmentation.Roi.insert1({"session_id": 1, "roi_id": 5})


@pytest.mark.filterwarnings("error::FutureWarning")
@pytest.mark.parametrize("depth", [1, 2])
def test_make_in_a_subclass_of_a_virtual_table_is_silent(schema, session, depth):
    _declare(schema, session, dj.Compute)
    module = dj.VirtualModule("module", schema.database, connection=schema.connection)

    class Segmentation(module.Segmentation):
        def make(self, key):
            self.insert1(key)
            self.Roi.insert1({**key, "roi_id": 1})

    if depth == 2:

        class Segmentation(Segmentation):
            pass

    Segmentation.populate()
    assert len(Segmentation.Roi()) == 2
    with pytest.raises(FutureWarning):  # outside make()
        Segmentation.Roi.insert1({"session_id": 1, "roi_id": 2})


@pytest.mark.filterwarnings("error::FutureWarning")
def test_parts_of_other_masters_are_silent(schema):
    @schema
    class Method(dj.Lookup):
        definition = """
        method_id : int32
        """
        contents = [{"method_id": 1}, {"method_id": 2}]

        class Parameter(dj.Part):
            definition = """
            -> master
            parameter_id : int32
            """

    assert len(Method()) == 2
    Method.Parameter.insert1({"method_id": 1, "parameter_id": 1})
    assert len(Method.Parameter()) == 1


def test_part_without_a_master_allows_insert():
    class Orphan(dj.Part):
        definition = """
        orphan_id : int32
        """

    assert Orphan()._allow_insert is True
