"""
``self.upstream`` reads from the upstream cone of the whole row ``make()`` inserts.

It starts from ``U(S_k)``, the rows the key references through the primary key
and everything they depend on, built as one upward plan with several seeds. It
serves the parts of ancestor masters and the tables reached only through them
(#1481). A made reference (a foreign key outside the primary key, of the table or
of one of its parts) is fixed with ``self.upstream[X, key]`` and a key that gives
a declared key of ``X``; the rows above it are served only after that, with a key.
"""

import time
import uuid
from unittest import mock

import pytest

import datajoint as dj
import datajoint.diagram
from datajoint.errors import DataJointError, UpstreamKeyError


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema = dj.Schema(f"djtest_upcone_{backend}_{test_id}"[:64], connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


def _run(table_class, *restrictions):
    """Populate and raise the first make() error, if any."""
    table_class.populate(*restrictions, suppress_errors=False)


# --- U(S_k) ------------------------------------------------------------------------


def test_several_parents_one_plan(schema_by_backend):
    """Each parent in the primary key seeds the one upward plan; their ancestors are served."""
    schema = schema_by_backend

    @schema
    class Lab(dj.Lookup):
        definition = """
        lab_id : int32
        ---
        lab_name : varchar(16)
        """
        contents = [(1, "north"), (2, "south")]

    @schema
    class Subject(dj.Lookup):
        definition = """
        subject_id : int32
        ---
        -> Lab
        """
        contents = [(10, 1), (20, 2)]

    @schema
    class Method(dj.Lookup):
        definition = """
        method : varchar(8)
        """
        contents = [("a",), ("b",)]

    seen = {}
    plans = []

    @schema
    class Result(dj.Compute):
        definition = """
        -> Subject
        -> Method
        ---
        lab_name : varchar(16)
        """

        def make(self, key):
            real_plan = datajoint.diagram.plan

            def counting(*args, **kwargs):
                plans.append(args[1])
                return real_plan(*args, **kwargs)

            with mock.patch.object(datajoint.diagram, "plan", counting):
                upstream = self.upstream
            seen[(key["subject_id"], key["method"])] = (
                upstream[Subject].keys(),
                upstream[Method].keys(),
                upstream[Lab].fetch1("lab_name"),
            )
            self.insert1({**key, "lab_name": upstream[Lab].fetch1("lab_name")})

    _run(Result)
    assert len(seen) == 4
    assert seen[(20, "b")] == ([{"subject_id": 20}], [{"method": "b"}], "south")
    # one plan per make() call, seeded by both parents
    assert len(plans) == 4
    assert all({Subject.full_table_name, Method.full_table_name} <= set(seeds) for seeds in plans)


def test_parts_of_ancestor_masters(schema_by_backend):
    """#1481: the parts of an ancestor master and the tables reached only through them are served."""
    schema = schema_by_backend

    @schema
    class Device(dj.Lookup):
        definition = """
        device_id : int32
        ---
        device_name : varchar(16)
        """
        contents = [(1, "probe"), (2, "camera"), (3, "unused")]

    @schema
    class Recording(dj.Entry):
        definition = """
        recording_id : int32
        """

        class Source(dj.Part):
            definition = """
            -> master
            -> Device
            """

    Recording.insert([(1,), (2,)])
    Recording.Source.insert([(1, 1), (1, 2), (2, 3)])

    seen = {}

    @schema
    class Analysis(dj.Compute):
        definition = """
        -> Recording
        ---
        n_devices : int32
        """

        def make(self, key):
            names = sorted(self.upstream[Device].to_dicts(), key=lambda r: r["device_id"])
            seen[key["recording_id"]] = ([r["device_name"] for r in names], len(self.upstream[Recording.Source]))
            self.insert1({**key, "n_devices": len(names)})

    _run(Analysis)
    assert seen == {1: (["probe", "camera"], 2), 2: (["unused"], 1)}


def test_part_row_parent_gives_whole_instance(schema_by_backend):
    """A parent that is a part row brings its whole entity instance."""
    schema = schema_by_backend

    @schema
    class Segmentation(dj.Entry):
        definition = """
        seg_id : int32
        """

        class Cell(dj.Part):
            definition = """
            -> master
            cell_id : int32
            """

    Segmentation.insert([(1,), (2,)])
    Segmentation.Cell.insert([(1, 1), (1, 2), (1, 3), (2, 1)])
    seen = {}

    @schema
    class CellStat(dj.Compute):
        definition = """
        -> Segmentation.Cell
        ---
        n : int32
        """

        def make(self, key):
            seen[(key["seg_id"], key["cell_id"])] = (
                len(self.upstream[Segmentation.Cell]),
                len(self.upstream[Segmentation.Cell] & key),
            )
            self.insert1({**key, "n": 0})

    _run(CellStat, {"seg_id": 1, "cell_id": 2})
    assert seen == {(1, 2): (3, 1)}


def test_own_table_and_parts_raise(schema_by_backend):
    """make() writes its own table and parts and reads nothing from them."""
    schema = schema_by_backend

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    errors = []

    @schema
    class Fill(dj.Compute):
        definition = """
        -> Source
        """

        class Item(dj.Part):
            definition = """
            -> master
            item : int32
            """

        def make(self, key):
            for table in (Fill, Fill.Item):
                with pytest.raises(DataJointError, match="make\\(\\) fills") as info:
                    self.upstream[table]
                errors.append(str(info.value))
            self.insert1(key)

    _run(Fill)
    assert len(errors) == 2


def test_outside_table_raises(schema_by_backend):
    """A table that is not upstream at all raises, by class and by name."""
    schema = schema_by_backend

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    @schema
    class Unrelated(dj.Lookup):
        definition = """
        u_id : int32
        """
        contents = [(9,)]

    @schema
    class Fill(dj.Compute):
        definition = """
        -> Source
        """

        def make(self, key):
            with pytest.raises(DataJointError, match="not upstream"):
                self.upstream[Unrelated]
            with pytest.raises(DataJointError, match="not upstream"):
                self.upstream["Unrelated"]
            self.insert1(key)

    _run(Fill)
    assert len(Fill()) == 1


# --- made references ---------------------------------------------------------------


def _model_tables(schema):
    @schema
    class Architecture(dj.Lookup):
        definition = """
        arch_id : int32
        ---
        layers : int32
        """
        contents = [(1, 3), (2, 5)]

    @schema
    class Model(dj.Lookup):
        definition = """
        model_id : int32
        ---
        model_name : varchar(16)
        -> Architecture
        unique index (model_name)
        """
        contents = [(1, "small", 1), (2, "large", 2)]

        class Layer(dj.Part):
            definition = """
            -> master
            layer : int32
            ---
            weights : float64
            """

    Model.Layer.insert([(1, i, 0.1 * i) for i in range(3)] + [(2, i, 1.0 * i) for i in range(5)])

    @schema
    class Params(dj.Lookup):
        definition = """
        params_id : int32
        ---
        model_id : int32      # the model these parameters are for (not a foreign key)
        """
        contents = [(1, 1), (2, 2), (3, 7)]

    return Architecture, Model, Params


def test_made_reference_fixed_by_primary_key(schema_by_backend):
    """Above a made reference is readable only once self.upstream[X, key] fixes it, and only its rows."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    before, after = {}, {}

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        layers : int32
        total : float64
        """

        def make(self, key):
            params = self.upstream[Params].fetch1()
            try:
                self.upstream[Architecture, {"arch_id": 1}]
            except DataJointError as error:
                before[key["params_id"]] = str(error)
            # a fetched row as the key: its params_id is not an attribute of Model and is ignored
            model = self.upstream[Model, params].fetch1()
            layers = self.upstream[Architecture, model].fetch1("layers")
            weights = self.upstream[Model.Layer, model].to_arrays("weights")
            after[key["params_id"]] = (
                model["model_name"],
                len(self.upstream[Model, {}]),
                layers,
                len(weights),
            )
            self.insert1({**key, "model_id": model["model_id"], "layers": layers, "total": float(sum(weights))})

    _run(Fit, "params_id < 3")
    assert after == {1: ("small", 1, 3, 3), 2: ("large", 1, 5, 5)}
    assert set(before) == {1, 2}
    message = before[1]
    assert "self.upstream[Y, key]" in message and "model" in message.lower() and "declared" in message
    assert (Fit & {"params_id": 2}).fetch1("total") == pytest.approx(10.0)


def test_fixed_reference_is_not_in_the_key_parents_upstream(schema_by_backend):
    """self.upstream[X] reads U(S_k) only: a table readable through a fixed reference is read with a key."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    messages = []

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        """

        def make(self, key):
            model = self.upstream[Model, {"model_id": 1}].fetch1()
            with pytest.raises(DataJointError, match="fixed") as info:
                self.upstream[Architecture]
            messages.append(str(info.value))
            assert self.upstream[Architecture, {}].fetch1("arch_id") == 1  # every readable row
            assert self.upstream[Params].fetch1("params_id") == key["params_id"]
            self.insert1({**key, "model_id": model["model_id"]})

    _run(Fit, {"params_id": 1})
    assert len(messages) == 1 and "self.upstream[" in messages[0]


def test_made_reference_miss_and_nullable(schema_by_backend):
    """A fetch by declared key that finds no row raises UpstreamKeyError; a nullable reference may then store NULL."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    misses = []

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> [nullable] Model
        """

        def make(self, key):
            params = self.upstream[Params].fetch1()
            try:
                model = self.upstream[Model, {"model_id": params["model_id"]}]
            except UpstreamKeyError as error:
                misses.append(error)
                self.insert1({**key, "model_id": None})
                return
            self.insert1({**key, "model_id": model.fetch1("model_id")})

    _run(Fit)
    assert len(misses) == 1 and isinstance(misses[0], DataJointError) and "no row" in str(misses[0])
    assert (Fit & {"params_id": 3}).fetch1("model_id") is None
    assert len(Fit()) == 3


def test_fix_by_unique_key_and_refusals(schema_by_backend):
    """A declared unique index fixes a reference; a search does not, and other forms raise."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    rows = []

    @schema
    class Unrelated(dj.Lookup):
        definition = """
        u_id : int32
        """
        contents = [(9,)]

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        """

        def make(self, key):
            with pytest.raises(DataJointError, match="has not fixed"):
                self.upstream[Model, {"arch_id": 1}]  # a search, not a declared key
            with pytest.raises(DataJointError, match="not fixed yet"):
                self.upstream[Architecture, {"arch_id": 1}]  # above a made reference not fixed
            with pytest.raises(DataJointError, match="not upstream"):
                self.upstream[Unrelated, {"u_id": 9}]
            with pytest.raises(DataJointError, match="must be a dict"):
                self.upstream[Params, 1]
            with pytest.raises(DataJointError, match="make\\(\\) fills"):
                self.upstream[Fit, key]
            with pytest.raises(UpstreamKeyError):
                self.upstream[Params, {"params_id": 99}]  # a complete key outside what make() may read
            assert len(self.upstream[Params, {"model_id": 99}]) == 0  # not complete: an empty result
            model = self.upstream["Model", {"model_name": "large"}].fetch1()
            rows.append(model)
            assert self.upstream[Architecture, model].fetch1("arch_id") == 2
            self.insert1({**key, "model_id": model["model_id"]})

    _run(Fit, {"params_id": 1})
    assert rows[0]["model_id"] == 2


def test_many_rows_in_the_parts_of_an_upstream_master(schema_by_backend):
    """An upstream master's parts hold many rows for one key: every fetch method reads them all."""
    schema = schema_by_backend

    @schema
    class Recording(dj.Entry):
        definition = """
        recording_id : int32
        """

        class Channel(dj.Part):
            definition = """
            -> master
            channel : int32
            ---
            gain : float64
            """

    Recording.insert([(1,), (2,)])
    Recording.Channel.insert([(1, c, 1.0 + c) for c in range(6)] + [(2, c, 2.0) for c in range(2)])
    seen = {}

    @schema
    class Summary(dj.Compute):
        definition = """
        -> Recording
        ---
        n : int32
        """

        def make(self, key):
            channels = self.upstream[Recording.Channel]
            by_key = self.upstream[Recording.Channel, key]
            seen[key["recording_id"]] = dict(
                n=len(channels),
                gains=sorted(by_key.to_arrays("gain").tolist()),
                dicts=len(by_key.to_dicts()),
                frame=len(by_key.to_pandas()),
                keys=len(by_key.keys()),
                fetched=len(by_key.fetch("gain")),
                big=len(self.upstream[Recording.Channel, {"channel": 3}] & "gain > 2"),
                one=self.upstream[Recording.Channel, {**key, "channel": 1}].fetch1("gain"),
            )
            self.insert1({**key, "n": len(channels)})

    _run(Summary)
    assert seen[1] == dict(n=6, gains=[1.0, 2.0, 3.0, 4.0, 5.0, 6.0], dicts=6, frame=6, keys=6, fetched=6, big=1, one=2.0)
    assert seen[2]["n"] == 2 and seen[2]["big"] == 0 and seen[2]["one"] == 2.0


def test_part_made_reference(schema_by_backend):
    """A part's foreign key to a table outside the group is a made reference of the master's make()."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    seen = []

    @schema
    class Ensemble(dj.Compute):
        definition = """
        -> Params
        """

        class Member(dj.Part):
            definition = """
            -> master
            -> Model
            """

        def make(self, key):
            with pytest.raises(DataJointError, match="made references") as info:
                self.upstream[Architecture, {"arch_id": 1}]
            assert "ensemble__member" in str(info.value).lower()
            self.upstream[Model, {"model_id": 1}]
            self.upstream[Model, {"model_id": 2}]
            seen.append(sorted(self.upstream[Architecture, {}].keys(), key=lambda k: k["arch_id"]))
            seen.append(len(self.upstream[Model.Layer, {}]))
            self.insert1(key)
            self.Member.insert([{**key, "model_id": 1}, {**key, "model_id": 2}])

    _run(Ensemble, {"params_id": 1})
    assert seen == [[{"arch_id": 1}, {"arch_id": 2}], 8]


def test_tripartite_phases(schema_by_backend):
    """Each run of make_fetch fixes its references again; make_compute reads nothing; make_insert may fix more."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    events = []

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        layers : int32
        """

        class Extra(dj.Part):
            definition = """
            -> master
            -> Model
            """

        def make_fetch(self, key):
            params = self.upstream[Params].fetch1()
            try:
                self.upstream[Architecture, {}]
                events.append(("readable", id(self.upstream)))
            except DataJointError:
                events.append(("unfixed", id(self.upstream)))
            model = self.upstream[Model, params].fetch1()
            weights = self.upstream[Model.Layer, model].to_arrays("weights")
            return model["model_id"], self.upstream[Architecture, model].fetch1("layers"), weights.tolist()

        def make_compute(self, key, model_id, layers, weights):
            with pytest.raises(DataJointError, match="make_compute"):
                self.upstream[Params]
            events.append(("compute", None))
            return model_id, layers

        def make_insert(self, key, model_id, layers):
            # still readable: the second make_fetch fixed it
            assert self.upstream[Architecture, {}].fetch1("layers") == layers
            assert len(self.upstream[Model.Layer, {"model_id": model_id}]) > 0
            other = self.upstream[Model, {"model_id": 2}].fetch1("model_id")  # make_insert fixes another one
            events.append(("insert", id(self.upstream)))
            self.insert1({**key, "model_id": model_id, "layers": layers})
            self.Extra.insert1({**key, "model_id": other})

    _run(Fit, {"params_id": 1})
    kinds = [kind for kind, _ in events]
    assert kinds == ["unfixed", "compute", "unfixed", "insert"]
    assert len({uid for kind, uid in events if kind != "compute"}) == 1
    assert (Fit & {"params_id": 1}).fetch1("layers") == 3
    assert (Fit.Extra & {"params_id": 1}).fetch1("model_id") == 2


def test_tripartite_referenced_row_deleted_between_runs(schema_by_backend, db_creds_by_backend):
    """A row fixed in the first make_fetch and deleted before the second makes the second raise: an error job."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    other = _other_session(db_creds_by_backend)
    layer, model = Model.Layer.full_table_name, Model.full_table_name

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        """

        def make_fetch(self, key):
            params = self.upstream[Params].fetch1()
            return (self.upstream[Model, params].fetch1("model_id"),)

        def make_compute(self, key, model_id):
            # another session deletes the model while the job computes outside the transaction
            other.query(f"DELETE FROM {layer} WHERE model_id = %s", args=(model_id,))
            other.query(f"DELETE FROM {model} WHERE model_id = %s", args=(model_id,))
            return (model_id,)

        def make_insert(self, key, model_id):
            self.insert1({**key, "model_id": model_id})

    try:
        Fit.populate({"params_id": 1}, reserve_jobs=True, suppress_errors=True)
    finally:
        other.close()
    assert len(Fit()) == 0
    errors = Fit.jobs.errors.to_dicts()
    assert len(errors) == 1 and "UpstreamKeyError" in errors[0]["error_message"]


# --- a parent row that vanished --------------------------------------------------


def _other_session(db_creds_by_backend):
    """A second connection, standing for another session."""
    return dj.Connection(
        host=db_creds_by_backend["host"],
        user=db_creds_by_backend["user"],
        password=db_creds_by_backend["password"],
    )


@pytest.mark.parametrize("reads_upstream", [True, False])
def test_vanished_parent_skips_the_key(schema_by_backend, db_creds_by_backend, reads_upstream):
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
            if reads_upstream:
                self.upstream[Subject].to_dicts()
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


def test_backslash_key_is_made(schema_by_backend):
    """A key whose value holds a backslash or a quote is made, on both backends."""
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
            self.upstream[Item]  # builds self.upstream for the key
            self.insert1({**key, "n": len(Item())})

    Derived.populate(suppress_errors=False)
    assert sorted(row["name"] for row in Derived.to_dicts()) == sorted(["plain", "back\\slash", "it's"])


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
            self.insert1({**key, "n": len(self.upstream[Topic])})

    Words.populate(suppress_errors=False)
    assert len(Words()) == 2
    assert Words.progress() == (0, 2)


# --- keys and table forms --------------------------------------------------------


def test_complete_key_restricts_by_its_declared_key(schema_by_backend):
    """A fetched row as the key restricts by the declared key only, not by other attributes it shares with X."""
    schema = schema_by_backend
    seen = {}

    @schema
    class Arch(dj.Lookup):
        definition = """
        arch_id : int32
        ---
        label : varchar(16)
        """
        contents = [(1, "conv"), (2, "dense")]

    @schema
    class Model(dj.Lookup):
        definition = """
        model_id : int32
        ---
        -> Arch
        label : varchar(16)    # the same name as Arch.label, another meaning
        """
        contents = [(1, 1, "small")]

    @schema
    class Params(dj.Lookup):
        definition = """
        params_id : int32
        ---
        model_id : int32
        label : varchar(16)
        """
        contents = [(1, 1, "first")]

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        """

        def make(self, key):
            params = self.upstream[Params].fetch1()
            model = self.upstream[Model, params].fetch1()  # params.label differs from model.label
            seen["arch"] = self.upstream[Arch, model].fetch1("label")  # model.label differs from arch.label
            seen["search"] = len(self.upstream[Arch, {"label": "small"}])  # not complete: label restricts
            with pytest.raises(UpstreamKeyError) as info:
                self.upstream[Arch, {"arch_id": 2, "label": "conv"}]  # arch 2 is not readable
            seen["message"] = str(info.value)
            self.insert1({**key, "model_id": model["model_id"]})

    _run(Fit)
    assert seen["arch"] == "conv"
    assert seen["search"] == 0
    assert "'arch_id': 2" in seen["message"] and "label" not in seen["message"]


def test_null_in_a_unique_index_is_not_a_complete_key(schema_by_backend):
    """A unique index admits several NULL rows: a key giving None for it is a search, not a declared key."""
    schema = schema_by_backend
    seen = {}

    @schema
    class Model(dj.Lookup):
        definition = """
        model_id : int32
        ---
        tag = null : varchar(8)
        unique index (tag)
        """
        contents = [(1, None), (2, None), (3, "big")]

    @schema
    class Params(dj.Lookup):
        definition = """
        params_id : int32
        ---
        tag = null : varchar(8)
        unique index (tag)
        """
        contents = [(1, None)]

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        """

        def make(self, key):
            with pytest.raises(DataJointError, match="has not fixed") as info:
                self.upstream[Model, {"tag": None}]
            seen["refusal"] = type(info.value)
            # not a declared key of Params either: an ordinary restriction, which raises no UpstreamKeyError
            seen["params"] = len(self.upstream[Params, {"tag": None}])
            model = self.upstream[Model, {"tag": "big"}].fetch1()
            self.insert1({**key, "model_id": model["model_id"]})

    _run(Fit)
    assert seen["refusal"] is DataJointError
    assert "params" in seen
    assert Fit.fetch1("model_id") == 3


def test_restricted_table_is_refused(schema_by_backend):
    """self.upstream takes a table without restrictions; restricting what it returns is the way to narrow it."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    seen = {}

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        """

        def make(self, key):
            for form in (Params & "params_id > 100", Params().proj(), Params & {"params_id": key["params_id"]}):
                with pytest.raises(DataJointError):
                    self.upstream[form]
            with pytest.raises(DataJointError, match="without restrictions"):
                self.upstream[Params & "params_id > 100", {}]
            seen["narrowed"] = len(self.upstream[Params] & "params_id > 100")
            seen["instance"] = len(self.upstream[Params()])
            model = self.upstream[Model, {"model_id": 1}].fetch1()
            self.insert1({**key, "model_id": model["model_id"]})

    _run(Fit, {"params_id": 1})
    assert seen == {"narrowed": 0, "instance": 1}


def test_stored_upstream_closes(schema_by_backend):
    """A stored reference to self.upstream reads nothing in make_compute or after make() returns."""
    schema = schema_by_backend
    Architecture, Model, Params = _model_tables(schema)
    stash, seen = [], {}

    @schema
    class Fit(dj.Compute):
        definition = """
        -> Params
        ---
        -> Model
        """

        def make_fetch(self, key):
            stash.append(self.upstream)
            return (self.upstream[Params].fetch1("model_id"),)

        def make_compute(self, key, model_id):
            with pytest.raises(DataJointError, match="make_compute") as info:
                stash[0][Params].fetch1()
            seen["compute"] = str(info.value)
            return (model_id,)

        def make_insert(self, key, model_id):
            seen["insert"] = stash[-1][Params].fetch1("model_id")  # readable again
            self.insert1({**key, "model_id": model_id})

    _run(Fit, {"params_id": 1})
    assert seen["insert"] == 1 and "make_compute" in seen["compute"]
    with pytest.raises(DataJointError, match="has ended"):
        stash[0][Params]
