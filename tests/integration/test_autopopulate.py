import platform
import time
import pytest

import datajoint as dj
from datajoint import DataJointError


def test_populate(clean_autopopulate, trial, subject, experiment, ephys, channel):
    # test simple populate
    assert subject, "root tables are empty"
    assert not experiment, "table already filled?"
    experiment.populate()
    assert len(experiment) == len(subject) * experiment.fake_experiments_per_subject

    # test restricted populate
    assert not trial, "table already filled?"
    restriction = subject.proj(animal="subject_id").keys()[0]
    d = trial.connection.dependencies
    d.load()
    trial.populate(restriction)
    assert trial, "table was not populated"
    key_source = trial.key_source
    assert len(key_source & trial) == len(key_source & restriction)
    assert len(key_source - trial) == len(key_source - restriction)

    # test subtable populate
    assert not ephys
    assert not channel
    ephys.populate()
    assert ephys
    assert channel


def test_populate_with_success_count(clean_autopopulate, subject, experiment, trial):
    # test simple populate
    assert subject, "root tables are empty"
    assert not experiment, "table already filled?"
    ret = experiment.populate()
    success_count = ret["success_count"]
    assert len(experiment.key_source & experiment) == success_count

    # test restricted populate
    assert not trial, "table already filled?"
    restriction = subject.proj(animal="subject_id").keys()[0]
    d = trial.connection.dependencies
    d.load()
    ret = trial.populate(restriction, suppress_errors=True)
    success_count = ret["success_count"]
    assert len(trial.key_source & trial) == success_count


def test_populate_max_calls(clean_autopopulate, subject, experiment, trial):
    # test populate with max_calls limit
    assert subject, "root tables are empty"
    assert not experiment, "table already filled?"
    n = 3
    total_keys = len(experiment.key_source)
    assert total_keys > n
    ret = experiment.populate(max_calls=n)
    assert n == ret["success_count"]


def test_populate_exclude_error_and_ignore_jobs(clean_autopopulate, subject, experiment):
    # test that error and ignore jobs are excluded from populate
    assert subject, "root tables are empty"
    assert not experiment, "table already filled?"

    # Refresh jobs to create pending entries
    # Use delay=-1 to ensure jobs are immediately schedulable (avoids race condition with CURRENT_TIMESTAMP(3))
    experiment.jobs.refresh(delay=-1)

    keys = experiment.jobs.pending.keys(limit=2)
    for idx, key in enumerate(keys):
        if idx == 0:
            experiment.jobs.ignore(key)
        else:
            # Create an error job by first reserving then setting error
            experiment.jobs.reserve(key)
            experiment.jobs.error(key, "test error")

    # Populate should skip error and ignore jobs
    experiment.populate(reserve_jobs=True, refresh=False)
    assert len(experiment.key_source & experiment) == len(experiment.key_source) - 2


def test_allow_direct_insert(clean_autopopulate, subject, experiment):
    assert subject, "root tables are empty"
    key = subject.keys(limit=1)[0]
    key["experiment_id"] = 1000
    key["experiment_date"] = "2018-10-30"
    experiment.insert1(key, allow_direct_insert=True)


@pytest.mark.skipif(
    platform.system() == "Darwin",
    reason="multiprocessing with spawn method (macOS default) cannot pickle thread locks",
)
@pytest.mark.parametrize("processes", [None, 2])
def test_multi_processing(clean_autopopulate, subject, experiment, processes):
    assert subject, "root tables are empty"
    assert not experiment, "table already filled?"
    experiment.populate(processes=processes)
    assert len(experiment) == len(subject) * experiment.fake_experiments_per_subject


def test_allow_insert(clean_autopopulate, subject, experiment):
    assert subject, "root tables are empty"
    key = subject.keys()[0]
    key["experiment_id"] = 1001
    key["experiment_date"] = "2018-10-30"
    with pytest.raises(DataJointError):
        experiment.insert1(key)


def test_populate_pending_keys_with_secondary_attrs(clean_autopopulate, subject, experiment):
    """Test that populate correctly computes pending keys as the complement key_source - self.

    Verifies that partial populate + the complement gives correct pending counts.
    Note: Experiment.make() inserts fake_experiments_per_subject rows per key.
    """
    assert subject, "root tables are empty"
    assert not experiment, "table already filled?"

    total_keys = len(experiment.key_source)
    assert total_keys > 0

    # Partially populate (2 keys from key_source)
    experiment.populate(max_calls=2)
    assert len(experiment) == 2 * experiment.fake_experiments_per_subject

    # key_source - target must return only unpopulated keys
    pending = experiment.key_source - experiment
    assert len(pending) == total_keys - 2, f"{len(pending)} pending keys, expected {total_keys - 2}."

    # Verify progress() reports correct counts
    remaining, total = experiment.progress()
    assert total == total_keys
    assert remaining == total_keys - 2

    # Populate the rest and verify that no keys are pending
    experiment.populate()
    pending_after = experiment.key_source - experiment
    assert len(pending_after) == 0, f"{len(pending_after)} pending keys after full populate, expected 0."


def test_populate_pending_keys_overlapping_attrs(prefix, connection_test):
    """Regression test: key_source - self with overlapping secondary attribute names.

    This reproduces the bug where `key_source - self` returns ALL keys instead
    of just unpopulated ones. The condition is:

    1. key_source returns secondary attributes (e.g., num_samples, quality)
    2. The target table has secondary attributes with the SAME NAMES
    3. The VALUES differ between source and target after populate

    Without .proj() on the target, SQL matches on ALL common column names
    (including secondary attrs), so different values mean no match, and all
    keys appear "pending" even after populate.

    Real-world example: LightningPoseOutput (key_source) has num_frames,
    quality, processing_datetime as secondary attrs. InitialContainer (target)
    also has those same-named columns with different values.
    """
    test_schema = dj.Schema(f"{prefix}_pending_overlap", connection=connection_test)

    @test_schema
    class Sensor(dj.Lookup):
        definition = """
        sensor_id : int32
        ---
        num_samples : int32
        quality : decimal(4,2)
        """
        contents = [
            (1, 100, 0.95),
            (2, 200, 0.87),
            (3, 150, 0.92),
            (4, 175, 0.89),
        ]

    @test_schema
    class ProcessedSensor(dj.Computed):
        definition = """
        -> Sensor
        ---
        num_samples : int32       # same name as Sensor's secondary attr
        quality : decimal(4,2)    # same name as Sensor's secondary attr
        result : decimal(8,2)
        """

        @property
        def key_source(self):  # not a key_scope: only an override can have secondary attributes
            return Sensor()  # returns sensor_id + num_samples + quality

        def make(self, key):
            # Fetch source data (key only contains PK after projection)
            source = (Sensor() & key).fetch1()
            # Values intentionally differ from source — this is what triggers
            # the bug: the anti-restriction tries to match on num_samples and quality
            # too, and since values differ, no match is found.
            self.insert1(
                dict(
                    sensor_id=key["sensor_id"],
                    num_samples=source["num_samples"] * 2,
                    quality=float(source["quality"]) + 0.05,
                    result=float(source["num_samples"]) * float(source["quality"]),
                )
            )

    try:
        # Partially populate (2 out of 4)
        with pytest.warns(DeprecationWarning, match="ProcessedSensor overrides `key_source`"):
            ProcessedSensor().populate(max_calls=2)
        assert len(ProcessedSensor()) == 2

        total_keys = len(ProcessedSensor().key_source)
        assert total_keys == 4

        # The critical test: populate() must correctly identify remaining keys.
        # Before the fix, populate() used `key_source - self` which matched on
        # num_samples and quality too, returning all 4 keys as "pending".
        ProcessedSensor().populate()
        assert len(ProcessedSensor()) == 4, (
            f"After full populate, expected 4 entries but got {len(ProcessedSensor())}. "
            f"populate() likely re-processed already-completed keys."
        )

        # Verify progress reports 0 remaining
        remaining, total = ProcessedSensor().progress()
        assert remaining == 0, f"Expected 0 remaining, got {remaining}"
        assert total == 4

        # Verify the anti-restriction by .proj() is correct
        pending = ProcessedSensor().key_source - ProcessedSensor().proj()
        assert len(pending) == 0
    finally:
        test_schema.drop(prompt=False)


@pytest.fixture
def progress_schema(connection_by_backend, db_creds_by_backend):
    """A fresh schema on each backend for the progress() tests."""
    backend = db_creds_by_backend["backend"]
    schema_name = f"djtest_progress_{backend}_{str(int(time.time() * 1000))[-8:]}"
    schema = dj.Schema(schema_name, connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


def test_progress_composite_key_with_separator(progress_schema):
    """progress() counts composite keys that differ only in where a '|' falls (#1769)."""

    @progress_schema
    class Pair(dj.Entry):
        definition = """
        left_part : varchar(16)
        right_part : varchar(16)
        """

    @progress_schema
    class PairResult(dj.Compute):
        definition = """
        -> Pair
        ---
        joined : varchar(40)
        """

        def make(self, key):
            self.insert1(dict(key, joined=key["left_part"] + "+" + key["right_part"]))

    # Joined with a '|' separator, the first two keys and the last two keys look alike.
    Pair.insert(
        [
            dict(left_part="a|b", right_part="c"),
            dict(left_part="a", right_part="b|c"),
            dict(left_part="x", right_part="|"),
            dict(left_part="x|", right_part=""),
            dict(left_part="y", right_part="z"),
        ]
    )
    a_keys = [dict(left_part="a|b"), dict(left_part="a")]  # OR-list restriction
    assert PairResult().progress() == (5, 5)
    assert PairResult().progress(dict(left_part="a")) == (1, 1)
    assert PairResult().progress(a_keys) == (2, 2)

    PairResult().populate(dict(left_part="a|b"))
    assert PairResult().progress() == (4, 5)
    assert PairResult().progress(a_keys) == (1, 2)

    PairResult().populate()
    assert PairResult().progress() == (0, 5)
    assert PairResult().progress(dict(left_part="x")) == (0, 1)


def test_progress_single_attribute_key(progress_schema):
    """progress() counts a single-attribute key exactly, with and without restrictions."""

    @progress_schema
    class Item(dj.Entry):
        definition = """
        item : varchar(16)
        """

    @progress_schema
    class ItemResult(dj.Compute):
        definition = """
        -> Item
        ---
        size : int32
        """

        def make(self, key):
            self.insert1(dict(key, size=len(key["item"])))

    Item.insert([dict(item=name) for name in ("a|b", "a", "b", "c")])
    assert ItemResult().progress() == (4, 4)

    ItemResult().populate([dict(item="a"), dict(item="b")])
    assert ItemResult().progress() == (2, 4)
    assert ItemResult().progress(dict(item="a")) == (0, 1)
    assert ItemResult().progress(dict(item="c")) == (1, 1)

    ItemResult().populate()
    assert ItemResult().progress() == (0, 4)


def test_load_dependencies(prefix, connection_test):
    schema = dj.Schema(f"{prefix}_load_dependencies_populate", connection=connection_test)

    @schema
    class ImageSource(dj.Lookup):
        definition = """
        image_source_id: int
        """
        contents = [(0,)]

    @schema
    class Image(dj.Imported):
        definition = """
        -> ImageSource
        ---
        image_data: <blob>
        """

        def make(self, key):
            self.insert1(dict(key, image_data=dict()))

    Image.populate()

    @schema
    class Crop(dj.Computed):
        definition = """
        -> Image
        ---
        crop_image: <blob>
        """

        def make(self, key):
            self.insert1(dict(key, crop_image=dict()))

    Crop.populate()


def test_make_kwargs_regular(prefix, connection_test):
    """Test that make_kwargs are passed to regular make method."""
    schema = dj.Schema(f"{prefix}_make_kwargs_regular", connection=connection_test)

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id: int
        """
        contents = [(1,), (2,)]

    @schema
    class Computed(dj.Computed):
        definition = """
        -> Source
        ---
        multiplier: int
        result: int
        """

        def make(self, key, multiplier=1):
            self.insert1(dict(key, multiplier=multiplier, result=key["source_id"] * multiplier))

    # Test without make_kwargs
    Computed.populate(Source & "source_id = 1")
    assert (Computed & "source_id = 1").fetch1("result") == 1

    # Test with make_kwargs
    Computed.populate(Source & "source_id = 2", make_kwargs={"multiplier": 10})
    assert (Computed & "source_id = 2").fetch1("multiplier") == 10
    assert (Computed & "source_id = 2").fetch1("result") == 20


def test_make_kwargs_tripartite(prefix, connection_test):
    """Test that make_kwargs are passed to make_fetch in tripartite pattern (issue #1350)."""
    schema = dj.Schema(f"{prefix}_make_kwargs_tripartite", connection=connection_test)

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id: int
        ---
        value: int
        """
        contents = [(1, 100), (2, 200)]

    @schema
    class TripartiteComputed(dj.Computed):
        definition = """
        -> Source
        ---
        scale: int
        result: int
        """

        def make_fetch(self, key, scale=1):
            """Fetch data with optional scale parameter."""
            value = (Source & key).fetch1("value")
            return (value, scale)

        def make_compute(self, key, value, scale):
            """Compute result using fetched value and scale."""
            return (value * scale, scale)

        def make_insert(self, key, result, scale):
            """Insert computed result."""
            self.insert1(dict(key, scale=scale, result=result))

    # Test without make_kwargs (scale defaults to 1)
    TripartiteComputed.populate(Source & "source_id = 1")
    row = (TripartiteComputed & "source_id = 1").fetch1()
    assert row["scale"] == 1
    assert row["result"] == 100  # 100 * 1

    # Test with make_kwargs (scale = 5)
    TripartiteComputed.populate(Source & "source_id = 2", make_kwargs={"scale": 5})
    row = (TripartiteComputed & "source_id = 2").fetch1()
    assert row["scale"] == 5
    assert row["result"] == 1000  # 200 * 5


# =========================================================================
# #1424: self.upstream pre-restricted ancestor access in make()
# =========================================================================


def test_upstream_provides_pre_restricted_ancestor(prefix, connection_test):
    """make() can read self.upstream[Ancestor] and get pre-restricted data."""
    schema = dj.Schema(f"{prefix}_upstream_basic", connection=connection_test)

    @schema
    class Subject(dj.Lookup):
        definition = """
        subject_id : int32
        ---
        name : varchar(64)
        """
        contents = [(1, "alice"), (2, "bob")]

    @schema
    class Greeting(dj.Computed):
        definition = """
        -> Subject
        ---
        greeting : varchar(128)
        """

        def make(self, key):
            # Upstream read: self.upstream pre-restricted to current key
            name = self.upstream[Subject].fetch1("name")
            self.insert1({**key, "greeting": f"Hello, {name}!"})

    Greeting.populate()
    assert (Greeting & {"subject_id": 1}).fetch1("greeting") == "Hello, alice!"
    assert (Greeting & {"subject_id": 2}).fetch1("greeting") == "Hello, bob!"


def test_upstream_rejects_non_ancestor(prefix, connection_test):
    """self.upstream[T] for a non-ancestor table raises inside make()."""
    schema = dj.Schema(f"{prefix}_upstream_non_ancestor", connection=connection_test)

    @schema
    class Subject(dj.Lookup):
        definition = """
        subject_id : int32
        """
        contents = [(1,)]

    @schema
    class Unrelated(dj.Lookup):
        definition = """
        u_id : int32
        """
        contents = [(99,)]

    captured_errors: list[Exception] = []

    @schema
    class Bad(dj.Computed):
        definition = """
        -> Subject
        ---
        ok : tinyint
        """

        def make(self, key):
            # class-form lookup (Diagram.__getitem__ class branch)
            try:
                self.upstream[Unrelated]
            except DataJointError as exc:
                captured_errors.append(("class", exc))
            # string-form lookup (the separate FreeTable/string branch)
            try:
                self.upstream[Unrelated.full_table_name]
            except DataJointError as exc:
                captured_errors.append(("string", exc))
            # Insert anyway so populate doesn't fail
            self.insert1({**key, "ok": 1})

    Bad.populate()
    # Both the class-form and string-form lookups must reject the non-ancestor.
    forms = {form for form, _ in captured_errors}
    assert forms == {"class", "string"}, f"expected both branches to raise, got {forms}"
    class_err = next(exc for form, exc in captured_errors if form == "class")
    assert "not in this trace" in str(class_err).lower()


def test_upstream_unset_outside_make(prefix, connection_test):
    """Accessing self.upstream outside of make() raises a clear error."""
    schema = dj.Schema(f"{prefix}_upstream_outside_make", connection=connection_test)

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    @schema
    class Derived(dj.Computed):
        definition = """
        -> Source
        ---
        val : int32
        """

        def make(self, key):
            self.insert1({**key, "val": 0})

    with pytest.raises(DataJointError, match="only available inside make"):
        Derived().upstream


def test_upstream_cleared_after_make(prefix, connection_test):
    """After make() completes, the SAME instance that ran make() has its
    self.upstream cleared. Capturing the populate instance is what gives this
    test teeth: it would FAIL if the `finally: self._upstream = None` line were
    removed (a fresh-instance probe would pass regardless)."""
    schema = dj.Schema(f"{prefix}_upstream_cleared", connection=connection_test)

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    captured = []

    @schema
    class Derived(dj.Computed):
        definition = """
        -> Source
        ---
        val : int32
        """

        def make(self, key):
            captured.append(self)  # the actual populate instance
            # Lazy: the trace is NOT built here because this make() never reads
            # self.upstream — but we ARE inside make() (the key is recorded).
            assert self._upstream is None
            assert self._upstream_key is not None
            self.insert1({**key, "val": 0})

    Derived.populate()
    assert captured, "make() did not run"
    inst = captured[0]
    # The finally block must have cleared the make() key on this very instance —
    # that is what makes self.upstream raise afterward.
    assert inst._upstream_key is None
    with pytest.raises(DataJointError, match="only available inside make"):
        inst.upstream


def test_upstream_cleared_after_make_raises(prefix, connection_test):
    """The reset lives in `finally` specifically so it survives an exception in
    make(). Force make() to raise and assert the populate instance's
    self.upstream is still cleared."""
    schema = dj.Schema(f"{prefix}_upstream_exc", connection=connection_test)

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        """
        contents = [(1,)]

    captured = []

    @schema
    class Boom(dj.Computed):
        definition = """
        -> Source
        ---
        val : int32
        """

        def make(self, key):
            captured.append(self)
            assert self._upstream_key is not None  # inside make()
            raise RuntimeError("make failed on purpose")

    with pytest.raises(RuntimeError, match="make failed on purpose"):
        Boom.populate(suppress_errors=False)
    assert captured, "make() did not run"
    inst = captured[0]
    # Cleared by the finally block even though make() raised.
    assert inst._upstream_key is None
    with pytest.raises(DataJointError, match="only available inside make"):
        inst.upstream


def test_upstream_seen_across_tripartite_make(prefix, connection_test):
    """The tripartite make() sees the SAME self.upstream object across all three
    phases (fetch / compute / insert) for a given key — constructed once,
    shared. Asserted via object identity, not just a correct result."""
    schema = dj.Schema(f"{prefix}_upstream_tripartite", connection=connection_test)

    @schema
    class Source(dj.Lookup):
        definition = """
        source_id : int32
        ---
        value : int32
        """
        contents = [(1, 100), (2, 200)]

    seen = []  # (source_id, phase, id(self.upstream))

    @schema
    class TriComputed(dj.Computed):
        definition = """
        -> Source
        ---
        result : int32
        """

        def make_fetch(self, key):
            seen.append((key["source_id"], "fetch", id(self.upstream)))
            return (self.upstream[Source].fetch1("value"),)

        def make_compute(self, key, value):
            seen.append((key["source_id"], "compute", id(self.upstream)))
            return (value * 2,)

        def make_insert(self, key, doubled):
            seen.append((key["source_id"], "insert", id(self.upstream)))
            self.insert1({**key, "result": doubled})

    TriComputed.populate()
    assert (TriComputed & {"source_id": 1}).fetch1("result") == 200
    assert (TriComputed & {"source_id": 2}).fetch1("result") == 400

    # Every phase that ran for a given key must have observed one and the same
    # self.upstream object (not None, not rebuilt per phase).
    ids_by_key = {}
    for sid, _phase, uid in seen:
        ids_by_key.setdefault(sid, set()).add(uid)
    assert ids_by_key, "tripartite make did not run"
    for sid, ids in ids_by_key.items():
        assert len(ids) == 1, f"source_id={sid}: self.upstream differed across phases: {ids}"


def test_populate_reserve_jobs_respects_restrictions(clean_autopopulate, subject, experiment):
    """Regression test for #1413: populate() with reserve_jobs=True must honour restrictions.

    Previously _populate_distributed() refreshed the job queue with the
    restriction but then fetched *all* pending jobs, ignoring the restriction
    and processing every pending key.
    """
    assert subject, "subject table is empty"
    assert not experiment, "experiment table already has rows"

    # Clear any stale jobs from previous tests (success/error entries would
    # prevent refresh() from re-adding them as pending).
    experiment.jobs.delete_quick()

    # Refresh the full job queue (no restriction) so that all subjects have
    # pending jobs — this simulates the real-world scenario where workers share
    # a single job queue but each worker restricts to its own subset.
    experiment.jobs.refresh(delay=-1)
    total_pending = len(experiment.jobs.pending)
    assert total_pending > 0, "job refresh produced no pending entries"

    # Pick one subject to use as the restriction.
    first_subject_id = subject.keys(order_by="subject_id ASC", limit=1)[0]["subject_id"]
    restriction = {"subject_id": first_subject_id}

    # Populate only for the restricted subject.  refresh=False so we use the
    # existing queue populated above.  The bug was that this call would process
    # ALL pending jobs instead of only those matching the restriction.
    experiment.populate(restriction, reserve_jobs=True, refresh=False)

    # Only rows for the restricted subject should exist.
    assert len(experiment) > 0, "no rows were populated"
    assert len(experiment - restriction) == 0, (
        "populate(reserve_jobs=True) processed keys outside the restriction "
        f"({len(experiment - restriction)} extra rows found)"
    )

    # Rows for all other subjects must still be absent.
    other_subjects = subject - restriction
    if other_subjects:
        assert len(experiment & other_subjects.proj()) == 0, "rows for unrestricted subjects were incorrectly populated"
