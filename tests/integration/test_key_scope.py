"""
``key_scope`` narrows the default key source of an auto-populated table (#1523, #1769).

The key source is ``default_key_source & key_scope``. Overriding ``key_source`` still
works, with a ``DeprecationWarning`` given once per class.
"""

import time
import warnings

import pytest

import datajoint as dj

HINT = "such as key_scope = Session & \"quality = 'good'\""
RENAME_HINT = "if the foreign key renames an attribute, rename it in the scope too, with .proj(new='old')"


@pytest.fixture
def schema(connection_by_backend, db_creds_by_backend):
    """A fresh schema on each backend."""
    backend = db_creds_by_backend["backend"]
    schema = dj.Schema(
        f"djtest_keyscope_{backend}_{str(int(time.time() * 1000))[-8:]}",
        connection=connection_by_backend,
    )
    yield schema
    schema.drop(prompt=False)


@pytest.fixture
def parents(schema):
    """Sessions 0-3, of which 0 and 2 are good, crossed with methods 0-1. Sessions 0 and 1 are reviewed."""

    @schema
    class Session(dj.Manual):
        definition = """
        session_id : int32
        ---
        quality : varchar(8)
        """

    @schema
    class Method(dj.Manual):
        definition = """
        method_id : int32
        """

    @schema
    class Review(dj.Manual):
        definition = """
        -> Session
        """

    Session.insert([(0, "good"), (1, "bad"), (2, "good"), (3, "bad")])
    Method.insert([(0,), (1,)])
    Review.insert([(0,), (1,)])
    return Session, Method, Review


def declare(schema, parents, **attributes):
    """Declare ``Result``, keyed by session and method, with the given class attributes."""
    Session, Method, _ = parents

    def make(self, key):
        self.insert1(dict(key, x=1))

    definition = """
    -> Session
    -> Method
    ---
    x : int32
    """
    cls = type("Result", (dj.Computed,), dict(definition=definition, make=make, **attributes))
    return schema(cls, context=dict(Session=Session, Method=Method))


def sessions(query):
    """The distinct session_ids in a query."""
    return set(query.to_arrays("session_id").tolist())


SCOPES = {
    "string": (lambda S, M, R: "session_id > 1", {2, 3}),
    "mapping": (lambda S, M, R: {"session_id": 1}, {1}),
    "table class": (lambda S, M, R: R, {0, 1}),
    "query": (lambda S, M, R: S & "quality = 'good'", {0, 2}),
    "not string": (lambda S, M, R: dj.Not("session_id > 1"), {0, 1}),
    "not mapping": (lambda S, M, R: dj.Not({"session_id": 1}), {0, 2, 3}),
    "not table class": (lambda S, M, R: dj.Not(R), {2, 3}),
    "not query": (lambda S, M, R: dj.Not(S & "quality = 'good'"), {1, 3}),
    "and": (lambda S, M, R: dj.AndList([R, S & "quality = 'good'", "session_id < 3"]), {0}),
    "not and": (lambda S, M, R: dj.Not(dj.AndList([R, {"session_id": 0}])), {1, 2, 3}),
    "dict values": (lambda S, M, R: {1: {"session_id": 0}, 2: {"session_id": 3}}.values(), {0, 3}),
    "list": (lambda S, M, R: [{"session_id": 0}, {"session_id": 3}], {0, 3}),
    "none": (lambda S, M, R: None, {0, 1, 2, 3}),
}


@pytest.mark.parametrize("as_property", [False, True], ids=["attribute", "property"])
@pytest.mark.parametrize("name", SCOPES)
def test_scope_restricts_the_default_key_source(schema, parents, name, as_property):
    """Every form of scope selects the same keys on each backend and keeps the heading."""
    scope, expected = SCOPES[name]
    key_scope = property(lambda self: scope(*parents)) if as_property else scope(*parents)
    Result = declare(schema, parents, key_scope=key_scope)

    source = Result.key_source
    assert source.heading.names == source.primary_key == Result()._default_key_source().primary_key
    assert set(source.primary_key) == {"session_id", "method_id"}
    assert sessions(source) == expected
    n = 2 * len(expected)  # two methods
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        assert Result.progress() == (n, n)
        assert Result.populate() == {"success_count": n, "error_list": []}
        assert Result.progress() == (0, n)
    assert sessions(Result) == expected


def rows(query):
    """The rows of a query, without their order."""
    return {frozenset(row.items()) for row in query.to_dicts()}


def assert_as_direct(source, direct, *tables):
    """Both queries give the same rows, and read each table as often, with no subquery in a condition."""
    assert rows(source) == rows(direct)
    sql, direct_sql = source.make_sql(), direct.make_sql()
    assert " in (" not in sql.lower()
    for table in tables:
        assert sql.count(table.full_table_name) == direct_sql.count(table.full_table_name) == 1


PUSHED = {
    # scope, and the most direct query for the same keys
    "query": (lambda S, M, R: S & "quality = 'good'", lambda S, M, R: (S & "quality = 'good'").proj() * M.proj()),
    "difference": (lambda S, M, R: S - R, lambda S, M, R: (S - R).proj() * M.proj()),
    "second parent": (lambda S, M, R: M & "method_id = 1", lambda S, M, R: S.proj() * (M & "method_id = 1").proj()),
    "both parents": (
        lambda S, M, R: dj.AndList([S & "quality = 'good'", M & "method_id = 1"]),
        lambda S, M, R: (S & "quality = 'good'").proj() * (M & "method_id = 1").proj(),
    ),
    "parent and key": (
        lambda S, M, R: dj.AndList([S & "quality = 'good'", "method_id = 1"]),
        lambda S, M, R: (S & "quality = 'good'").proj() * M.proj() & "method_id = 1",
    ),
    "table class": (lambda S, M, R: S, lambda S, M, R: S.proj() * M.proj()),
    "join": (
        lambda S, M, R: (S & "quality = 'good'") * (M & "method_id = 1"),
        lambda S, M, R: (S & "quality = 'good'").proj() * (M & "method_id = 1").proj(),
    ),
    "join in another order": (
        lambda S, M, R: (M & "method_id = 1") * (S & "quality = 'good'"),
        lambda S, M, R: (S & "quality = 'good'").proj() * (M & "method_id = 1").proj(),
    ),
    "restricted join": (
        lambda S, M, R: (S * M) & "quality = 'good' OR method_id = 1",
        lambda S, M, R: ((S * M) & "quality = 'good' OR method_id = 1").proj(),
    ),
    "computed attribute": (
        lambda S, M, R: S.proj(good="quality = 'good'") & "good",
        lambda S, M, R: (S & "quality = 'good'").proj() * M.proj(),
    ),
}


@pytest.mark.parametrize("name", PUSHED)
def test_scope_on_a_parent_is_as_direct_as_an_override(schema, parents, name):
    """The SQL is that of restricting the parent before the join: no subquery on the parent."""
    scope, direct = PUSHED[name]
    Result = declare(schema, parents, key_scope=scope(*parents))
    source = Result().key_source
    assert_as_direct(source, direct(*parents), *parents[:2])
    general = Result()._default_key_source() & scope(*parents)
    assert rows(source) == rows(general)
    assert source.primary_key == source.heading.names == general.primary_key


def test_scope_that_joins_several_parents(schema):
    """A join of some of the parents, which share a key attribute and are partly renamed, takes their place."""

    @schema
    class Subject(dj.Manual):
        definition = """
        subject : int32
        """

    @schema
    class Session(dj.Manual):
        definition = """
        -> Subject
        session : int32
        ---
        good : bool
        """

    @schema
    class Probe(dj.Manual):
        definition = """
        -> Subject
        probe : int32
        ---
        depth : int32
        """

    @schema
    class Method(dj.Manual):
        definition = """
        method : int32
        ---
        fast : bool
        """

    @schema
    class Fit(dj.Computed):
        definition = """
        -> Session
        -> Probe
        -> Method.proj(sorter="method")
        -> Method
        """

    Subject.insert([(i,) for i in range(3)])
    Session.insert((i, j, j != 1) for i in range(3) for j in range(3))
    Probe.insert((i, j, 10 * i + j) for i in range(3) for j in range(2))
    Method.insert([(0, True), (1, False), (2, True)])
    session, probe = Session & "good", Probe & "depth > 0"
    method, sorter = Method & "fast", (Method & "method > 0").proj(sorter="method")
    tables = {Session: 1, Probe: 1, Method: 2}
    for scope, count in (
        (session * probe, 10 * 9),
        (probe * session * method.proj(), 10 * 3 * 2),
        ((session.proj() * sorter) * (probe * method.proj()), 10 * 2 * 2),
        (dj.AndList([session * method.proj(), probe * sorter]), 10 * 2 * 2),
        (dj.AndList([session * probe, session * method.proj(), "sorter = 0"]), 10 * 2),
    ):
        Fit.key_scope = scope
        source, general = Fit().key_source, Fit()._default_key_source() & scope
        assert len(source) == count
        assert rows(source) == rows(general)
        assert source.primary_key == source.heading.names == general.primary_key
        if not isinstance(scope, dj.AndList) or len(scope) == 2:
            assert " in (" not in source.make_sql().lower()
            assert {table: source.make_sql().count(table.full_table_name) for table in tables} == tables


def test_scope_on_a_renamed_parent(schema, parents):
    """One of two references to a parent, renamed in the scope as in the foreign key."""
    Session, _, _ = parents

    @schema
    class Pair(dj.Computed):
        definition = """
        -> Session.proj(first_id="session_id")
        -> Session.proj(second_id="session_id")
        """

        key_scope = (Session & "quality = 'good'").proj(second_id="session_id")

    source = Pair().key_source
    direct = Session.proj(first_id="session_id") * (Session & "quality = 'good'").proj(second_id="session_id")
    assert " in (" not in source.make_sql().lower()
    assert source.make_sql().count(Session.full_table_name) == direct.make_sql().count(Session.full_table_name) == 2
    assert rows(source) == rows(direct)
    assert {(row["first_id"], row["second_id"]) for row in source.to_dicts()} == {(i, j) for i in range(4) for j in (0, 2)}


def test_scope_that_shares_another_key_attribute(schema, parents):
    """A session that names its own method is matched on the method too, as in any restriction."""
    _, Method, _ = parents

    @schema
    class Recording(dj.Manual):
        definition = """
        recording_id : int32
        ---
        -> Method
        quality : varchar(8)
        """

    @schema
    class Score(dj.Computed):
        definition = """
        -> Recording
        -> Method
        """

        key_scope = Recording & "quality = 'good'"

    Recording.insert([(0, 1, "good"), (1, 0, "bad"), (2, 0, "good")])
    keys = {(row["recording_id"], row["method_id"]) for row in Score().key_source.to_dicts()}
    assert keys == {(0, 1), (2, 0)}


@pytest.mark.parametrize(
    "scope",
    [
        lambda S, M, R: S & dj.Top(2, "session_id"),
        lambda S, M, R: S.aggr(R, n="count(*)") & "n > 0 AND session_id < 2",
        lambda S, M, R: (S * R) & "quality = 'good'",
        lambda S, M, R: (S & "session_id = 0").proj() + (S & "session_id = 3").proj(),
        lambda S, M, R: dj.U("session_id") & (S & "quality = 'good'"),
        lambda S, M, R: S.proj(q="quality") & "q = 'bad'",
        lambda S, M, R: (S & dj.Top(2, "session_id")) * M,
        lambda S, M, R: (S * M * R) & "method_id = 1",
    ],
    ids=["top", "aggregation", "join", "union", "universal", "computed", "join of a top", "join of another table"],
)
def test_other_query_scopes_match_a_plain_restriction(schema, parents, scope):
    """Whatever form the scope takes, the keys are those of ``default_key_source & scope``."""
    Result = declare(schema, parents, key_scope=scope(*parents))
    general = Result()._default_key_source() & scope(*parents)
    assert 0 < len(general) < 8
    assert rows(Result().key_source) == rows(general)


def test_top_as_a_scope(schema, parents):
    """A bare ``dj.Top`` limits the keys; it cannot be one of several conditions."""
    Result = declare(schema, parents, key_scope=dj.Top(3, "KEY DESC"))
    general = Result()._default_key_source() & dj.Top(3, "KEY DESC")
    assert rows(Result().key_source) == rows(general)
    assert len(rows(general)) == 3
    assert Result.progress() == (3, 3)


def test_scope_keeps_the_order_of_the_key(schema):
    """A scope with the parent's key in another order does not reorder the key."""

    @schema
    class Session(dj.Manual):
        definition = """
        animal : int32
        session_id : int32
        """

    @schema
    class Analysis(dj.Computed):
        definition = """
        -> Session
        """

        key_scope = dj.U("session_id", "animal") & (Session & "animal = 0")

    Session.insert([(0, 1), (1, 1)])
    assert Analysis().key_source.primary_key == ["animal", "session_id"]
    assert Analysis().key_source.to_dicts() == [dict(animal=0, session_id=1)]


def test_scope_on_a_hidden_attribute(schema, parents, monkeypatch):
    """A condition on a parent's hidden attribute works when another parent has the same one."""
    Session, Method, _ = parents
    monkeypatch.setattr(schema.connection._config.jobs, "add_job_metadata", True)

    def make(self, key):
        self.insert1(key)

    @schema
    class Filtered(dj.Computed):
        definition = "-> Session"

    @schema
    class Design(dj.Computed):
        definition = "-> Method"

    Filtered.make = Design.make = make
    Filtered.populate()
    Design.populate()

    @schema
    class Fit(dj.Computed):
        definition = """
        -> Filtered
        -> Design
        """

        key_scope = Filtered & "_job_start_time > '2020-01-01'" & "session_id < 3"

    assert Fit.progress() == (6, 6)
    assert Fit.jobs.refresh()["added"] == 6


def test_scope_reads_its_own_parent(schema, db_creds_by_backend):
    """A condition reads the column of the table that it restricts, not the other parent's."""
    if db_creds_by_backend["backend"] != "mysql":
        pytest.skip("only MySQL compares names without regard to case by default")

    @schema
    class Animal(dj.Manual):
        definition = """
        name : varchar(8)
        """

    @schema
    class Weight(dj.Manual):
        definition = """
        -> Animal
        """

    @schema
    class Diet(dj.Manual):
        definition = """
        -> Animal
        """

    @schema
    class Growth(dj.Computed):
        definition = """
        -> Weight
        -> Diet
        """

    Animal.insert1(["Ann"])
    Weight.insert1(["Ann"])
    Diet.insert1(["ANN"])
    for name, count in (("ANN", 1), ("Ann", 0)):
        Growth.key_scope = Diet & f"BINARY name = '{name}'"
        assert len(Growth().key_source) == count


@pytest.mark.parametrize("both_parents", [True, False])
def test_scope_is_not_modified(schema, parents, both_parents):
    """Restricting the key source leaves the scope as it was declared."""
    Session, _, _ = parents
    scope = (Session & "quality = 'good'").proj()
    if both_parents:
        Result = declare(schema, parents, key_scope=scope)
    else:

        @schema
        class Result(dj.Computed):
            definition = """
            -> Session
            """

            key_scope = scope

    sql, attributes = scope.make_sql(), set(scope.restriction_attributes)
    Result.progress("session_id > 0")
    Result.jobs.refresh("session_id > 0")
    assert (scope.make_sql(), scope.restriction_attributes) == (sql, attributes)


@pytest.mark.parametrize(
    "scope", [lambda S, M, R: S & "quality = 'good'", lambda S, M, R: "method_id = 0"], ids=["query", "string"]
)
def test_scope_reads_the_parents_once(schema, parents, scope):
    """After the first access, building the key source of a table sends no queries."""
    result = declare(schema, parents, key_scope=scope(*parents))()
    result.key_source
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(schema.connection, "query", lambda *args, **kwargs: pytest.fail("queried the server"))
        result.key_source


def test_scope_with_reserved_jobs(schema, parents):
    """jobs.refresh() and populate(reserve_jobs=True) take only the keys in the scope."""
    Session, _, _ = parents
    Result = declare(schema, parents, key_scope=Session & "quality = 'good'")

    assert Result.jobs.refresh(delay=-1)["added"] == 4
    assert sessions(Result.jobs) == {0, 2}

    Session.update1(dict(session_id=0, quality="bad"))  # leaves the scope after it was queued
    assert Result.populate("session_id < 10", reserve_jobs=True, refresh=False)["success_count"] == 2
    assert sessions(Result) == {2}
    Result.jobs.refresh(stale_timeout=0)
    assert len(Result.jobs) == 0

    Session.update1(dict(session_id=1, quality="good"))  # enters the scope
    assert Result.progress() == (2, 4)
    assert Result.populate(reserve_jobs=True)["success_count"] == 2
    assert sessions(Result) == {1, 2}


def test_completion_barrier(schema):
    """Compute a batch when it has a member and no member lacks its result."""

    @schema
    class Batch(dj.Manual):
        definition = """
        batch_id : int32
        """

        class Member(dj.Part):
            definition = """
            -> master
            member : int32
            """

    @schema
    class MemberResult(dj.Manual):
        definition = """
        -> Batch.Member
        """

    @schema
    class BatchSummary(dj.Computed):
        definition = """
        -> Batch
        """

        key_scope = dj.AndList([Batch.Member, dj.Not(Batch.Member - MemberResult)])

        def make(self, key):
            self.insert1(key)

    Batch.insert([(0,), (1,), (2,)])  # complete, incomplete, empty
    Batch.Member.insert([(0, 0), (0, 1), (1, 0), (1, 1)])
    MemberResult.insert([(0, 0), (0, 1), (1, 0)])
    BatchSummary.populate()
    assert BatchSummary.keys() == [{"batch_id": 0}]

    MemberResult.insert1((1, 1))
    BatchSummary.populate()
    assert BatchSummary.keys(order_by="batch_id") == [{"batch_id": 0}, {"batch_id": 1}]


def test_scope_with_renamed_key(schema, parents):
    """A scope for a renamed foreign key uses the names in the key source."""
    Session, _, _ = parents

    @schema
    class Renamed(dj.Computed):
        definition = """
        -> Session.proj(source_id="session_id")
        """

        key_scope = (Session & "quality = 'good'").proj(source_id="session_id")

        def make(self, key):
            self.insert1(key)

    Renamed.populate()
    assert Renamed.keys(order_by="source_id") == [{"source_id": 0}, {"source_id": 2}]


@pytest.mark.parametrize(
    "scope",
    [
        {"quality": "good"},
        {"session_id": 0, "quality": "good"},
        dj.Not({"quality": "good"}),
        dj.AndList(["session_id = 0", {"quality": "good"}]),
        [{"session_id": 0}, {"quality": "good"}],
        {1: {"quality": "good"}}.values(),
    ],
    ids=["mapping", "partly in the key", "not", "and", "list", "dict values"],
)
def test_mapping_on_missing_attribute_raises(schema, parents, scope):
    """A mapping in a scope does not ignore an attribute that is missing from the key source."""
    Session, _, _ = parents
    Result = declare(schema, parents, key_scope=scope)
    for use in (Result.progress, Result.populate, Result.jobs.refresh, lambda: Result.populate(reserve_jobs=True)):
        with pytest.raises(dj.DataJointError, match="key_scope of Result names `quality`") as error:
            use()
        assert HINT in str(error.value)
    assert len(Result()) == 0

    # restriction elsewhere still ignores the missing attribute
    assert len(Session.proj() & {"quality": "good"}) == 4


@pytest.mark.parametrize("as_property", [False, True], ids=["attribute", "property"])
@pytest.mark.parametrize("wrap", [lambda scope: scope, dj.Not, lambda scope: [scope]], ids=["bare", "not", "in a list"])
def test_iterator_scope_raises(schema, parents, wrap, as_property):
    """An iterator can be read only once, but the scope is read for every key source."""

    def scope():
        return wrap({"session_id": i} for i in (0, 3))

    Result = declare(schema, parents, key_scope=property(lambda self: scope()) if as_property else scope())
    for _ in range(2):
        with pytest.raises(dj.DataJointError, match="cannot contain a generator.*Use a list"):
            Result.populate()
    assert len(Result()) == 0


def test_mapping_on_renamed_attribute_raises(schema, parents):
    """The error for a renamed key says to rename the scope, and doing so selects the keys."""
    Session, _, _ = parents

    @schema
    class Renamed(dj.Computed):
        definition = """
        -> Session.proj(source_id="session_id")
        """

        key_scope = {"session_id": 0}

        def make(self, key):
            self.insert1(key)

    with pytest.raises(dj.DataJointError, match="names `session_id`.*key attributes: source_id") as error:
        Renamed.populate()
    assert HINT in str(error.value)
    assert RENAME_HINT in str(error.value)

    Renamed.key_scope = (Session & "quality = 'good'").proj(source_id="session_id")
    Renamed.populate()
    assert Renamed.keys(order_by="source_id") == [{"source_id": 0}, {"source_id": 2}]


def test_string_on_missing_attribute_raises(schema, parents):
    Result = declare(schema, parents, key_scope="quality = 'good'")
    with pytest.raises(dj.DataJointError, match="`quality` is not found"):
        Result.populate()


def test_populate_restriction_still_ignores_missing_keys(schema, parents):
    """The check covers key_scope only, not the restrictions passed to populate()."""
    Result = declare(schema, parents, key_scope="session_id < 2")
    assert Result.populate({"quality": "good"})["success_count"] == 4


def test_callable_scope_raises(schema, parents):
    Result = declare(schema, parents, key_scope=lambda self: "session_id < 2")
    with pytest.raises(dj.DataJointError, match="Invalid restriction type"):
        Result.populate()


def override_warnings(call):
    """The key_source warnings given by ``call()``."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        call()
    return [w for w in caught if "key_source" in str(w.message)]


@pytest.mark.parametrize(
    "first_use",
    [
        lambda Result: Result.populate(),
        lambda Result: Result.populate(reserve_jobs=True),
        lambda Result: Result.progress(),
        lambda Result: Result.jobs.refresh(),
    ],
    ids=["populate", "reserve_jobs", "progress", "refresh"],
)
def test_overridden_key_source_warns_once(schema, parents, first_use):
    """An override still works, and warns on the first use of the class only."""
    Session, Method, _ = parents
    Result = declare(schema, parents, key_source=property(lambda self: Session * Method & "quality = 'good'"))

    (warning,) = override_warnings(lambda: first_use(Result))
    assert warning.category is DeprecationWarning
    assert warning.filename == __file__  # attributed to the caller, not to the library
    message = str(warning.message)
    assert message.startswith("Result overrides `key_source`")
    assert "will become an error in a later release" in message
    assert HINT in message
    assert RENAME_HINT in message
    assert "primary key" not in message  # the key is unchanged

    def use_again():
        Result.populate()
        Result.progress()
        Result.jobs.refresh()

    assert not override_warnings(use_again)
    assert sessions(Result) == {0, 2}


def test_override_that_drops_a_parent(schema, parents):
    """The warning names the key attributes that the override lacks."""
    Session, _, _ = parents
    Result = declare(schema, parents, key_source=Session)
    (warning,) = override_warnings(Result.progress)
    assert "it lacks `method_id`." in str(warning.message)


def test_override_that_changes_the_key(schema, parents):
    """The warning names lacking and added attributes, before an unknown attribute raises."""
    Session, _, _ = parents
    Result = declare(schema, parents, key_source=property(lambda self: Session.proj(other_id="session_id")))

    def progress():
        with pytest.raises(dj.DataJointError, match="lacks attribute other_id"):
            Result.progress()

    (warning,) = override_warnings(progress)
    assert "it lacks `method_id`, `session_id` and adds `other_id`." in str(warning.message)


def test_override_without_default_key_source(schema, parents, monkeypatch):
    """A primary key that references no table: the warning advises a redesign, not key_scope."""
    Session, _, _ = parents
    # Such a table can no longer be declared, but one declared by an earlier version remains
    monkeypatch.setattr(dj.Computed, "_check_primary_foreign_key", lambda *args: None)
    monkeypatch.setattr("datajoint.jobs.declare_jobs_table", lambda table: None)
    config = schema.connection._config

    with config.override(jobs__allow_new_pk_fields_in_computed_tables=True):

        @schema
        class Native(dj.Computed):
            definition = """
            native_id : int32
            ---
            -> Session
            """

            key_source = Session

            def make(self, key):
                self.insert1(dict(key, native_id=key["session_id"]))

        (warning,) = override_warnings(Native.progress)

    message = str(warning.message)
    assert "the primary key of Native references no table. Redesign the table" in message
    assert "Declare `key_scope`" not in message
    assert "default key source" not in message


@pytest.mark.parametrize("assigned", ["key_scope", "key_source"])
def test_scope_and_override_assigned_later_raise(schema, parents, assigned):
    """A scope or an override assigned after the class is defined does not ignore the other."""
    Session, Method, _ = parents
    attributes = dict(key_scope="session_id < 2", key_source=property(lambda self: Session * Method))
    later = attributes.pop(assigned)
    Result = declare(schema, parents, **attributes)
    setattr(Result, assigned, later)
    for use in (Result.progress, Result.populate, Result.jobs.refresh, lambda: Result.populate(reserve_jobs=True)):
        with pytest.raises(dj.DataJointError, match="Result defines both `key_scope` and `key_source`"):
            use()
    assert len(Result()) == 0


def test_override_that_calls_the_default(schema, parents):
    """An override may extend the default key source; it warns too."""

    class Base(dj.Computed):
        @property
        def key_source(self):
            return super().key_source & "session_id = 3"

    Session, Method, _ = parents

    @schema
    class Child(Base):
        definition = """
        -> Session
        -> Method
        """

        def make(self, key):
            self.insert1(key)

    (warning,) = override_warnings(Child.populate)
    assert str(warning.message).startswith("Child overrides")
    assert sessions(Child) == {3}
