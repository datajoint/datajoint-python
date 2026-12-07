"""
``self.upstream``: the upstream cone of a table, and keyed reads that follow foreign-key paths.

The cone holds every table upstream of the table or of its parts through any
foreign key, primary or secondary, with the whole group of every master in it.
``self.upstream[X]`` is ``X`` without restriction; ``self.upstream[X, key]`` is
``X`` restricted to the rows ``key`` reaches along the foreign-key paths from
the table or a part to ``X``. Each keyed read is compared with a hand-written
query on the same data.
"""

import time
import uuid
from unittest import mock

import pytest

import datajoint as dj
from datajoint.errors import DataJointError


@pytest.fixture(scope="function")
def schema_by_backend(connection_by_backend, db_creds_by_backend):
    """A fresh schema per test, parameterized across backends."""
    backend = db_creds_by_backend["backend"]
    test_id = str(int(time.time() * 1000))[-8:]
    schema = dj.Schema(f"djtest_upcone_{backend}_{test_id}"[:64], connection=connection_by_backend)
    yield schema
    schema.drop(prompt=False)


def _rows(query):
    """The rows of a query, in a comparable order."""
    return sorted(query.to_dicts(), key=lambda row: sorted(row.items()))


def _pipeline(schema):
    """
    Species <- Animal <- Session -> Rig; Protocol(.Step -> Device); Stimulus; Unrelated.

    Analysis (-> Session) references Protocol, Rig and a second Session
    (pre_session) through secondary attributes; its part Trial references Stimulus.
    """

    @schema
    class Species(dj.Lookup):
        definition = """
        species : varchar(16)
        ---
        latin : varchar(32)
        """
        contents = [("mouse", "Mus musculus"), ("rat", "Rattus norvegicus")]

    @schema
    class Animal(dj.Lookup):
        definition = """
        animal_id : int32
        ---
        -> Species
        """
        contents = [(1, "mouse"), (2, "rat"), (3, "mouse")]

    @schema
    class Rig(dj.Lookup):
        definition = """
        rig_id : int32
        ---
        rig_name : varchar(16)
        """
        contents = [(1, "alpha"), (2, "beta")]

    @schema
    class Session(dj.Lookup):
        definition = """
        session_id : int32
        ---
        -> Animal
        -> Rig
        session_note : varchar(16)
        """
        contents = [(10, 2, 1, "first"), (11, 1, 2, "second"), (12, 3, 2, "third")]

    @schema
    class Device(dj.Lookup):
        definition = """
        device_id : int32
        ---
        label : varchar(16)
        """
        contents = [(1, "probe"), (2, "camera")]

    @schema
    class Stimulus(dj.Lookup):
        definition = """
        stim_id : int32
        ---
        label : varchar(16)
        """
        contents = [(1, "grating"), (2, "noise")]

    @schema
    class Protocol(dj.Lookup):
        definition = """
        protocol_id : int32
        ---
        protocol_name : varchar(16)
        """
        contents = [(1, "p1"), (2, "p2")]

        class Step(dj.Part):
            definition = """
            -> master
            step : int32
            ---
            -> Device
            """

    Protocol.Step.insert([(1, 0, 1), (1, 1, 2), (2, 0, 2)])

    @schema
    class Unrelated(dj.Lookup):
        definition = """
        u_id : int32
        """
        contents = [(1,)]

    @schema
    class Analysis(dj.Compute):
        definition = """
        -> Session
        ---
        -> Protocol
        -> Rig
        -> Session.proj(pre_session='session_id')
        result : int32
        """

        class Trial(dj.Part):
            definition = """
            -> master
            trial : int32
            ---
            -> Stimulus
            """

        def make(self, key):  # pragma: no cover - these tests read self.upstream directly
            raise NotImplementedError

    return dict(
        Species=Species,
        Animal=Animal,
        Rig=Rig,
        Session=Session,
        Device=Device,
        Stimulus=Stimulus,
        Protocol=Protocol,
        Unrelated=Unrelated,
        Analysis=Analysis,
    )


# --- the cone ----------------------------------------------------------------------


def test_cone_holds_secondary_dependencies_and_ancestor_groups(schema_by_backend):
    """The cone follows secondary foreign keys of the table and its parts, and takes whole master groups."""
    t = _pipeline(schema_by_backend)
    upstream = t["Analysis"]().upstream
    assert isinstance(upstream, dj.Diagram)
    expected = {
        t[name].full_table_name for name in ("Species", "Animal", "Rig", "Session", "Device", "Stimulus", "Protocol")
    } | {t["Protocol"].Step.full_table_name}
    assert set(upstream.tables) == expected
    # each table is held without restriction
    for name in ("Animal", "Protocol", "Device"):
        assert _rows(upstream[t[name]]) == _rows(t[name]())
    assert len(upstream[t["Protocol"].Step]) == 3


def test_own_table_parts_and_outside_tables_are_refused(schema_by_backend):
    t = _pipeline(schema_by_backend)
    Analysis = t["Analysis"]
    upstream = Analysis().upstream
    for table in (Analysis, Analysis.Trial, Analysis.full_table_name):
        with pytest.raises(DataJointError, match=r"make\(\) writes them"):
            upstream[table]
    with pytest.raises(DataJointError, match=r"make\(\) writes them"):
        upstream[Analysis.Trial, {"session_id": 10}]
    for table in (t["Unrelated"], t["Unrelated"].full_table_name):
        with pytest.raises(DataJointError, match="not upstream"):
            upstream[table]
    with pytest.raises(DataJointError, match="without restrictions"):
        upstream[t["Session"] & {"session_id": 10}]
    with pytest.raises(DataJointError, match="must be a dict"):
        upstream[t["Session"], 10]


# --- keyed reads ---------------------------------------------------------------------


def test_keyed_read_through_a_secondary_reference(schema_by_backend):
    """The classic mistake: Animal & key returns every animal; self.upstream[Animal, key] the session's."""
    t = _pipeline(schema_by_backend)
    Session, Animal, Species, Rig = t["Session"], t["Animal"], t["Species"], t["Rig"]  # noqa: F841
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10}
    assert len(Animal & key) == 3  # no shared attribute: the dict restricts nothing
    assert _rows(upstream[Session, key]) == _rows(Session & key)
    assert _rows(upstream[Animal, key]) == _rows(Animal & (Session & key).proj("animal_id"))
    assert upstream[Animal, key].fetch1("animal_id") == 2
    oracle = Species & (Animal & (Session & key).proj("animal_id")).proj("species")
    assert _rows(upstream[Species, key]) == _rows(oracle)
    assert upstream[Species, key].fetch1("species") == "rat"
    # the result is a query expression: operators and fetch methods work on it
    assert (upstream[Rig, key] * Session & key).fetch1("rig_name") == "alpha"
    assert upstream[Rig, key].proj().keys() == [{"rig_id": 1}]


def test_diamond_through_primary_keys_is_one_path(schema_by_backend):
    schema = schema_by_backend

    @schema
    class A(dj.Lookup):
        definition = """
        a_id : int32
        ---
        a_name : varchar(8)
        """
        contents = [(1, "one"), (2, "two")]

    @schema
    class B(dj.Lookup):
        definition = """
        -> A
        b_id : int32
        """
        contents = [(1, 1), (2, 1)]

    @schema
    class C(dj.Lookup):
        definition = """
        -> A
        c_id : int32
        """
        contents = [(1, 1), (2, 1)]

    @schema
    class D(dj.Compute):
        definition = """
        -> B
        -> C
        ---
        n : int32
        """

        def make(self, key):
            self.insert1({**key, "n": len(self.upstream[A, key])})

    key = {"a_id": 2, "b_id": 1, "c_id": 1}
    assert _rows(D().upstream[A, key]) == _rows(A & {"a_id": 2})
    D.populate(suppress_errors=False)
    assert set(D.to_arrays("n")) == {1}


def test_diamond_above_a_secondary_reference_is_one_path(schema_by_backend):
    """Primary-key diamonds above a secondary reference give the same rows: one path, not several."""
    schema = schema_by_backend

    @schema
    class Lab(dj.Lookup):
        definition = """
        lab_id : int32
        """
        contents = [(1,), (2,)]

    @schema
    class Room(dj.Lookup):
        definition = """
        -> Lab
        room : int32
        """
        contents = [(1, 1), (2, 1)]

    @schema
    class Rig2(dj.Lookup):
        definition = """
        -> Lab
        -> Room
        rig_id : int32
        """
        contents = [(1, 1, 1), (2, 1, 1)]

    @schema
    class Visit(dj.Lookup):
        definition = """
        visit_id : int32
        ---
        -> Rig2
        """
        contents = [(1, 2, 1, 1)]

    @schema
    class Report(dj.Compute):
        definition = """
        -> Visit
        """

        def make(self, key):  # pragma: no cover - the test reads self.upstream directly
            raise NotImplementedError

    upstream = Report().upstream
    assert _rows(upstream[Lab, {"visit_id": 1}]) == _rows(Lab & {"lab_id": 2})
    assert _rows(upstream[Room, {"visit_id": 1}]) == _rows(Room & {"lab_id": 2, "room": 1})


def test_wide_diamonds_above_a_secondary_reference_stay_fast(schema_by_backend):
    """A chain of primary-key diamonds above a secondary reference collapses to one path, quickly."""
    schema = schema_by_backend
    depth = 7  # the primary key of L7 has 15 attributes; MySQL allows 16
    context = {}

    def declare(name, definition):
        context[name] = schema(type(name, (dj.Lookup,), {"definition": definition}), context=context)

    # L0 <- M_i, L_i; each L_i references L_{i-1} and M_i, which references L_{i-1} too
    declare("L0", "l0 : int32\n")
    for i in range(1, depth + 1):
        declare(f"M{i}", f"-> L{i - 1}\nm{i} : int32\n")
        declare(f"L{i}", f"-> L{i - 1}\n-> M{i}\nl{i} : int32\n")
    declare("Visit", f"visit_id : int32\n---\n-> L{depth}\n")
    row = {"l0": 2, **{f"m{i}": 1 for i in range(1, depth + 1)}, **{f"l{i}": 1 for i in range(1, depth + 1)}}
    context["L0"].insert1({"l0": 1})
    for name in ["L0"] + [f"{kind}{i}" for i in range(1, depth + 1) for kind in "ML"]:
        context[name].insert1({k: row[k] for k in context[name].primary_key})
    context["Visit"].insert1({"visit_id": 1, **row})

    class Report(dj.Compute):
        definition = """
        -> Visit
        """

        def make(self, key):  # pragma: no cover - the test reads self.upstream directly
            raise NotImplementedError

    Report = schema(Report, context=context)
    began = time.monotonic()
    L0 = context["L0"]
    assert _rows(Report().upstream[L0, {"visit_id": 1}]) == _rows(L0 & {"l0": 2})
    assert time.monotonic() - began < 5


def test_path_needing_a_missing_attribute_is_dropped(schema_by_backend):
    """A path whose first foreign key needs attributes the key lacks is dropped; with none left, an error names them."""
    t = _pipeline(schema_by_backend)
    Protocol, Rig, Session = t["Protocol"], t["Rig"], t["Session"]
    upstream = t["Analysis"]().upstream
    with pytest.raises(DataJointError, match="protocol_id"):
        upstream[Protocol, {"session_id": 10}]
    # the key extended with the table's secondary attribute
    key = {"session_id": 10, "protocol_id": 2}
    assert _rows(upstream[Protocol, key]) == _rows(Protocol & {"protocol_id": 2})
    # Analysis -> Rig needs rig_id, which the key lacks: only the path through Session remains
    assert _rows(upstream[Rig, key]) == _rows(Rig & (Session & key).proj("rig_id"))


def test_renamed_reference_needs_via(schema_by_backend):
    """Two references to Session: the key reaches it along two paths, and via chooses one."""
    t = _pipeline(schema_by_backend)
    Session, Animal = t["Session"], t["Animal"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10, "pre_session": 11}
    with pytest.raises(DataJointError, match="2 foreign-key paths") as info:
        upstream[Session, key]
    assert "pre_session" in str(info.value) and "via" in str(info.value)
    assert _rows(upstream[Session, key, "pre_session"]) == _rows(Session & {"session_id": 11})
    assert _rows(upstream[Session, key, "session_id"]) == _rows(Session & {"session_id": 10})
    oracle = Animal & (Session & {"session_id": 11}).proj("animal_id")
    assert _rows(upstream[Animal, key, "pre_session"]) == _rows(oracle)
    with pytest.raises(DataJointError, match="2 foreign-key paths"):
        upstream[Animal, key]
    # both references name the same session: one dict state, one path
    same = {"session_id": 10, "pre_session": 10}
    assert _rows(upstream[Session, same]) == _rows(Session & {"session_id": 10})
    assert _rows(upstream[Animal, same]) == _rows(Animal & {"animal_id": 2})


def test_via_by_table_and_by_attribute(schema_by_backend):
    """Rig is reached from the table's own rig_id and through Session: via names a table or the attribute."""
    t = _pipeline(schema_by_backend)
    Session, Rig = t["Session"], t["Rig"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10, "rig_id": 2}
    with pytest.raises(DataJointError, match="2 foreign-key paths"):
        upstream[Rig, key]
    through_session = Rig & (Session & {"session_id": 10}).proj("rig_id")
    assert _rows(upstream[Rig, key, Session]) == _rows(through_session)
    assert _rows(upstream[Rig, key, (Session,)]) == _rows(through_session)
    assert _rows(upstream[Rig, key, "rig_id"]) == _rows(Rig & {"rig_id": 2})
    with pytest.raises(DataJointError, match="no foreign-key path"):
        upstream[Rig, key, t["Species"]]
    # a via attribute that no starting foreign key holds is named, with the attributes that would serve
    with pytest.raises(DataJointError) as info:
        upstream[t["Animal"], {"session_id": 10}, "nope"]
    message = str(info.value)
    assert "self.upstream[Animal, key, 'nope']" in message
    assert "'pre_session'" in message and "'session_id'" in message


def test_part_path(schema_by_backend):
    """A key extended with a part's attributes reaches what the part references."""
    t = _pipeline(schema_by_backend)
    Stimulus = t["Stimulus"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10, "trial": 0, "stim_id": 2}
    assert _rows(upstream[Stimulus, key]) == _rows(Stimulus & {"stim_id": 2})
    with pytest.raises(DataJointError, match="stim_id"):
        upstream[Stimulus, {"session_id": 10}]


def test_member_of_an_upstream_group_without_a_path(schema_by_backend):
    """A part of an upstream master is read unrestricted, and restricted through its master."""
    t = _pipeline(schema_by_backend)
    Protocol = t["Protocol"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10, "protocol_id": 1}
    with pytest.raises(DataJointError, match="no foreign-key path leads"):
        upstream[Protocol.Step, key]
    with pytest.raises(DataJointError, match="no foreign-key path leads"):
        upstream[t["Device"], key]
    steps = upstream[Protocol.Step] & upstream[Protocol, key].proj()
    assert _rows(steps) == _rows(Protocol.Step & {"protocol_id": 1})


def test_attribute_name_stands_for_its_table(schema_by_backend):
    t = _pipeline(schema_by_backend)
    Species, Animal, Session = t["Species"], t["Animal"], t["Session"]
    upstream = t["Analysis"]().upstream
    assert upstream["latin"].full_table_name == Species.full_table_name
    # the attribute name returns the user's class, as the table does
    assert isinstance(upstream["latin"], Species)
    assert isinstance(upstream["latin", {"session_id": 11}], Species)
    # animal_id is declared by Animal; Session only inherits it
    key = {"session_id": 11}
    assert _rows(upstream["animal_id", key]) == _rows(Animal & (Session & key).proj("animal_id"))
    assert upstream["latin", key].fetch1("latin") == "Mus musculus"
    with pytest.raises(DataJointError, match="several tables") as info:
        upstream["label"]
    assert "Device" in str(info.value) and "Stimulus" in str(info.value)
    with pytest.raises(DataJointError, match="no table"):
        upstream["no_such_attribute"]
    with pytest.raises(DataJointError, match="no table"):
        upstream["result"]  # declared by Analysis itself


def test_empty_result_does_not_raise(schema_by_backend):
    t = _pipeline(schema_by_backend)
    upstream = t["Analysis"]().upstream
    empty = upstream[t["Species"], {"session_id": 999}]
    assert len(empty) == 0
    assert empty.to_dicts() == []
    assert len(upstream[t["Session"], {"session_id": 999}]) == 0


# --- inside make() ---------------------------------------------------------------------


def test_reads_inside_make_and_outside(schema_by_backend):
    schema = schema_by_backend
    t = _pipeline(schema)
    Session, Species = t["Session"], t["Species"]  # noqa: F841 - the definitions below name Session

    @schema
    class Summary(dj.Compute):
        definition = """
        -> Session
        ---
        species : varchar(16)
        """

        def make(self, key):
            self.insert1({**key, "species": self.upstream[Species, key].fetch1("species")})

    Summary.populate(suppress_errors=False)
    assert dict(zip(*Summary.to_arrays("session_id", "species"))) == {10: "rat", 11: "mouse", 12: "mouse"}
    # outside make(), on the class's instance, the same cone serves
    assert Summary().upstream[Species, {"session_id": 10}].fetch1("species") == "rat"


def test_tripartite_phases(schema_by_backend):
    """self.upstream serves every phase of a tripartite make(); the object is built once."""
    schema = schema_by_backend
    t = _pipeline(schema)
    Session, Animal, Species, Rig = t["Session"], t["Animal"], t["Species"], t["Rig"]  # noqa: F841
    seen = []

    @schema
    class Tri(dj.Compute):
        definition = """
        -> Session
        ---
        text : varchar(64)
        """

        def make_fetch(self, key):
            seen.append(("fetch", id(self.upstream)))
            species = self.upstream[Animal, key].fetch1("species")
            return species, (self.upstream[Species] & {"species": species}).fetch1("latin")

        def make_compute(self, key, species, latin):
            # make_compute fetches nothing; it may still build a query from self.upstream
            seen.append(("compute", id(self.upstream)))
            assert len(self.upstream[Species].heading.primary_key) == 1
            return (f"{species}:{latin}",)

        def make_insert(self, key, text):
            seen.append(("insert", id(self.upstream)))
            self.insert1({**key, "text": f"{text}:{self.upstream[Rig, key].fetch1('rig_name')}"})

    Tri.populate({"session_id": 10}, suppress_errors=False)
    assert Tri.fetch1("text") == "rat:Rattus norvegicus:alpha"
    assert [phase for phase, _ in seen] == ["fetch", "compute", "fetch", "insert"]
    assert len({uid for _, uid in seen}) == 1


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
            choice = self.upstream[Params, key].fetch1("model_choice")
            return (self.upstream[Model, {**key, "model_id": choice}].fetch1("model_id"),)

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
                self.upstream[Subject, key].to_dicts()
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
    """A key whose value holds a backslash or a quote reads its row, on both backends."""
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
            # the oracle is the dict restriction itself, which the keyed read compiles to
            assert _rows(self.upstream[Item, key]) == _rows(Item & key)
            self.insert1({**key, "n": len(self.upstream[Item, key])})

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
            self.insert1({**key, "n": len(self.upstream[Topic, key])})

    Words.populate(suppress_errors=False)
    assert set(Words.to_arrays("n")) == {1}
    assert Words.progress() == (0, 2)
