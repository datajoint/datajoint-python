"""
``self.upstream``: the upstream cone of a table, and keyed reads from the upward expansion.

The cone holds every table upstream of the table or of its parts through any
foreign key, primary or secondary, with the whole group of every master in it.
``self.upstream[X]`` is ``X`` without restriction; ``self.upstream[X, key]`` is
``X`` restricted to its rows in the upward expansion from the rows that ``key``
names through the foreign keys of the table and of its parts. Each keyed read is
compared with a hand-written query on the same data, and with the sum of
expansions written out.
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
    Species <- Animal <- Session(.Trial) -> Rig; Protocol(.Step -> Device); Stimulus; Unrelated.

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

        class Trial(dj.Part):
            definition = """
            -> master
            session_trial : int32
            ---
            trial_note : varchar(16)
            """

    Session.Trial.insert([(10, 0, "a"), (10, 1, "b"), (11, 0, "c")])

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
    } | {t["Protocol"].Step.full_table_name, t["Session"].Trial.full_table_name}
    assert set(upstream.tables) == expected
    # the tables of the upward expansion from the table's group, without the group
    Analysis = t["Analysis"]
    group = {Analysis.full_table_name, Analysis.Trial.full_table_name}
    assert set(upstream.tables) == set(dj.Diagram.expand(dj.Diagram(Analysis), "up").tables) - group


def test_key_is_required(schema_by_backend):
    """self.upstream[X] returned the rows of the current key through 2.3: it raises rather than return every row."""
    t = _pipeline(schema_by_backend)
    upstream = t["Analysis"]().upstream
    for item in (t["Session"], t["Session"](), t["Session"].full_table_name, "session_id"):
        with pytest.raises(
            DataJointError, match=r"self\.upstream\[Session\] needs a key: write self\.upstream\[Session, key\]"
        ):
            upstream[item]
    with pytest.raises(DataJointError, match=r"a table X and a key"):
        upstream[t["Session"], {"session_id": 10}, 1]


def test_own_table_parts_and_outside_tables_are_refused(schema_by_backend):
    t = _pipeline(schema_by_backend)
    Analysis = t["Analysis"]
    upstream = Analysis().upstream
    for table in (Analysis, Analysis.Trial, Analysis.full_table_name):
        with pytest.raises(DataJointError, match=r"make\(\) writes them"):
            upstream[table, {"session_id": 10}]
    with pytest.raises(DataJointError, match=r"make\(\) writes them"):
        upstream[Analysis.Trial, {"session_id": 10}]
    for table in (t["Unrelated"], t["Unrelated"].full_table_name):
        with pytest.raises(DataJointError, match="not upstream"):
            upstream[table, {"session_id": 10}]
    with pytest.raises(DataJointError, match="without restrictions"):
        upstream[t["Session"] & {"session_id": 10}, {"session_id": 10}]
    with pytest.raises(DataJointError, match="must be a dict"):
        upstream[t["Session"], 10]


# --- keyed reads ---------------------------------------------------------------------


def _expansion(*seeds):
    """The sum of the upward expansions of the seeds, written out."""
    total = dj.Diagram.expand(seeds[0], "up")
    for seed in seeds[1:]:
        total = total + dj.Diagram.expand(seed, "up")
    return total


def test_keyed_read_through_a_secondary_reference(schema_by_backend):
    """The classic mistake: Animal & key returns every animal; self.upstream[Animal, key] the session's."""
    t = _pipeline(schema_by_backend)
    Session, Animal, Species, Rig = t["Session"], t["Animal"], t["Species"], t["Rig"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10}
    expansion = _expansion(Session & key)
    assert len(Animal & key) == 3  # no shared attribute: the dict restricts nothing
    assert _rows(upstream[Session, key]) == _rows(Session & key) == _rows(expansion[Session])
    oracle = Animal & (Session & key).proj("animal_id")
    assert _rows(upstream[Animal, key]) == _rows(oracle) == _rows(expansion[Animal])
    assert upstream[Animal, key].fetch1("animal_id") == 2
    oracle = Species & (Animal & (Session & key).proj("animal_id")).proj("species")
    assert _rows(upstream[Species, key]) == _rows(oracle) == _rows(expansion[Species])
    assert upstream[Species, key].fetch1("species") == "rat"
    # the result is a query expression: operators and fetch methods work on it
    assert (upstream[Rig, key] * Session & key).fetch1("rig_name") == "alpha"
    assert upstream[Rig, key].proj().keys() == [{"rig_id": 1}]


def test_parts_of_an_upstream_master(schema_by_backend):
    """The rows of a referenced master bring their part rows: Session.Trial of the session."""
    t = _pipeline(schema_by_backend)
    Session = t["Session"]
    upstream = t["Analysis"]().upstream
    for session in (10, 11, 12):
        key = {"session_id": session}
        oracle = Session.Trial & {"session_id": session}
        assert _rows(upstream[Session.Trial, key]) == _rows(oracle) == _rows(_expansion(Session & key)[Session.Trial])
    assert len(upstream[Session.Trial, {"session_id": 10}]) == 2


def test_table_referenced_only_by_an_upstream_part(schema_by_backend):
    """Device is referenced only by Protocol.Step: the protocol's steps bring their devices."""
    t = _pipeline(schema_by_backend)
    Session, Protocol, Device = t["Session"], t["Protocol"], t["Device"]
    upstream = t["Analysis"]().upstream
    for protocol, devices in ((1, {1, 2}), (2, {2})):
        key = {"session_id": 10, "protocol_id": protocol}
        oracle = Device & (Protocol.Step & {"protocol_id": protocol}).proj("device_id")
        expansion = _expansion(Session & {"session_id": 10}, Protocol & {"protocol_id": protocol})
        assert _rows(upstream[Device, key]) == _rows(oracle) == _rows(expansion[Device])
        assert set(upstream[Device, key].to_arrays("device_id")) == devices
        steps = Protocol.Step & {"protocol_id": protocol}
        assert _rows(upstream[Protocol.Step, key]) == _rows(steps) == _rows(expansion[Protocol.Step])


def test_key_extended_with_secondary_references(schema_by_backend):
    """A key extended with the table's secondary reference values adds the rows those references name."""
    t = _pipeline(schema_by_backend)
    Protocol, Rig, Session = t["Protocol"], t["Rig"], t["Session"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10, "protocol_id": 2}
    assert _rows(upstream[Protocol, key]) == _rows(Protocol & {"protocol_id": 2})
    assert _rows(upstream[Protocol, key]) == _rows(_expansion(Protocol & {"protocol_id": 2})[Protocol])
    # Analysis -> Rig needs rig_id, which the key lacks: only the rig of the session
    assert _rows(upstream[Rig, key]) == _rows(Rig & (Session & {"session_id": 10}).proj("rig_id"))
    # with rig_id, the rig the table references and the rig of its session
    key = {"session_id": 10, "rig_id": 2}
    oracle = Rig & [{"rig_id": 2}, (Session & {"session_id": 10}).proj("rig_id").fetch1()]
    expansion = _expansion(Session & {"session_id": 10}, Rig & {"rig_id": 2})
    assert _rows(upstream[Rig, key]) == _rows(oracle) == _rows(expansion[Rig])
    assert len(upstream[Rig, key]) == 2
    # a key narrowed to one reference reads one rig: the chosen rig, or the session's
    chosen = {"rig_id": 2}
    assert _rows(upstream[Rig, chosen]) == _rows(Rig & {"rig_id": 2}) == _rows(_expansion(Rig & chosen)[Rig])
    upstream[Rig, chosen].fetch1()
    own = {"session_id": 10}
    session_rig = Rig & (Session & own).proj("rig_id")
    assert _rows(upstream[Rig, own]) == _rows(session_rig) == _rows(_expansion(Session & own)[Rig])
    assert upstream[Rig, own].fetch1("rig_id") == 1


def test_renamed_reference_to_an_ancestor(schema_by_backend):
    """-> Session beside a renamed -> Subject: the full key reads two subjects; a narrowed key one."""
    schema = schema_by_backend

    @schema
    class Subject(dj.Lookup):
        definition = """
        subject_id : int32
        ---
        subject_name : varchar(8)
        """
        contents = [(1, "a"), (2, "b"), (3, "c")]

    @schema
    class Session(dj.Lookup):
        definition = """
        -> Subject
        session_id : int32
        """
        contents = [(1, 1), (2, 1)]

    @schema
    class Comparison(dj.Compute):
        definition = """
        -> Session
        -> Subject.proj(control_id='subject_id')
        """

        def make(self, key):  # pragma: no cover - this test reads self.upstream directly
            raise NotImplementedError

    upstream = Comparison().upstream
    key = {"subject_id": 1, "session_id": 1, "control_id": 2}
    expansion = _expansion(Session & {"subject_id": 1, "session_id": 1}, Subject & {"subject_id": 2})
    oracle = Subject & [{"subject_id": 1}, {"subject_id": 2}]
    assert _rows(upstream[Subject, key]) == _rows(oracle) == _rows(expansion[Subject])
    assert len(upstream[Subject, key]) == 2
    # the session's subject
    session = {"subject_id": 1, "session_id": 1}
    assert _rows(upstream[Subject, session]) == _rows(Subject & {"subject_id": 1})
    assert _rows(upstream[Subject, session]) == _rows(_expansion(Session & session)[Subject])
    # the control
    control = {"control_id": key["control_id"]}
    assert _rows(upstream[Subject, control]) == _rows(Subject & {"subject_id": 2})
    assert _rows(upstream[Subject, control]) == _rows(_expansion(Subject & {"subject_id": 2})[Subject])
    # the control alone does not reach Session
    with pytest.raises(DataJointError, match="session_id"):
        upstream[Session, control]


def test_diamond_through_primary_keys(schema_by_backend):
    """Two references whose expansions meet in the same row give that row once."""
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
    expansion = _expansion(B & {"a_id": 2, "b_id": 1}, C & {"a_id": 2, "c_id": 1})
    assert _rows(D().upstream[A, key]) == _rows(A & {"a_id": 2}) == _rows(expansion[A])
    D.populate(suppress_errors=False)
    assert set(D.to_arrays("n")) == {1}


def test_part_reference_given_in_key(schema_by_backend):
    """A key extended with a part's attributes reads what the part references."""
    t = _pipeline(schema_by_backend)
    Stimulus, Session = t["Stimulus"], t["Session"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10, "trial": 0, "stim_id": 2}
    expansion = _expansion(Session & {"session_id": 10}, Stimulus & {"stim_id": 2})
    assert _rows(upstream[Stimulus, key]) == _rows(Stimulus & {"stim_id": 2}) == _rows(expansion[Stimulus])
    with pytest.raises(DataJointError, match="stim_id"):
        upstream[Stimulus, {"session_id": 10}]


def test_two_references_to_the_same_table(schema_by_backend):
    """session_id and pre_session both reference Session: the full key gives both; a narrowed key one."""
    t = _pipeline(schema_by_backend)
    Session, Animal = t["Session"], t["Animal"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10, "pre_session": 11}
    both = Session & [{"session_id": 10}, {"session_id": 11}]
    expansion = _expansion(Session & {"session_id": 10}, Session & {"session_id": 11})
    assert _rows(upstream[Session, key]) == _rows(both) == _rows(expansion[Session])
    oracle = Animal & both.proj("animal_id")
    assert _rows(upstream[Animal, key]) == _rows(oracle) == _rows(expansion[Animal])
    assert len(upstream[Animal, key]) == 2
    # a key with only the attributes of one reference reads that one
    pre = {"pre_session": key["pre_session"]}
    assert _rows(upstream[Session, pre]) == _rows(Session & {"session_id": 11})
    assert _rows(upstream[Session, pre]) == _rows(_expansion(Session & {"session_id": 11})[Session])
    assert _rows(upstream[Animal, pre]) == _rows(Animal & (Session & {"session_id": 11}).proj("animal_id"))
    assert upstream[Session.Trial, pre].to_arrays("trial_note").tolist() == ["c"]
    # both references name the same session
    same = {"session_id": 10, "pre_session": 10}
    assert _rows(upstream[Session, same]) == _rows(Session & {"session_id": 10})
    # the three-item form is gone
    with pytest.raises(DataJointError, match=r"self.upstream\[X, key\]"):
        upstream[Session, key, "pre_session"]


def test_reference_with_none_is_left_out(schema_by_backend):
    t = _pipeline(schema_by_backend)
    Session, Protocol = t["Session"], t["Protocol"]
    upstream = t["Analysis"]().upstream
    key = {"session_id": 10, "pre_session": None}
    assert _rows(upstream[Session, key]) == _rows(Session & {"session_id": 10})
    assert _rows(upstream[Session, key]) == _rows(_expansion(Session & {"session_id": 10})[Session])
    with pytest.raises(DataJointError, match="protocol_id"):
        upstream[Protocol, {"session_id": 10, "protocol_id": None}]


def test_structural_errors(schema_by_backend):
    """A key that gives no reference, and a table no reference the key gives leads to, are named."""
    t = _pipeline(schema_by_backend)
    Session, Protocol = t["Session"], t["Protocol"]
    upstream = t["Analysis"]().upstream
    with pytest.raises(DataJointError, match="key gives no foreign key of Analysis") as info:
        upstream[Session, {"other": 1}]
    message = str(info.value)
    assert "Analysis -> Session (session_id)" in message
    assert "Analysis -> Session (pre_session -> session_id)" in message
    assert "Analysis.Trial -> Stimulus (stim_id)" in message
    with pytest.raises(DataJointError, match="Protocol is not above it") as info:
        upstream[Protocol, {"session_id": 10}]
    message = str(info.value)
    assert "key gives only Analysis -> Session (session_id)" in message
    assert "Analysis -> Protocol (protocol_id), missing protocol_id" in message
    assert 'self.upstream[Protocol, {**key, "protocol_id": ...}]' in message
    with pytest.raises(DataJointError, match="Device is not above it") as info:
        upstream[t["Device"], {"session_id": 10}]
    assert "Analysis -> Protocol (protocol_id), missing protocol_id" in str(info.value)


def test_attribute_name_stands_for_its_table(schema_by_backend):
    t = _pipeline(schema_by_backend)
    Species, Animal, Session = t["Species"], t["Animal"], t["Session"]
    upstream = t["Analysis"]().upstream
    # the attribute name returns the user's class, as the table does
    assert isinstance(upstream["latin", {"session_id": 11}], Species)
    # animal_id is declared by Animal; Session only inherits it
    key = {"session_id": 11}
    assert _rows(upstream["animal_id", key]) == _rows(Animal & (Session & key).proj("animal_id"))
    assert upstream["latin", key].fetch1("latin") == "Mus musculus"
    with pytest.raises(DataJointError, match="several tables") as info:
        upstream["label", key]
    assert "Device" in str(info.value) and "Stimulus" in str(info.value)
    with pytest.raises(DataJointError, match="no table"):
        upstream["no_such_attribute", key]
    with pytest.raises(DataJointError, match="no table"):
        upstream["result", key]  # declared by Analysis itself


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
            return species, self.upstream[Species, key].fetch1("latin")

        def make_compute(self, key, species, latin):
            # make_compute fetches nothing; it may still build a query from self.upstream
            seen.append(("compute", id(self.upstream)))
            assert len(self.upstream[Species, key].heading.primary_key) == 1
            return (f"{species}:{latin}",)

        def make_insert(self, key, text):
            seen.append(("insert", id(self.upstream)))
            self.insert1({**key, "text": f"{text}:{self.upstream[Rig, key].fetch1('rig_name')}"})

    Tri.populate({"session_id": 10}, suppress_errors=False)
    assert Tri.fetch1("text") == "rat:Rattus norvegicus:alpha"
    assert [phase for phase, _ in seen] == ["fetch", "compute", "fetch", "insert"]
    assert len({uid for _, uid in seen}) == 1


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


@pytest.mark.requires_server(reason="the test opens a second session on the same database")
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
