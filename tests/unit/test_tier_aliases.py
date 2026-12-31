"""`Entry`/`Ingest`/`Compute` are the tier names; `Manual`/`Imported`/`Computed` are aliases.

#1546: `Manual` names its writer but means the origin; `Imported` names the
origin but means the writer. The new names put all of them on one question --
what puts rows in this table -- and the old names stay permanently. #1773 makes
the new names the ones the library reports: class names, repr, `Role`,
`Table.tier`, and Mermaid output.

The old names are aliases, not subclasses, so "identical table" is not a
property to be maintained but one that cannot be broken. These tests pin that,
plus the transparency checks the issues ask for: SQL prefix, Role, tier
detection, and `lookup_class_name`.
"""

import types

import pytest

import datajoint as dj
from datajoint.errors import DataJointError
from datajoint.settings import Role, prefix_to_role, role_to_prefix
from datajoint.table import lookup_class_name
from datajoint.user_tables import _get_tier, _tier_of_table_name

PAIRS = [
    ("Entry", "Manual", Role.entry),
    ("Ingest", "Imported", Role.ingest),
    ("Compute", "Computed", Role.compute),
]


@pytest.mark.parametrize("new, old, _role", PAIRS)
def test_alias_is_the_same_class(new, old, _role):
    """Not a subclass: the same object, so nothing can drift between them."""
    assert getattr(dj, new) is getattr(dj, old)


@pytest.mark.parametrize("new, old, _role", PAIRS)
def test_class_reports_the_new_name(new, old, _role):
    """`__name__`, `__qualname__` and repr show the tier name, whichever name was used."""
    cls = getattr(dj, old)
    assert cls.__name__ == new
    assert cls.__qualname__ == new
    assert repr(cls) == f"<class 'datajoint.user_tables.{new}'>"


@pytest.mark.parametrize("new, old, role", PAIRS)
def test_prefix_matches_the_role(new, old, role):
    assert getattr(dj, new)._prefix == role_to_prefix[role]
    assert getattr(dj, old)._prefix == role_to_prefix[role]


@pytest.mark.parametrize("new, old, _role", PAIRS)
def test_exported_from_the_package(new, old, _role):
    assert new in dj.__all__
    assert old in dj.__all__


def test_lookup_and_part_are_unchanged():
    """The issue renames three tiers; these two already sit on the axis."""
    assert not hasattr(dj, "LookupAlias")
    assert dj.Lookup._prefix == "#"
    assert dj.Lookup.__name__ == "Lookup"
    assert dj.Part.__name__ == "Part"


# --- Role ------------------------------------------------------------------


@pytest.mark.parametrize(
    "new, old",
    [("entry", "manual"), ("ingest", "imported"), ("compute", "computed")],
)
def test_role_old_names_are_aliases(new, old):
    """`Role.manual is Role.entry`; `.name` reads the new name."""
    assert getattr(Role, old) is getattr(Role, new)
    assert getattr(Role, old).name == new
    assert Role[old] is Role[new]


def test_role_members_and_values():
    """Iteration lists each role once, under its new name; values are unchanged."""
    assert [r.name for r in Role] == ["entry", "lookup", "ingest", "compute", "job"]
    assert [r.value for r in Role] == [1, 2, 3, 4, 5]


def test_role_prefix_maps_round_trip():
    assert role_to_prefix == {Role.entry: "", Role.lookup: "#", Role.ingest: "_", Role.compute: "__", Role.job: "~"}
    assert prefix_to_role["__"] is Role.computed


# --- tier detection --------------------------------------------------------


@pytest.mark.parametrize(
    "table_name, expected",
    [
        ("subject", "Entry"),
        ("#param", "Lookup"),
        ("_ingest", "Ingest"),
        ("__analysis", "Compute"),
        ("subject__detail", "Part"),
    ],
)
def test_tier_detection_resolves_to_one_class(table_name, expected):
    """Tier detection is by SQL prefix, so the alias cannot confuse it."""
    tier = _get_tier(f"`lab`.`{table_name}`")
    assert tier is getattr(dj, expected)
    assert tier.__name__ == expected
    assert _get_tier(f'"lab"."{table_name}"') is tier


@pytest.mark.parametrize(
    "table_name, expected",
    [
        ("subject", "Entry"),
        ("#param", "Lookup"),
        ("_scan", "Ingest"),
        ("__analysis", "Compute"),
        ("subject__detail", "Entry"),
        ("#param__value", "Lookup"),
        ("_scan__field", "Ingest"),
        ("__analysis__unit", "Compute"),
        ("~~analysis", None),
        (None, None),
    ],
)
def test_tier_from_table_name(table_name, expected):
    """A part's table name carries its master's, and the part has the master's tier."""
    assert _tier_of_table_name(table_name) == expected


def test_declaring_either_way_produces_the_same_table_name():
    """`_prefix` plus the class name is the whole of the table name."""

    class ViaOld(dj.Manual):
        definition = ""

    class ViaNew(dj.Entry):
        definition = ""

    assert ViaOld._prefix == ViaNew._prefix
    assert ViaOld.__mro__[1] is ViaNew.__mro__[1] is dj.Entry
    # Both inherit the identical metaclass machinery, so the computed name for a
    # given class name is the same by construction.
    assert type(ViaOld) is type(ViaNew)


# --- heading on base classes vs. user classes named like a tier -------------


@pytest.mark.parametrize("name", ["Lookup", "Entry", "Ingest", "Compute", "Manual", "Imported", "Computed", "Part"])
def test_base_tier_heading_is_none(name):
    """The library's base classes answer `heading` with None, for help() and introspection."""
    assert getattr(dj, name).heading is None


@pytest.mark.parametrize("tier", ["Entry", "Ingest", "Compute", "Lookup"])
def test_user_table_named_like_a_tier_is_not_a_base_class(tier):
    """A user table that shares a tier's name still gets the 'not configured' error.

    The check compares classes, not class names, so `class Ingest(dj.Ingest)`
    is not mistaken for the library's `Ingest`.
    """
    cls = type(tier, (getattr(dj, tier),), dict(definition="id : int32"))
    with pytest.raises(DataJointError, match="not properly configured"):
        cls.heading


@pytest.mark.parametrize("name", ["Manual", "Imported", "Computed"])
def test_user_table_named_like_an_old_tier_is_not_a_base_class(name):
    cls = type(name, (dj.Entry,), dict(definition="id : int32"))
    with pytest.raises(DataJointError, match="not properly configured"):
        cls.heading


# --- Table.tier ------------------------------------------------------------


@pytest.mark.parametrize(
    "base, expected",
    [
        ("Lookup", "Lookup"),
        ("Entry", "Entry"),
        ("Manual", "Entry"),
        ("Ingest", "Ingest"),
        ("Imported", "Ingest"),
        ("Compute", "Compute"),
        ("Computed", "Compute"),
    ],
)
def test_table_tier_on_class_and_instance(base, expected):
    """`tier` is readable on the class without a schema, and reports the new name."""
    cls = type("Sample", (getattr(dj, base),), dict(definition="id : int32"))
    assert cls.tier == expected
    assert cls().tier == expected
    assert getattr(dj, base).tier == expected


@pytest.mark.parametrize("base, expected", [(t, t) for t in ("Entry", "Lookup", "Ingest", "Compute")])
def test_part_has_its_masters_tier(base, expected):
    master = type("Master", (getattr(dj, base),), dict(definition="id : int32"))
    part = type("Detail", (dj.Part,), dict(definition="-> master"))
    part._master = master
    assert part.tier == expected
    assert part().tier == expected


def test_tier_is_none_without_one():
    assert dj.Part.tier is None
    unattached = type("Detail", (dj.Part,), dict(definition="-> master"))
    assert unattached.tier is None


# --- lookup_class_name -----------------------------------------------------


def test_lookup_class_name_finds_tables_declared_either_way():
    """`lookup_class_name` matches by table name, so the alias is transparent."""

    # stand in for @schema: a fixed full table name, no connection needed
    class Meta(type(dj.Entry)):
        @property
        def full_table_name(cls):
            return cls._ftn

    old = Meta("Subject", (dj.Manual,), dict(definition="", _ftn="`lab`.`subject`"))
    new = Meta("Session", (dj.Entry,), dict(definition="", _ftn="`lab`.`session`"))
    module = types.ModuleType("pipeline")
    module.Subject, module.Session = old, new
    context = dict(pipeline=module)
    assert lookup_class_name("`lab`.`subject`", context) == "pipeline.Subject"
    assert lookup_class_name("`lab`.`session`", context) == "pipeline.Session"
