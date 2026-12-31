"""Class-definition checks for ``key_scope`` and an overridden ``key_source``."""

import warnings

import pytest

import datajoint as dj


def _key_source(self):
    return None


@pytest.mark.parametrize("scope", ["a = 1", property(lambda self: "a = 1")], ids=["attribute", "property"])
@pytest.mark.parametrize("tier", [dj.Computed, dj.Imported])
def test_scope_and_override_in_one_class_raise(tier, scope):
    with pytest.raises(dj.DataJointError, match="Both defines both `key_scope` and `key_source`"):
        type("Both", (tier,), dict(key_scope=scope, key_source=property(_key_source)))


def test_scope_and_override_across_bases_raise():
    scoped = type("Scoped", (dj.Computed,), dict(key_scope="a = 1"))
    overridden = type("Overridden", (dj.Computed,), dict(key_source=property(_key_source)))
    mixin = type("Mixin", (), dict(key_source=property(_key_source)))
    with pytest.raises(dj.DataJointError, match="defines both"):
        type("Child", (scoped,), dict(key_source=property(_key_source)))
    with pytest.raises(dj.DataJointError, match="defines both"):
        type("Child", (overridden,), dict(key_scope="a = 1"))
    with pytest.raises(dj.DataJointError, match="defines both"):
        type("Child", (mixin, dj.Computed), dict(key_scope="a = 1"))


def test_no_scope_with_override_is_allowed():
    scoped = type("Scoped", (dj.Computed,), dict(key_scope="a = 1"))
    type("Child", (scoped,), dict(key_scope=None, key_source=property(_key_source)))


def test_defining_a_class_does_not_warn():
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        type("Scoped", (dj.Computed,), dict(key_scope="a = 1"))
        type("Plain", (dj.Imported,), {})
    for tier in (dj.Computed, dj.Imported):
        assert not tier._overrides_key_source()
