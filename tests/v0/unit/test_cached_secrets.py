"""Component level tests."""

from unittest.mock import Mock

import pytest
from ops.charm import CharmBase
from ops.testing import Harness

from charms.data_platform_libs.v0.data_interfaces import CachedSecret, SecretCache


class EmptyCharm(CharmBase):
    """Mock database charm to use in units tests."""

    def __init__(self, *args):
        super().__init__(*args)


@pytest.fixture
def harness() -> Harness:
    harness = Harness(EmptyCharm)
    harness.set_leader(True)
    harness.begin_with_initial_hooks()
    return harness


@pytest.mark.usefixtures("only_with_juju_secrets")
@pytest.mark.parametrize("scope", [("app"), ("unit")])
def test_cached_secret_no_update(scope, harness: Harness[EmptyCharm], monkeypatch):
    """Check that a cached secret do not trigger a revision if no update to content."""
    # Given
    content = {"value": "initialvalue"}
    secret = CachedSecret(harness.model, getattr(harness.charm, scope), "my-label")
    secret.add_secret(content)
    patched = Mock()
    # When
    with monkeypatch.context() as m:
        m.setattr(secret.meta, "set_content", patched)
        secret.set_content(content)

        secret.set_content({"value": "newvalue"})

    # Then
    patched.assert_called_once()


@pytest.mark.usefixtures("only_with_juju_secrets")
def test_secret_cache_looks_up_an_absent_secret_once(harness: Harness[EmptyCharm], monkeypatch):
    """Repeated reads of an absent secret group don't ask Juju again in the same hook."""
    cache = SecretCache(harness.model, harness.charm.app)
    get_secret = Mock(wraps=harness.model.get_secret)
    monkeypatch.setattr(harness.model, "get_secret", get_secret)

    for _ in range(10):
        assert cache.get("absent-label") is None

    assert get_secret.call_count == 1


@pytest.mark.usefixtures("only_with_juju_secrets")
def test_secret_cache_looks_up_an_absent_label_again_with_a_uri(
    harness: Harness[EmptyCharm],
):
    """A URI can find a secret that its label alone does not."""
    secret = harness.charm.app.add_secret({"value": "found"})
    cache = SecretCache(harness.model, harness.charm.app)

    assert cache.get("my-label") is None
    found = cache.get("my-label", uri=secret.id)

    assert found is not None
    assert found.get_content() == {"value": "found"}


@pytest.mark.usefixtures("only_with_juju_secrets")
def test_secret_cache_finds_a_secret_added_after_it_was_absent():
    harness = Harness(EmptyCharm, meta="name: empty\nrequires:\n  database:\n    interface: db\n")
    harness.set_leader(True)
    harness.begin()
    relation_id = harness.add_relation("database", "app")
    relation = harness.model.get_relation("database", relation_id)
    cache = SecretCache(harness.model, harness.charm.app)

    assert cache.get("my-label") is None
    cache.add("my-label", {"value": "added"}, relation)

    found = cache.get("my-label")
    assert found is not None
    assert found.get_content() == {"value": "added"}
