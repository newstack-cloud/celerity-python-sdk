"""Narrowing the resource links to what a handler actually uses.

One bundle serves every function, so the resource links file describes the whole
application rather than any one handler. The scope file says which of those
resources a given handler uses; without it a handler needing nothing but its own
config initialises every resource type present anywhere in the app and fails at
cold start resolving a namespace it had no reason to look at.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

from celerity.resources._common import (
    HANDLER_SCOPE_FILENAME,
    RESOURCE_LINKS_FILENAME,
    ResourceLink,
    capture_handler_scope,
    get_links_of_type,
    get_resource_types,
)

if TYPE_CHECKING:
    from pathlib import Path

LINKS = {
    "appCache": ResourceLink(type="cache", config_key="appCache"),
    "appConfig": ResourceLink(type="config", config_key="appConfig"),
    "usersDatastore": ResourceLink(type="datastore", config_key="users"),
}


@pytest.fixture
def bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A bundle directory, with the scope file written next to the links file."""

    def write(scope: dict[str, list[str]] | str | None) -> None:
        (tmp_path / RESOURCE_LINKS_FILENAME).write_text("{}", encoding="utf-8")
        monkeypatch.setenv("CELERITY_RESOURCE_LINKS_PATH", str(tmp_path / RESOURCE_LINKS_FILENAME))
        if scope is None:
            return
        raw = scope if isinstance(scope, str) else json.dumps(scope)
        (tmp_path / HANDLER_SCOPE_FILENAME).write_text(raw, encoding="utf-8")

    return write


def test_narrows_links_to_what_the_handler_uses(bundle, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CELERITY_HANDLER_ID", "app_module.StatsController.check")
    bundle({"app_module.StatsController.check": ["appCache"]})

    assert list(get_links_of_type(LINKS, "cache")) == ["appCache"]
    assert get_links_of_type(LINKS, "datastore") == {}


# The regression this exists for: a handler using only its own config used to
# fail at cold start purely because a cache existed elsewhere in the app.
def test_handler_without_a_cache_gets_no_cache_links(
    bundle, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CELERITY_HANDLER_ID", "app_module.HealthController.check")
    bundle({"app_module.HealthController.check": ["appConfig"]})

    assert get_links_of_type(LINKS, "cache") == {}
    assert list(get_links_of_type(LINKS, "config")) == ["appConfig"]


# get_resource_types decides which layers are loaded at all, so a handler that
# reaches nothing should import no resource layers.
def test_layer_selection_is_scoped(bundle, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CELERITY_HANDLER_ID", "app_module.AdminGuard.check")
    bundle({"app_module.AdminGuard.check": []})

    assert get_resource_types(LINKS) == set()
    assert capture_handler_scope() == set()


def test_layer_selection_keeps_only_used_types(bundle, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CELERITY_HANDLER_ID", "app_module.StatsController.check")
    bundle({"app_module.StatsController.check": ["appCache"]})

    assert get_resource_types(LINKS) == {"cache"}


# Falling back to the whole application matters for bundles built before the
# scope file existed: the SDK ships in the runtime layer at its published
# version while the CLI writing the bundle is whatever the developer has, so the
# two are routinely out of step. Narrowing to nothing here would break working
# deployments on an SDK upgrade alone.
def test_falls_back_when_the_file_is_absent(bundle, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CELERITY_HANDLER_ID", "app_module.StatsController.check")
    bundle(None)

    assert capture_handler_scope() is None
    assert list(get_links_of_type(LINKS, "cache")) == ["appCache"]
    assert get_resource_types(LINKS) == {"cache", "config", "datastore"}


def test_falls_back_when_the_handler_has_no_entry(bundle, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CELERITY_HANDLER_ID", "app_module.SomeNewController.check")
    bundle({"app_module.StatsController.check": ["appCache"]})

    assert capture_handler_scope() is None
    assert list(get_links_of_type(LINKS, "cache")) == ["appCache"]


def test_falls_back_without_a_handler_id(bundle, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CELERITY_HANDLER_ID", raising=False)
    bundle({"app_module.StatsController.check": ["appCache"]})

    assert capture_handler_scope() is None
    assert list(get_links_of_type(LINKS, "cache")) == ["appCache"]


def test_falls_back_on_a_malformed_file(bundle, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CELERITY_HANDLER_ID", "app_module.StatsController.check")
    bundle("not json")

    assert capture_handler_scope() is None
    assert list(get_links_of_type(LINKS, "cache")) == ["appCache"]
