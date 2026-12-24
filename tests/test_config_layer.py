"""Tests for ConfigLayer."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from celerity.config.layer import (
    DEFAULT_REFRESH_INTERVAL_MS,
    ConfigLayer,
    build_config_service,
    discover_stores,
    resolve_refresh_interval,
)
from celerity.config.service import CONFIG_SERVICE_TOKEN, ConfigService


def _make_context(container: Any) -> SimpleNamespace:
    return SimpleNamespace(container=container)


class _MockContainer:
    def __init__(self) -> None:
        self._values: dict[str, Any] = {}

    def register_value(self, token: str, value: Any) -> None:
        self._values[token] = value

    def get(self, token: str) -> Any:
        return self._values.get(token)

    def add_resolve_hook(self, hook: Any) -> None:
        pass


@pytest.fixture(autouse=True)
def _clean_config_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start each test from an environment describing no stores."""
    for name in list(__import__("os").environ):
        if name.startswith("CELERITY_CONFIG_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("CELERITY_PLATFORM", raising=False)


class TestDiscoverStores:
    def test_no_stores_described(self) -> None:
        assert discover_stores({}) == []

    def test_unnamed_store_registers_as_default(self) -> None:
        stores = discover_stores({"CELERITY_CONFIG_STORE_ID": "app-store"})

        assert [s.name for s in stores] == ["default"]
        assert stores[0].store_id == "app-store"
        assert stores[0].kind == "secrets-manager"

    def test_unnamed_store_kind_is_read(self) -> None:
        stores = discover_stores(
            {
                "CELERITY_CONFIG_STORE_ID": "app-store",
                "CELERITY_CONFIG_STORE_KIND": "parameter-store",
            }
        )

        assert stores[0].kind == "parameter-store"

    def test_named_store_uses_the_namespace_as_authored(self) -> None:
        stores = discover_stores(
            {
                "CELERITY_CONFIG_APPCONFIG_STORE_ID": "/orders/app",
                "CELERITY_CONFIG_APPCONFIG_NAMESPACE": "appConfig",
                "CELERITY_CONFIG_APPCONFIG_STORE_KIND": "parameter-store",
            }
        )

        assert [s.name for s in stores] == ["appConfig"]
        assert stores[0].store_id == "/orders/app"
        assert stores[0].kind == "parameter-store"

    def test_named_store_falls_back_to_the_prefix_then_the_key(self) -> None:
        stores = discover_stores(
            {
                "CELERITY_CONFIG_ORDERS_STORE_ID": "/shared",
                "CELERITY_CONFIG_ORDERS_STORE_PREFIX": "orders",
                "CELERITY_CONFIG_BILLING_STORE_ID": "/billing",
            }
        )

        by_name = {s.name: s for s in stores}
        assert by_name["orders"].prefix == "orders"
        assert by_name["billing"].prefix is None

    def test_resources_store_is_discovered_alongside_the_unnamed_store(self) -> None:
        stores = discover_stores(
            {
                "CELERITY_CONFIG_STORE_ID": "app-store",
                "CELERITY_CONFIG_RESOURCES_STORE_ID": "/orders/resources",
                "CELERITY_CONFIG_RESOURCES_STORE_KIND": "parameter-store",
            }
        )

        assert [s.name for s in stores] == ["default", "resources"]

    def test_store_id_var_is_not_read_as_a_store_named_store(self) -> None:
        stores = discover_stores({"CELERITY_CONFIG_STORE_ID": "app-store"})

        assert "store" not in [s.name for s in stores]

    def test_empty_values_are_ignored(self) -> None:
        stores = discover_stores(
            {
                "CELERITY_CONFIG_STORE_ID": "",
                "CELERITY_CONFIG_ORDERS_STORE_ID": "",
            }
        )

        assert stores == []

    def test_unrelated_variables_are_ignored(self) -> None:
        stores = discover_stores(
            {
                "CELERITY_CONFIG_REFRESH_INTERVAL_MS": "1000",
                "CELERITY_PLATFORM": "aws",
                "PATH": "/usr/bin",
            }
        )

        assert stores == []

    def test_stores_are_sorted_by_name(self) -> None:
        stores = discover_stores(
            {
                "CELERITY_CONFIG_ZEBRA_STORE_ID": "/z",
                "CELERITY_CONFIG_ALPHA_STORE_ID": "/a",
                "CELERITY_CONFIG_RESOURCES_STORE_ID": "/r",
            }
        )

        assert [s.name for s in stores] == ["alpha", "resources", "zebra"]


class TestResolveRefreshInterval:
    def test_unset_gives_the_default(self) -> None:
        assert resolve_refresh_interval({}) == DEFAULT_REFRESH_INTERVAL_MS

    def test_explicit_interval_is_used(self) -> None:
        assert resolve_refresh_interval({"CELERITY_CONFIG_REFRESH_INTERVAL_MS": "5000"}) == 5000

    def test_zero_disables_refreshing(self) -> None:
        assert resolve_refresh_interval({"CELERITY_CONFIG_REFRESH_INTERVAL_MS": "0"}) is None

    def test_negative_disables_refreshing(self) -> None:
        assert resolve_refresh_interval({"CELERITY_CONFIG_REFRESH_INTERVAL_MS": "-1"}) is None

    def test_garbage_disables_refreshing(self) -> None:
        assert resolve_refresh_interval({"CELERITY_CONFIG_REFRESH_INTERVAL_MS": "soon"}) is None


class TestBuildConfigService:
    def test_no_stores_gives_a_service_with_no_namespaces(self) -> None:
        svc = build_config_service({})

        assert svc.namespace_names == []

    def test_registers_a_namespace_per_store(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("CELERITY_PLATFORM", "local")

        svc = build_config_service(
            {
                "CELERITY_CONFIG_STORE_ID": "app-store",
                "CELERITY_CONFIG_RESOURCES_STORE_ID": "resources",
            }
        )

        assert svc.namespace_names == ["default", "resources"]

    def test_does_not_read_any_store_while_building(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("CELERITY_PLATFORM", "local")

        with patch(
            "celerity.config.backends.local.LocalConfigBackend.fetch",
            new_callable=AsyncMock,
            return_value={},
        ) as fetch:
            build_config_service({"CELERITY_CONFIG_STORE_ID": "app-store"})

        assert fetch.call_count == 0

    def test_self_caching_backend_gets_no_refresh(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("CELERITY_PLATFORM", "aws")
        monkeypatch.setenv("CELERITY_DEPLOY_TARGET", "functions")
        monkeypatch.setenv("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", "2773")

        svc = build_config_service({"CELERITY_CONFIG_STORE_ID": "app-store"})

        ns = svc.namespace("default")
        assert ns._refresh_interval_ms is None

    def test_backend_that_does_not_cache_gets_the_refresh_interval(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("CELERITY_PLATFORM", "local")

        svc = build_config_service({"CELERITY_CONFIG_STORE_ID": "app-store"})

        ns = svc.namespace("default")
        assert ns._refresh_interval_ms == DEFAULT_REFRESH_INTERVAL_MS


class TestConfigLayer:
    async def test_registers_config_service(self) -> None:
        container = _MockContainer()
        layer = ConfigLayer()
        called = False

        async def next_handler() -> None:
            nonlocal called
            called = True

        await layer.handle(_make_context(container), next_handler)

        assert called
        svc = container.get(CONFIG_SERVICE_TOKEN)
        assert isinstance(svc, ConfigService)

    async def test_idempotent_init(self) -> None:
        container = _MockContainer()
        layer = ConfigLayer()
        call_count = 0

        async def next_handler() -> None:
            nonlocal call_count
            call_count += 1

        await layer.handle(_make_context(container), next_handler)
        await layer.handle(_make_context(container), next_handler)

        assert call_count == 2  # next_handler called both times
        # But ConfigService is only registered once (idempotent).
        assert container.get(CONFIG_SERVICE_TOKEN) is not None

    async def test_no_namespaces_when_no_store_is_described(self) -> None:
        container = _MockContainer()
        layer = ConfigLayer()

        async def noop() -> None:
            pass

        await layer.handle(_make_context(container), noop)

        svc: ConfigService = container.get(CONFIG_SERVICE_TOKEN)
        assert svc.namespace_names == []

    async def test_resources_namespace_comes_from_its_own_store(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("CELERITY_CONFIG_RESOURCES_STORE_ID", "resources")
        monkeypatch.setenv("CELERITY_PLATFORM", "local")

        container = _MockContainer()
        layer = ConfigLayer()

        mock_data = {"appCache_host": "redis.local", "appCache_port": "6379"}

        with patch(
            "celerity.config.backends.local.LocalConfigBackend.fetch",
            new_callable=AsyncMock,
            return_value=mock_data,
        ):

            async def noop() -> None:
                pass

            await layer.handle(_make_context(container), noop)

            svc: ConfigService = container.get(CONFIG_SERVICE_TOKEN)
            ns = svc.namespace("resources")
            assert await ns.get("appCache_host") == "redis.local"
            assert await ns.get("appCache_port") == "6379"

    async def test_registers_a_di_token_per_namespace(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("CELERITY_CONFIG_APPCONFIG_STORE_ID", "app-store")
        monkeypatch.setenv("CELERITY_CONFIG_APPCONFIG_NAMESPACE", "appConfig")
        monkeypatch.setenv("CELERITY_PLATFORM", "local")

        container = _MockContainer()
        layer = ConfigLayer()

        async def noop() -> None:
            pass

        await layer.handle(_make_context(container), noop)

        assert container.get("celerity:config:appConfig") is not None
