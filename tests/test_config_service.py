"""Tests for ConfigService and ConfigNamespace."""

from __future__ import annotations

import asyncio

import pytest
from pydantic import BaseModel

from celerity.config.backends.types import ConfigBackend
from celerity.config.service import (
    ConfigNamespaceImpl,
    ConfigService,
    StaticConfigNamespace,
)


class _CountingBackend(ConfigBackend):
    """Backend serving values it is told to, counting reads."""

    def __init__(
        self,
        values: dict[str, str] | None = None,
        *,
        caching: bool = False,
    ) -> None:
        self.values = values or {}
        self.calls = 0
        self.fail_with: Exception | None = None
        self.delay = 0.0
        self._caching = caching

    @property
    def caching(self) -> bool:
        return self._caching

    async def fetch(self, store_id: str) -> dict[str, str]:
        self.calls += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail_with is not None:
            raise self.fail_with
        return dict(self.values)


class _Clock:
    """A monotonic clock the test moves by hand."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    fake = _Clock()
    monkeypatch.setattr("celerity.config.service.time.monotonic", fake)
    return fake


class TestStaticConfigNamespace:
    async def test_get_returns_value(self) -> None:
        ns = StaticConfigNamespace({"host": "localhost", "port": "6379"})
        assert await ns.get("host") == "localhost"

    async def test_get_returns_none_for_missing(self) -> None:
        ns = StaticConfigNamespace({"host": "localhost"})
        assert await ns.get("missing") is None

    async def test_get_or_throw_returns_value(self) -> None:
        ns = StaticConfigNamespace({"host": "localhost"})
        assert await ns.get_or_throw("host") == "localhost"

    async def test_get_or_throw_raises_for_missing(self) -> None:
        ns = StaticConfigNamespace({})
        with pytest.raises(KeyError, match="Config key not found: missing"):
            await ns.get_or_throw("missing")

    async def test_get_all(self) -> None:
        data = {"a": "1", "b": "2"}
        ns = StaticConfigNamespace(data)
        result = await ns.get_all()
        assert result == data
        assert result is not data  # returns a copy

    async def test_set_data_replaces(self) -> None:
        ns = StaticConfigNamespace({"old": "val"})
        ns.set_data({"new": "val"})
        assert await ns.get("old") is None
        assert await ns.get("new") == "val"


class TestConfigNamespaceLazyLoad:
    async def test_does_not_read_until_first_value_is_asked_for(self) -> None:
        backend = _CountingBackend({"host": "redis.local"})
        ConfigNamespaceImpl(backend, "store")
        assert backend.calls == 0

    async def test_one_read_serves_many_lookups(self) -> None:
        backend = _CountingBackend({"host": "redis.local", "port": "6379"})
        ns = ConfigNamespaceImpl(backend, "store")

        assert await ns.get("host") == "redis.local"
        assert await ns.get("port") == "6379"
        assert await ns.get_all() == {"host": "redis.local", "port": "6379"}
        assert backend.calls == 1

    async def test_concurrent_readers_share_one_read(self) -> None:
        backend = _CountingBackend({"host": "redis.local"})
        backend.delay = 0.01
        ns = ConfigNamespaceImpl(backend, "store")

        results = await asyncio.gather(*(ns.get("host") for _ in range(10)))

        assert results == ["redis.local"] * 10
        assert backend.calls == 1

    async def test_get_all_returns_a_copy(self) -> None:
        backend = _CountingBackend({"host": "redis.local"})
        ns = ConfigNamespaceImpl(backend, "store")

        values = await ns.get_all()
        values["host"] = "tampered"

        assert await ns.get("host") == "redis.local"

    async def test_first_read_failure_raises(self) -> None:
        backend = _CountingBackend()
        backend.fail_with = RuntimeError("store is unreachable")
        ns = ConfigNamespaceImpl(backend, "store")

        with pytest.raises(RuntimeError, match="store is unreachable"):
            await ns.get("host")


class TestConfigNamespaceRefresh:
    async def test_values_are_held_within_the_interval(self, clock: _Clock) -> None:
        backend = _CountingBackend({"token": "first"})
        ns = ConfigNamespaceImpl(backend, "store", refresh_interval_ms=30_000)

        assert await ns.get("token") == "first"
        backend.values = {"token": "rotated"}
        clock.advance(29)

        assert await ns.get("token") == "first"
        assert backend.calls == 1

    async def test_values_are_re_read_once_stale(self, clock: _Clock) -> None:
        backend = _CountingBackend({"token": "first"})
        ns = ConfigNamespaceImpl(backend, "store", refresh_interval_ms=30_000)

        assert await ns.get("token") == "first"
        backend.values = {"token": "rotated"}
        clock.advance(30)

        assert await ns.get("token") == "rotated"
        assert backend.calls == 2

    async def test_no_interval_holds_values_for_the_life_of_the_process(
        self,
        clock: _Clock,
    ) -> None:
        backend = _CountingBackend({"token": "first"})
        ns = ConfigNamespaceImpl(backend, "store", refresh_interval_ms=None)

        assert await ns.get("token") == "first"
        backend.values = {"token": "rotated"}
        clock.advance(86_400)

        assert await ns.get("token") == "first"
        assert backend.calls == 1

    async def test_failed_re_read_serves_the_values_held(self, clock: _Clock) -> None:
        backend = _CountingBackend({"token": "first"})
        ns = ConfigNamespaceImpl(backend, "store", refresh_interval_ms=30_000)

        assert await ns.get("token") == "first"
        backend.fail_with = RuntimeError("store is unreachable")
        clock.advance(30)

        assert await ns.get("token") == "first"
        assert backend.calls == 2

    async def test_failed_re_read_is_not_retried_until_the_interval_is_up(
        self,
        clock: _Clock,
    ) -> None:
        backend = _CountingBackend({"token": "first"})
        ns = ConfigNamespaceImpl(backend, "store", refresh_interval_ms=30_000)

        await ns.get("token")
        backend.fail_with = RuntimeError("store is unreachable")
        clock.advance(30)
        await ns.get("token")
        assert backend.calls == 2

        # A store refusing requests is retried once an interval, not on every read.
        clock.advance(1)
        await ns.get("token")
        assert backend.calls == 2

        clock.advance(29)
        await ns.get("token")
        assert backend.calls == 3

    async def test_recovers_once_the_store_is_readable_again(self, clock: _Clock) -> None:
        backend = _CountingBackend({"token": "first"})
        ns = ConfigNamespaceImpl(backend, "store", refresh_interval_ms=30_000)

        await ns.get("token")
        backend.fail_with = RuntimeError("store is unreachable")
        clock.advance(30)
        assert await ns.get("token") == "first"

        backend.fail_with = None
        backend.values = {"token": "rotated"}
        clock.advance(30)
        assert await ns.get("token") == "rotated"


class TestConfigNamespacePrefix:
    async def test_serves_only_keys_under_the_prefix_with_it_removed(self) -> None:
        backend = _CountingBackend(
            {
                "orders/timeout": "30",
                "orders/retries": "3",
                "billing/timeout": "60",
            }
        )
        ns = ConfigNamespaceImpl(backend, "store", prefix="orders")

        assert await ns.get_all() == {"timeout": "30", "retries": "3"}
        assert await ns.get("timeout") == "30"
        assert await ns.get("billing/timeout") is None

    async def test_no_prefix_serves_every_key(self) -> None:
        backend = _CountingBackend({"orders/timeout": "30"})
        ns = ConfigNamespaceImpl(backend, "store")

        assert await ns.get_all() == {"orders/timeout": "30"}


class _AppConfig(BaseModel):
    APP_NAME: str
    MAX_PAGE_SIZE: int = 50


class TestConfigNamespaceParse:
    async def test_parses_the_namespace_into_a_model(self) -> None:
        ns = StaticConfigNamespace({"APP_NAME": "orders", "MAX_PAGE_SIZE": "10"})

        parsed = await ns.parse(_AppConfig)

        assert parsed.APP_NAME == "orders"
        assert parsed.MAX_PAGE_SIZE == 10

    async def test_re_validates_on_every_call(self, clock: _Clock) -> None:
        backend = _CountingBackend({"APP_NAME": "orders", "MAX_PAGE_SIZE": "10"})
        ns = ConfigNamespaceImpl(backend, "store", refresh_interval_ms=30_000)

        assert (await ns.parse(_AppConfig)).MAX_PAGE_SIZE == 10

        backend.values = {"APP_NAME": "orders", "MAX_PAGE_SIZE": "25"}
        clock.advance(30)

        assert (await ns.parse(_AppConfig)).MAX_PAGE_SIZE == 25

    async def test_rejects_a_type_that_cannot_validate(self) -> None:
        ns = StaticConfigNamespace({})

        with pytest.raises(TypeError, match="cannot validate config"):
            await ns.parse(dict)  # type: ignore[type-var]


class TestConfigService:
    def test_register_and_resolve_namespace(self) -> None:
        svc = ConfigService()
        ns = StaticConfigNamespace({"key": "val"})
        svc.register_namespace("resources", ns)
        assert svc.namespace("resources") is ns

    def test_namespace_raises_for_unknown(self) -> None:
        svc = ConfigService()
        svc.register_namespace("appConfig", StaticConfigNamespace({}))
        with pytest.raises(KeyError, match="Config namespace not found: unknown"):
            svc.namespace("unknown")

    def test_namespace_error_names_what_is_registered(self) -> None:
        svc = ConfigService()
        svc.register_namespace("appConfig", StaticConfigNamespace({}))
        with pytest.raises(KeyError, match="registered: appConfig"):
            svc.namespace("unknown")

    def test_default_namespace_with_single(self) -> None:
        svc = ConfigService()
        ns = StaticConfigNamespace({})
        svc.register_namespace("appConfig", ns)
        assert svc.default_namespace() is ns

    def test_resources_does_not_count_towards_the_choice(self) -> None:
        svc = ConfigService()
        ns = StaticConfigNamespace({"key": "val"})
        svc.register_namespace("resources", StaticConfigNamespace({}))
        svc.register_namespace("appConfig", ns)

        assert svc.default_namespace() is ns

    def test_default_namespace_none_with_multiple(self) -> None:
        svc = ConfigService()
        svc.register_namespace("appConfig", StaticConfigNamespace({}))
        svc.register_namespace("secrets", StaticConfigNamespace({}))
        assert svc.default_namespace() is None

    def test_default_namespace_none_with_only_resources(self) -> None:
        svc = ConfigService()
        svc.register_namespace("resources", StaticConfigNamespace({}))
        assert svc.default_namespace() is None

    def test_namespace_names(self) -> None:
        svc = ConfigService()
        svc.register_namespace("b", StaticConfigNamespace({}))
        svc.register_namespace("a", StaticConfigNamespace({}))
        assert svc.namespace_names == ["a", "b"]

    async def test_reads_through_to_the_single_namespace(self) -> None:
        svc = ConfigService()
        svc.register_namespace("resources", StaticConfigNamespace({"wrong": "store"}))
        svc.register_namespace("appConfig", StaticConfigNamespace({"host": "localhost"}))

        assert await svc.get("host") == "localhost"
        assert await svc.get_or_throw("host") == "localhost"
        assert await svc.get_all() == {"host": "localhost"}

    async def test_refuses_to_guess_between_several_namespaces(self) -> None:
        svc = ConfigService()
        svc.register_namespace("appConfig", StaticConfigNamespace({}))
        svc.register_namespace("billing", StaticConfigNamespace({}))

        with pytest.raises(KeyError, match="Multiple config namespaces registered"):
            await svc.get("host")

    async def test_reading_with_no_namespace_says_so(self) -> None:
        svc = ConfigService()

        with pytest.raises(KeyError, match="No config namespace registered"):
            await svc.get("host")

    async def test_parse_reads_the_single_namespace(self) -> None:
        svc = ConfigService()
        svc.register_namespace("resources", StaticConfigNamespace({}))
        svc.register_namespace(
            "appConfig",
            StaticConfigNamespace({"APP_NAME": "orders"}),
        )

        assert (await svc.parse(_AppConfig)).APP_NAME == "orders"
