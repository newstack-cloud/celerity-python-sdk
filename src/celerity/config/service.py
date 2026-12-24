"""ConfigService and ConfigNamespace ABCs."""

from __future__ import annotations

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, TypeVar

if TYPE_CHECKING:
    from celerity.config.backends.types import ConfigBackend

logger = logging.getLogger("celerity.config")

CONFIG_SERVICE_TOKEN = "ConfigService"
"""DI token for the ConfigService."""

RESOURCE_CONFIG_NAMESPACE = "resources"
"""Well-known namespace containing deploy-time infrastructure identifiers.

Described by the deployment rather than declared by the blueprint: the
blueprint names a bucket, and what the bucket is actually called is decided
when it is created. It is registered from
``CELERITY_CONFIG_RESOURCES_STORE_ID`` like any other named store, and does
not count towards the namespace :meth:`ConfigService.get` reads without
being told which one to use.
"""

REGION_SUFFIX = "_region"
"""Suffix the deployment records a resource's region under.

Absent for everything the deployment created for this application, which is
where the application is, so an absent value means the application's own
region rather than a failure. Written for a resource the blueprint declares
as external, which may be somewhere else, and for a bucket it is the only
place the region can come from: an S3 bucket ARN has no region segment.

The suffix is the deploy engine's rather than this SDK's. It writes one
shape for every language, alongside the ``_host``, ``_port`` and
``_authMode`` a cache and a database read.
"""

DEFAULT_NAMESPACE = "default"
"""What a store described without a name is registered as.

An application does not normally have only one store. The deploy engine
describes the resources store alongside whatever the blueprint declares, so
the ordinary shape is two: :data:`RESOURCE_CONFIG_NAMESPACE`, holding the
identifiers of deployed infrastructure, and one the application declared and
reads.
"""

_ModelT = TypeVar("_ModelT")


class ConfigNamespace(ABC):
    """A namespace within the configuration store.

    Each namespace maps string keys to string values. The "resources"
    namespace contains infrastructure identifiers for all resource types
    (e.g., ``ordersDb_host``, ``appCache_port``).
    """

    @abstractmethod
    async def get(self, key: str) -> str | None:
        """Get a config value by key, or ``None`` if not set."""

    @abstractmethod
    async def get_or_throw(self, key: str) -> str:
        """Get a config value by key, raising if not found.

        Raises:
            KeyError: If the key is not found.
        """

    @abstractmethod
    async def get_all(self) -> dict[str, str]:
        """Get all key-value pairs in this namespace."""

    async def parse(self, model: type[_ModelT]) -> _ModelT:
        """Validate the whole namespace into a model.

        Reads the namespace and validates it on every call, so a model built
        this way reflects the values as they are now rather than as they were
        when the application started. Injecting a model through
        ``Annotated[Model, ConfigParam(...)]`` cannot do that -- the class
        holding it is constructed once -- so a handler that must see a rotated
        value calls this instead.

        Args:
            model: A Pydantic model, or any class with ``model_validate``.
        """
        data = await self.get_all()
        validate = getattr(model, "model_validate", None)
        if validate is None:
            msg = f"{model.__name__} cannot validate config: no model_validate method"
            raise TypeError(msg)
        result: _ModelT = validate(data)
        return result


class StaticConfigNamespace(ConfigNamespace):
    """In-memory config namespace backed by a dict.

    What a test builds, and what the local test harness serves values it has
    already read. A deployed application uses :class:`ConfigNamespaceImpl`,
    which reads a store and re-reads it as values go stale.
    """

    def __init__(self, data: dict[str, str] | None = None) -> None:
        self._data: dict[str, str] = data or {}

    async def get(self, key: str) -> str | None:
        return self._data.get(key)

    async def get_or_throw(self, key: str) -> str:
        value = self._data.get(key)
        if value is None:
            msg = f"Config key not found: {key}"
            raise KeyError(msg)
        return value

    async def get_all(self) -> dict[str, str]:
        return dict(self._data)

    def set_data(self, data: dict[str, str]) -> None:
        """Replace the backing data."""
        self._data = data


class ConfigNamespaceImpl(ConfigNamespace):
    """A namespace reading one store through a backend.

    Lazy -- the store is read on the first value asked for, so an application
    declaring config it never reads pays nothing, and a cold start is not
    spent on a store this invocation does not touch.

    The values are then held until they go stale, at which point the read that
    finds them stale is the one that waits for the re-read: a caller is never
    handed values that have already been judged too old. Refreshing behind that
    caller instead would hand it the values it had just decided were too old,
    and leave the read to finish whenever -- a serverless execution environment
    is frozen once a handler returns, so work started on its way out resumes
    inside some later invocation or not at all, which is a poor way to bound
    how old a value can be.

    Without a refresh interval the store is read once and held for the life of
    the process, which for a serverless function means for the life of the
    execution environment: a rotated secret would not be picked up until that
    environment was recycled.
    """

    def __init__(
        self,
        backend: ConfigBackend,
        store_id: str,
        refresh_interval_ms: int | None = None,
        prefix: str | None = None,
    ) -> None:
        self._backend = backend
        self._store_id = store_id
        self._refresh_interval_ms = refresh_interval_ms
        self._prefix = prefix
        self._values: dict[str, str] | None = None
        # When the store was last read, successfully or not.
        self._checked_at: float = 0.0
        self._lock = asyncio.Lock()

    async def get(self, key: str) -> str | None:
        values = await self._ensure_loaded()
        return values.get(key)

    async def get_or_throw(self, key: str) -> str:
        value = await self.get(key)
        if value is None:
            msg = f"Config key not found: {key}"
            raise KeyError(msg)
        return value

    async def get_all(self) -> dict[str, str]:
        values = await self._ensure_loaded()
        # Copied, so that a caller cannot change what the next read sees.
        return dict(values)

    async def _ensure_loaded(self) -> dict[str, str]:
        if self._values is not None and not self._is_stale():
            return self._values

        # One reader pays for one read per interval: callers arriving while a
        # read is in flight wait on that one rather than each starting their own.
        async with self._lock:
            # Re-checked under the lock, since the reader that held it may have
            # just refreshed these values.
            if self._values is not None and not self._is_stale():
                return self._values
            return await self._read()

    def _is_stale(self) -> bool:
        """Whether the values are older than the deployment asked them to be.

        No refresh interval holds them for the life of the process, which is
        what a backend that caches for itself gets.
        """
        if not self._refresh_interval_ms:
            return False
        elapsed_ms = (time.monotonic() - self._checked_at) * 1000
        return elapsed_ms >= self._refresh_interval_ms

    async def _read(self) -> dict[str, str]:
        """Read the store, serving what is already held if the read fails."""
        try:
            values = self._apply_prefix(await self._backend.fetch(self._store_id))
        except Exception:
            if self._values is None:
                raise
            # Values that are stale are worth more than none, and a store that
            # is briefly unreachable should not take an application down with it.
            logger.warning(
                "config: could not re-read %s, serving the values already held",
                self._store_id,
                exc_info=True,
            )
            return self._values
        finally:
            # Recorded whether or not the read worked, so a store that is
            # refusing requests is retried once an interval rather than on
            # every read.
            self._checked_at = time.monotonic()

        self._values = values
        logger.debug("config: %s: %d keys loaded", self._store_id, len(values))
        return values

    def _apply_prefix(self, values: dict[str, str]) -> dict[str, str]:
        """Serve only the keys under the prefix, with the prefix removed.

        A store shared between several applications, which a parameter store
        commonly is, keeps each one's values under its own path. The handler
        asks for ``timeout`` rather than ``orders/timeout``.
        """
        if not self._prefix:
            return values

        prefix = f"{self._prefix}/"
        return {
            key.removeprefix(prefix): value
            for key, value in values.items()
            if key.startswith(prefix)
        }


class ConfigService:
    """Provides access to named configuration namespaces.

    Namespaces are registered at init time by the ConfigLayer.
    The ``"resources"`` namespace is present whenever the deployment
    described a resources store.
    """

    def __init__(self) -> None:
        self._namespaces: dict[str, ConfigNamespace] = {}

    def register_namespace(self, name: str, ns: ConfigNamespace) -> None:
        """Register a namespace, replacing one already there."""
        self._namespaces[name] = ns

    def namespace(self, name: str) -> ConfigNamespace:
        """Get a namespace by name.

        Raises:
            KeyError: If the namespace is not registered.
        """
        ns = self._namespaces.get(name)
        if ns is None:
            registered = ", ".join(self.namespace_names) or "none"
            msg = f"Config namespace not found: {name} (registered: {registered})"
            raise KeyError(msg)
        return ns

    def default_namespace(self) -> ConfigNamespace | None:
        """The application's single namespace, or ``None`` where there is not one."""
        try:
            return self._only()
        except KeyError:
            return None

    @property
    def namespace_names(self) -> list[str]:
        """List registered namespace names, sorted."""
        return sorted(self._namespaces)

    async def get(self, key: str) -> str | None:
        """Get a value from the one namespace the application declared."""
        return await self._only().get(key)

    async def get_or_throw(self, key: str) -> str:
        """Get a value from the one namespace the application declared.

        Raises:
            KeyError: If the key is not found, or the namespace cannot be chosen.
        """
        return await self._only().get_or_throw(key)

    async def get_all(self) -> dict[str, str]:
        """Get every value in the one namespace the application declared."""
        return await self._only().get_all()

    async def parse(self, model: type[_ModelT]) -> _ModelT:
        """Validate the one namespace the application declared into a model."""
        return await self._only().parse(model)

    def _only(self) -> ConfigNamespace:
        """The application's single namespace, refusing to guess between several.

        Reading from whichever happened to be registered first would be a value
        from the wrong store, which is worse than being told to name one: the
        application would run, and read something plausible.

        The resources namespace does not count towards the choice, which is
        what makes the ordinary two-store shape read as one. It is described by
        the deploy engine rather than declared by the blueprint, so an
        application with a single celerity/config resource still has exactly
        one store of its own.

        Raises:
            KeyError: If there is no such namespace, or more than one.
        """
        names = [name for name in self._namespaces if name != RESOURCE_CONFIG_NAMESPACE]

        if not names:
            registered = ", ".join(self.namespace_names) or "none"
            msg = f"No config namespace registered (registered: {registered})"
            raise KeyError(msg)

        if len(names) > 1:
            msg = (
                "Multiple config namespaces registered "
                f"({', '.join(sorted(names))}); "
                "use config_service.namespace(name) to choose one"
            )
            raise KeyError(msg)

        return self._namespaces[names[0]]
