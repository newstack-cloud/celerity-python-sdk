"""ConfigLayer system layer."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from celerity.config.backends.empty import EmptyConfigBackend
from celerity.config.params import config_namespace_token
from celerity.config.service import (
    CONFIG_SERVICE_TOKEN,
    DEFAULT_NAMESPACE,
    ConfigNamespaceImpl,
    ConfigService,
)
from celerity.di.dependency_tokens import pending_parsed_configs
from celerity.resources._common import detect_platform, detect_runtime_mode
from celerity.types.container import FactoryProvider
from celerity.types.layer import CelerityLayer

if TYPE_CHECKING:
    from collections.abc import Mapping

    from celerity.config.backends.types import ConfigBackend

logger = logging.getLogger("celerity.config")

STORE_ID_ENV_VAR = "CELERITY_CONFIG_STORE_ID"
"""Names the store of an application with one, which is registered as
``default``."""

STORE_KIND_ENV_VAR = "CELERITY_CONFIG_STORE_KIND"
"""How the unnamed store holds its values."""

REFRESH_ENV_VAR = "CELERITY_CONFIG_REFRESH_INTERVAL_MS"
"""How long values are held before being read again, in milliseconds.

Zero, or anything that is not a positive number, holds them for the life of
the process.
"""

DEFAULT_REFRESH_INTERVAL_MS = 30_000
"""How long values are held in memory before re-reading the store.

A store is read once and then held, so without this a rotated secret would
not be picked up until the execution environment was recycled, which for a
warm serverless function can be hours.
"""

DEFAULT_STORE_KIND = "secrets-manager"

_NAMESPACE_PREFIX = "CELERITY_CONFIG_"
_STORE_ID_SUFFIX = "_STORE_ID"
_STORE_KIND_SUFFIX = "_STORE_KIND"
_STORE_PREFIX_SUFFIX = "_STORE_PREFIX"
_NAMESPACE_SUFFIX = "_NAMESPACE"


@dataclass(frozen=True)
class DiscoveredStore:
    """A config store the deployment described."""

    name: str
    store_id: str
    kind: str
    prefix: str | None


class ConfigLayer(CelerityLayer):
    """System layer that initialises ConfigService.

    Reads config store settings from environment variables the deploy engine
    sets:

    - ``CELERITY_CONFIG_STORE_ID`` -- a store described without a name,
      registered as ``default``
    - ``CELERITY_CONFIG_<NS>_STORE_ID`` -- a named store, with
      ``_STORE_KIND``, ``_STORE_PREFIX`` and ``_NAMESPACE`` alongside it.
      The resources namespace is described this way, as
      ``CELERITY_CONFIG_RESOURCES_STORE_ID``.
    - ``CELERITY_CONFIG_REFRESH_INTERVAL_MS`` -- how long values are held

    No store is read here. Each is read on the first value asked for, so an
    application declaring config it never reads pays nothing, and a cold start
    is not spent on a store this invocation does not touch.

    Registers ``ConfigService`` in the DI container under
    ``CONFIG_SERVICE_TOKEN``. Runs once (idempotent init).
    """

    def __init__(self) -> None:
        self._initialized = False

    async def handle(self, context: Any, next_handler: Any) -> Any:
        if not self._initialized:
            container = context.container
            await self._init(container)
            self._initialized = True
        return await next_handler()

    async def _init(self, container: Any) -> None:
        config_service = build_config_service(os.environ)

        container.register_value(CONFIG_SERVICE_TOKEN, config_service)

        # Register each namespace under its own DI token for handler injection.
        for ns_name in config_service.namespace_names:
            registered_ns = config_service.namespace(ns_name)
            container.register_value(config_namespace_token(ns_name), registered_ns)

        # Register a resolve hook for parsed config models.
        # The parsed config tokens (e.g. celerity:config:appConfig:parsed:AppConfig)
        # are discovered lazily when the container first constructs a class that
        # uses Annotated[Model, ConfigParam(...)]. At that point pending_parsed_configs
        # has been populated, so the hook registers the factory just-in-time.
        container.add_resolve_hook(_parsed_config_resolve_hook)


def build_config_service(env: Mapping[str, str]) -> ConfigService:
    """Build the service the deployment described.

    An application whose deployment described no store gets a service with no
    namespaces rather than an error. Asking it for a value then says that the
    application declares no celerity/config resource, which is true and more
    useful than a failure at startup for configuration nothing may read.
    """
    service = ConfigService()
    platform = detect_platform()
    runtime_mode = detect_runtime_mode()
    refresh_interval_ms = resolve_refresh_interval(env)

    for store in discover_stores(env):
        backend = _resolve_backend(platform, store.kind, runtime_mode)
        # A backend that holds values between reads is left alone: refreshing
        # on top of one re-reads its cache rather than the store.
        interval = None if backend.caching else refresh_interval_ms
        service.register_namespace(
            store.name,
            ConfigNamespaceImpl(backend, store.store_id, interval, store.prefix),
        )
        logger.debug(
            "config: namespace %s -> store %s (%s/%s, refresh=%s)",
            store.name,
            store.store_id,
            platform,
            store.kind,
            f"{interval}ms" if interval else "disabled",
        )

    if not service.namespace_names:
        logger.debug("config: no config stores described, no namespaces registered")

    return service


def discover_stores(env: Mapping[str, str]) -> list[DiscoveredStore]:
    """Read the stores the deployment described out of the environment.

    Both forms, together. An application's own store may be described without
    a name, in which case it is registered as ``default``, and the deploy
    engine describes the resources store under its name whatever the
    application does: reading only one form would drop the other, and dropping
    the resources store leaves every resource handle unable to resolve the
    thing it names.
    """
    stores: list[DiscoveredStore] = []

    unnamed_store_id = env.get(STORE_ID_ENV_VAR)
    if unnamed_store_id:
        stores.append(
            DiscoveredStore(
                name=DEFAULT_NAMESPACE,
                store_id=unnamed_store_id,
                kind=env.get(STORE_KIND_ENV_VAR) or DEFAULT_STORE_KIND,
                prefix=None,
            )
        )

    for name, value in env.items():
        key = _named_store_key(name)
        if key is None or not value:
            continue

        prefix = env.get(f"{_NAMESPACE_PREFIX}{key}{_STORE_PREFIX_SUFFIX}")
        # NAMESPACE carries the name as authored: env var names are upper-cased
        # and stripped, so "appConfig" reaches us as "APPCONFIG" and lowercasing
        # is the only guess available, which registers a namespace under a name
        # no handler asks for. It falls back to the store prefix, and then to
        # the key itself, so a deployment that says only where the values are
        # still produces a namespace with a usable name.
        stores.append(
            DiscoveredStore(
                name=env.get(f"{_NAMESPACE_PREFIX}{key}{_NAMESPACE_SUFFIX}")
                or prefix
                or key.lower(),
                store_id=value,
                kind=env.get(f"{_NAMESPACE_PREFIX}{key}{_STORE_KIND_SUFFIX}")
                or env.get(STORE_KIND_ENV_VAR)
                or DEFAULT_STORE_KIND,
                prefix=prefix,
            )
        )

    # Sorted so that a service is built the same way every time, whatever
    # order the environment happens to be in.
    return sorted(stores, key=lambda store: store.name)


def _named_store_key(env_var_name: str) -> str | None:
    """The name a store was described under, from the variable holding its id.

    ``CELERITY_CONFIG_ORDERS_STORE_ID`` -> ``ORDERS``.
    """
    if not env_var_name.startswith(_NAMESPACE_PREFIX):
        return None
    if not env_var_name.endswith(_STORE_ID_SUFFIX):
        return None

    key = env_var_name[len(_NAMESPACE_PREFIX) : -len(_STORE_ID_SUFFIX)]
    # CELERITY_CONFIG_STORE_ID is the unnamed store, handled separately, and
    # would otherwise be read as a store named "STORE".
    if not key or key == "STORE":
        return None

    return key


def resolve_refresh_interval(env: Mapping[str, str]) -> int | None:
    """How long values are held before being read again, in milliseconds.

    ``None`` disables refreshing, which a deployment asks for by saying so. A
    backend that caches for itself is exempted separately, through
    ``ConfigBackend.caching``, rather than by this module knowing which
    platforms cache and when.
    """
    raw = env.get(REFRESH_ENV_VAR)
    if raw is None:
        return DEFAULT_REFRESH_INTERVAL_MS

    try:
        interval_ms = int(raw)
    except ValueError:
        logger.warning(
            "config: %s is not a number (%r), holding values for the life of the process",
            REFRESH_ENV_VAR,
            raw,
        )
        return None

    return interval_ms if interval_ms > 0 else None


def _parsed_config_resolve_hook(token: Any, container: Any) -> bool:
    """Just-in-time factory registration for parsed config tokens.

    Called by the container when a token has no provider. If the token
    matches a pending parsed config entry, registers a FactoryProvider
    and returns ``True`` so the container retries resolution.

    The model is validated once, when the class holding it is constructed,
    and that class is a singleton: an injected model is a snapshot taken at
    first construction and does not follow a refreshed namespace. A handler
    that must see a rotated value calls ``await namespace.parse(Model)``,
    which re-reads and re-validates on every call.
    """
    if not isinstance(token, str) or ":parsed:" not in token:
        return False

    for ns_token, model_type in pending_parsed_configs:
        parsed_token = f"{ns_token}:parsed:{model_type.__qualname__}"
        if parsed_token != token:
            continue

        async def _factory(ns: Any, model: type = model_type) -> Any:
            return await ns.parse(model)

        container.register(
            parsed_token,
            FactoryProvider(use_factory=_factory, inject=[ns_token]),
        )
        logger.debug("config: registered parsed model %s for %s", model_type.__name__, ns_token)
        return True

    return False


def _resolve_backend(
    platform: str,
    store_kind: str,
    runtime_mode: str,
) -> ConfigBackend:
    """Select the config backend based on platform and store kind."""
    if platform == "local":
        from celerity.config.backends.local import LocalConfigBackend

        return LocalConfigBackend()

    if platform == "aws":
        if store_kind == "parameter-store":
            from celerity.config.backends.aws.parameter_store import (
                AwsParameterStoreBackend,
            )

            return AwsParameterStoreBackend()

        # secrets-manager (default for AWS)
        if runtime_mode == "functions" and os.environ.get(
            "PARAMETERS_SECRETS_EXTENSION_HTTP_PORT",
        ):
            from celerity.config.backends.aws.lambda_extension import (
                AwsLambdaExtensionBackend,
            )

            return AwsLambdaExtensionBackend()

        from celerity.config.backends.aws.secrets_manager import (
            AwsSecretsManagerBackend,
        )

        return AwsSecretsManagerBackend()

    return EmptyConfigBackend()
