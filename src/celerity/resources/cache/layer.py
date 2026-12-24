"""CacheLayer system layer."""

from __future__ import annotations

import contextlib
import logging
from typing import TYPE_CHECKING, Any

from celerity.config.service import CONFIG_SERVICE_TOKEN, RESOURCE_CONFIG_NAMESPACE
from celerity.resources._common import (
    capture_resource_links,
    detect_runtime_mode,
    get_links_of_type,
)
from celerity.resources._tokens import default_token, resource_token
from celerity.resources.cache.config import resolve_connection_config
from celerity.resources.cache.credentials import CacheCredentials, resolve_cache_credentials
from celerity.resources.cache.providers.redis.client import (
    create_redis_cache_client,
)
from celerity.telemetry.helpers import TRACER_TOKEN
from celerity.types.layer import CelerityLayer

if TYPE_CHECKING:
    from celerity.resources.cache.types import CacheClient

logger = logging.getLogger("celerity.cache")


class CacheLayer(CelerityLayer):
    """System layer for cache resources.

    On first request, resolves cache resource links, creates the
    Redis client, and registers per-resource cache handles in the
    DI container.
    """

    def __init__(self) -> None:
        self._initialized = False
        self._clients: list[CacheClient] = []

    async def handle(self, context: Any, next_handler: Any) -> Any:
        if not self._initialized:
            container = context.container
            await self._init(container)
            self._initialized = True
        return await next_handler()

    async def _init(self, container: Any) -> None:
        links = capture_resource_links()
        cache_links = get_links_of_type(links, "cache")
        if not cache_links:
            return

        config_service = await container.resolve(CONFIG_SERVICE_TOKEN)
        resource_config = config_service.namespace(RESOURCE_CONFIG_NAMESPACE)
        runtime_mode = detect_runtime_mode()

        # Resolve tracer if available (registered by TelemetryLayer).
        tracer = None
        with contextlib.suppress(Exception):
            tracer = await container.resolve(TRACER_TOKEN)

        connection_config = resolve_connection_config(runtime_mode)

        # A client per resource. Two linked caches are two managed caches: two
        # endpoints, two sets of credentials and, where one is a cluster and the
        # other is not, two kinds of client. Sharing one connection between them
        # would send an application's writes to whichever was resolved first.
        for resource_name, config_key in cache_links.items():
            await self._init_resource(
                container,
                resource_name,
                config_key,
                resource_config,
                connection_config,
                tracer,
            )

        if len(cache_links) == 1:
            only_name = next(iter(cache_links))
            container.register_value(
                default_token("cache"),
                await container.resolve(resource_token("cache", only_name)),
            )
            container.register_value(
                default_token("cache-credentials"),
                await container.resolve(resource_token("cache-credentials", only_name)),
            )

        logger.debug("cache: registered %d cache resource(s)", len(cache_links))

    async def _init_resource(
        self,
        container: Any,
        resource_name: str,
        config_key: str,
        resource_config: Any,
        connection_config: Any,
        tracer: Any,
    ) -> None:
        connection_info, auth = await resolve_cache_credentials(resource_config, config_key)
        key_prefix = await resource_config.get(f"{config_key}_keyPrefix") or ""

        client = await create_redis_cache_client(
            connection_info, auth, connection_config, tracer=tracer
        )
        self._clients.append(client)

        container.register_value(
            resource_token("cache", resource_name),
            client.cache(resource_name, key_prefix),
        )
        # The same details the SDK connected with, for an application building
        # its own client to reach what the portable contract leaves out.
        container.register_value(
            resource_token("cache-credentials", resource_name),
            CacheCredentials(connection=connection_info, auth=auth),
        )
        logger.debug("cache: registered %s (configKey=%s)", resource_name, config_key)

    async def dispose(self) -> None:
        """Close every connection this layer opened.

        Each is closed even where an earlier one raised, so one cache that
        cannot be reached does not leave the others connected.
        """
        for client in self._clients:
            with contextlib.suppress(Exception):
                await client.close()
        self._clients.clear()
