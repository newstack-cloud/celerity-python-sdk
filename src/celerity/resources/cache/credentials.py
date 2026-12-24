"""Cache credential resolution from config store."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from celerity.config.secrets import resolve_secret_resolver
from celerity.resources._common import Platform, detect_platform
from celerity.resources.cache.errors import CacheError

if TYPE_CHECKING:
    from celerity.config.service import ConfigNamespace


@runtime_checkable
class CacheTokenProvider(Protocol):
    """Protocol for platform-specific IAM token providers.

    Implementations generate short-lived authentication tokens
    for managed Redis/Valkey services (e.g. ElastiCache SigV4,
    Memorystore OAuth2, Azure Entra ID).
    """

    async def get_token(self) -> str: ...


@dataclass
class CacheConnectionInfo:
    """Parsed connection parameters for a cache resource."""

    host: str
    port: int
    tls: bool
    cluster_mode: bool
    auth_mode: str
    user: str | None
    key_prefix: str


@dataclass
class CachePasswordAuth:
    """Password-based authentication credentials."""

    password: str | None


@dataclass
class CacheIamAuth:
    """IAM-based authentication via a token provider."""

    token_provider: CacheTokenProvider


@dataclass(frozen=True)
class CacheCredentials:
    """Connection details for creating your own Redis client.

    This is how the capabilities outside the portable contract are reached:
    pub/sub, streams, ``WATCH``-based check-and-set, Lua scripting, pipelining,
    geo commands, HyperLogLog and bitmaps.

    Using it means application code may need changes when switching between
    single-instance and cluster mode, since a cluster needs a cluster-aware
    client.  That is the trade: the SDK's own operations route themselves, and a
    client you build does not.
    """

    connection: CacheConnectionInfo
    auth: CachePasswordAuth | CacheIamAuth

    async def password(self) -> str | None:
        """The password to connect with, minting a fresh one where the platform
        authenticates with a signed identity token rather than a stored secret.

        A token is short-lived, so this is called per connection rather than
        once: the execution environment holding the pool outlives it.
        """
        if isinstance(self.auth, CacheIamAuth):
            return await self.auth.token_provider.get_token()
        return self.auth.password


async def resolve_cache_credentials(
    config_namespace: ConfigNamespace,
    config_key: str,
) -> tuple[CacheConnectionInfo, CachePasswordAuth | CacheIamAuth]:
    """Resolve connection info and auth from config keys.

    Config keys read::

        {configKey}_host        (required)
        {configKey}_port        (default 6379)
        {configKey}_authMode    ("password" | "iam", default "password")
        {configKey}_tls         (default "true")
        {configKey}_clusterMode (default "false")
        {configKey}_user        (where the platform authenticates as one)
        {configKey}_keyPrefix   (default "")
        {configKey}_authToken   (password mode)
        {configKey}_authTokenSecretId
                                (password mode, a reference to the secret
                                 holding a generated token)
    """
    host = await config_namespace.get(f"{config_key}_host")
    if not host:
        raise CacheError(f"Missing required config key: {config_key}_host")

    port_str = await config_namespace.get(f"{config_key}_port")
    port = int(port_str) if port_str else 6379

    auth_mode = await config_namespace.get(f"{config_key}_authMode") or "password"
    tls_str = await config_namespace.get(f"{config_key}_tls")
    tls = (tls_str or "true").lower() != "false"
    cluster_mode_str = await config_namespace.get(f"{config_key}_clusterMode")
    cluster_mode = (cluster_mode_str or "false").lower() == "true"
    user = await config_namespace.get(f"{config_key}_user")
    key_prefix = await config_namespace.get(f"{config_key}_keyPrefix") or ""

    if auth_mode == "iam":
        tls = True  # IAM always requires TLS

    info = CacheConnectionInfo(
        host=host,
        port=port,
        tls=tls,
        cluster_mode=cluster_mode,
        auth_mode=auth_mode,
        user=user,
        key_prefix=key_prefix,
    )

    if auth_mode == "iam":
        token_provider = await _resolve_iam_token_provider(
            platform=detect_platform(),
            config_namespace=config_namespace,
            config_key=config_key,
            host=host,
            user=user,
        )
        return info, CacheIamAuth(token_provider=token_provider)

    password = await _resolve_auth_token(config_namespace, config_key, detect_platform())
    return info, CachePasswordAuth(password=password)


async def _resolve_auth_token(
    config_namespace: ConfigNamespace,
    config_key: str,
    platform: Platform,
) -> str | None:
    """The AUTH token, from wherever this environment keeps it.

    Local development seeds the literal into the namespace, because the value is
    a fixed constant nobody needs to protect. A deployed cache has a generated
    token living in a secret store, and the namespace carries a reference to it:
    the token can rotate, and a copy sitting in the parameter store would keep
    working right up until it silently did not.

    Which store holds it is the resolver's business, not this function's — here
    a reference is an opaque id handed to whoever knows how to read it.

    Absent entirely is not an error — a local cache with no auth configured is
    legitimate, and the client connects without a password.
    """
    literal = await config_namespace.get(f"{config_key}_authToken")
    if literal:
        return literal

    secret_id = await config_namespace.get(f"{config_key}_authTokenSecretId")
    if not secret_id:
        return None

    secrets = resolve_secret_resolver(platform)
    if secrets is None:
        raise CacheError(
            f"{config_key}_authTokenSecretId refers to a secret, but no secret "
            f"store is configured for platform {platform!r}"
        )

    try:
        return await secrets.get_string(secret_id)
    except Exception as err:
        raise CacheError(
            f'reading the AUTH token for "{config_key}" from {secret_id}: {err}'
        ) from err


async def _resolve_iam_token_provider(
    *,
    platform: Platform,
    config_namespace: ConfigNamespace,
    config_key: str,
    host: str,
    user: str | None,
) -> CacheTokenProvider:
    """Create a platform-specific IAM token provider.

    Each cloud platform uses a different mechanism to authenticate with managed
    Redis/Valkey services:

    - **AWS**: SigV4 presigned URL for ElastiCache
    - **GCP**: (v1) OAuth2 access token for Memorystore
    - **Azure**: (v1) Entra ID token for Azure Cache for Redis

    The namespace is handed over rather than a fixed set of values, so each
    provider reads the keys only it needs. What a token is signed with differs
    by platform: a region and an RBAC user on AWS, an object id and a scope on
    Azure, neither on GCP where the token is the whole credential. Naming those
    here would put one platform's requirements in the path every platform takes.

    Raises:
        CacheError: If the current platform does not support IAM auth.
    """
    if platform == "aws":
        from celerity.resources.cache.providers.redis.iam.elasticache_token import (
            create_elasticache_token_provider,
        )

        return await create_elasticache_token_provider(
            config_namespace=config_namespace,
            config_key=config_key,
            host=host,
            user=user,
        )

    raise CacheError(
        f"IAM auth is not supported on platform {platform!r}. Supported platforms: aws"
    )
