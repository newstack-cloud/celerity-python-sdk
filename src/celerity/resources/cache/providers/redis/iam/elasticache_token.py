"""ElastiCache IAM authentication token provider."""

from __future__ import annotations

import os
import time
from typing import Any

from celerity.resources.cache.errors import CacheError


class ElastiCacheTokenProvider:
    """Generates SigV4 presigned tokens for ElastiCache IAM auth.

    Creates a presigned GET request to::

        https://{cache_id}/?Action=connect&User={user_id}

    Tokens are valid for 15 minutes.  Cached for ~14 minutes to
    ensure refresh before expiry.
    """

    _TOKEN_TTL_SECONDS = 15 * 60
    _REFRESH_BUFFER_SECONDS = 60

    def __init__(self, cache_id: str, user_id: str, region: str | None = None) -> None:
        self._cache_id = cache_id
        self._user_id = user_id
        self._region = region or _region_from_environment()
        self._cached_token: str | None = None
        self._token_expiry: float = 0.0

    async def get_token(self) -> str:
        """Return a fresh or cached IAM auth token."""
        now = time.monotonic()
        if self._cached_token and now < self._token_expiry:
            return self._cached_token

        token = self._generate_token()
        self._cached_token = token
        self._token_expiry = now + self._TOKEN_TTL_SECONDS - self._REFRESH_BUFFER_SECONDS
        return token

    def _generate_token(self) -> str:
        """Generate a new SigV4 presigned token using botocore."""
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest
        from botocore.session import Session

        session = Session()
        resolved = session.get_credentials()
        if resolved is None:
            raise RuntimeError("No AWS credentials found for ElastiCache IAM auth")
        credentials = resolved.get_frozen_credentials()

        url = f"https://{self._cache_id}/?Action=connect&User={self._user_id}"
        request = AWSRequest(method="GET", url=url)
        SigV4Auth(credentials, "elasticache", self._region).add_auth(request)

        # The signed URL (with auth in query string) is the token.
        return request.url or ""


def _region_from_environment() -> str:
    """The region to sign a connection token in, from the running environment.

    Config may name one, and where it does that wins. Where it does not, this is
    the answer: the region is settled at deploy rather than when the blueprint
    is transformed, so nothing writes it into the resources namespace, and
    Lambda sets ``AWS_REGION`` in every execution environment.

    A token signed for the wrong region is rejected at connect with an error
    that says nothing about the region, so failing here names what is missing.
    """
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if not region:
        raise CacheError(
            "IAM auth needs the region to sign a connection token in, and neither the "
            "cache's _region config key nor AWS_REGION is set"
        )
    return region


async def create_elasticache_token_provider(
    *,
    config_namespace: Any,
    config_key: str,
    host: str,
    user: str | None,
) -> ElastiCacheTokenProvider:
    """Build a provider that signs ElastiCache connection tokens.

    Both of the things a SigV4 token needs beyond the endpoint — the RBAC user
    it is signed for and the region it is signed in — are read here rather than
    by the generic resolver. Neither is a property every platform has:
    Memorystore has no user, and an Entra token has no region. Asking for them
    here keeps that an AWS concern, and means a cache that cannot supply them
    fails naming ElastiCache rather than naming a config key some other platform
    will never write.
    """
    if not user:
        raise CacheError(
            f"ElastiCache IAM auth needs the RBAC user to sign for, from {config_key}_user"
        )

    region = await config_namespace.get(f"{config_key}_region")
    return ElastiCacheTokenProvider(cache_id=host, user_id=user, region=region)
