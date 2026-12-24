"""Choosing the secret resolver for the platform the application runs on."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from celerity.config.secrets.aws import AwsSecretsManagerResolver

if TYPE_CHECKING:  # pragma: no cover
    from celerity.config.secrets.types import SecretResolver
    from celerity.resources._common import Platform

logger = logging.getLogger("celerity.config")


def resolve_secret_resolver(platform: Platform) -> SecretResolver | None:
    """The secret resolver for the platform the application is deployed to.

    One resolver per platform, which is why these are filed by platform rather
    than by store the way config backends are: AWS alone has three of those,
    chosen by how the namespace is stored, where a credential reference has one
    answer per cloud.

    Returns ``None`` where the platform has no secret store wired up — local
    development, most obviously, where credentials are seeded as literals and a
    reference should never appear. Callers treat a reference they cannot resolve
    as a configuration error and say so in terms of the resource it belongs to.
    """
    resolver: SecretResolver | None = None
    if platform == "aws":
        resolver = AwsSecretsManagerResolver()
    # v1: "gcp" -> Google Cloud Secret Manager, "azure" -> Azure Key Vault.

    logger.debug(
        "secret-reference: platform=%s resolver=%s",
        platform,
        type(resolver).__name__ if resolver else "none",
    )
    return resolver
