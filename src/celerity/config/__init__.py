"""Configuration service and backends."""

from celerity.config.params import (
    ConfigParam,
    ConfigResource,
    config_namespace_token,
    get_config_namespace,
    get_config_service,
)
from celerity.config.secrets import (
    AwsSecretsManagerResolver,
    SecretResolver,
    resolve_secret_resolver,
)
from celerity.config.service import (
    CONFIG_SERVICE_TOKEN,
    DEFAULT_NAMESPACE,
    REGION_SUFFIX,
    RESOURCE_CONFIG_NAMESPACE,
    ConfigNamespace,
    ConfigNamespaceImpl,
    ConfigService,
    StaticConfigNamespace,
)

__all__ = [
    "CONFIG_SERVICE_TOKEN",
    "DEFAULT_NAMESPACE",
    "REGION_SUFFIX",
    "RESOURCE_CONFIG_NAMESPACE",
    "AwsSecretsManagerResolver",
    "ConfigNamespace",
    "ConfigNamespaceImpl",
    "ConfigParam",
    "ConfigResource",
    "ConfigService",
    "SecretResolver",
    "StaticConfigNamespace",
    "config_namespace_token",
    "get_config_namespace",
    "get_config_service",
    "resolve_secret_resolver",
]
