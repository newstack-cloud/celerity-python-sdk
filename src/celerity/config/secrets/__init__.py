"""Reading credentials a config namespace refers to rather than contains."""

from celerity.config.secrets.aws import AwsSecretsManagerResolver
from celerity.config.secrets.resolve import resolve_secret_resolver
from celerity.config.secrets.types import SecretResolver

__all__ = [
    "AwsSecretsManagerResolver",
    "SecretResolver",
    "resolve_secret_resolver",
]
