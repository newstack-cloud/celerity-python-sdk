"""Reading single-credential secrets from AWS Secrets Manager."""

from __future__ import annotations

import json
import logging

logger = logging.getLogger("celerity.config")


class AwsSecretsManagerResolver:
    """Reads single-credential secrets from AWS Secrets Manager."""

    async def get_string(self, ref: str) -> str:
        # aioboto3 is an optional extra, so it is imported on first use rather
        # than at module load.
        import aioboto3

        session = aioboto3.Session()
        async with session.client("secretsmanager") as client:
            response = await client.get_secret_value(SecretId=ref)

        secret_string = response.get("SecretString")
        if not secret_string:
            raise ValueError(f"secret {ref} has no string value")

        logger.debug("secret-reference: read credential from %s", ref)
        return str(secret_string)

    async def get_fields(self, ref: str) -> dict[str, str]:
        raw = await self.get_string(ref)

        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, TypeError) as err:
            raise ValueError(f"secret {ref} is not a JSON object of credential fields") from err

        if not isinstance(data, dict):
            raise ValueError(f"secret {ref} is not a JSON object of credential fields")

        return {k: str(v) for k, v in data.items()}
