"""Config backend ABC."""

from __future__ import annotations

from abc import ABC, abstractmethod


class ConfigBackend(ABC):
    """Backend for fetching configuration data from a store.

    One call returns everything in the store rather than one key, because a
    lot of stores charge per request rather than per value, and a handler
    reading three keys should not pay for three round trips.
    """

    @abstractmethod
    async def fetch(self, store_id: str) -> dict[str, str]:
        """Fetch all key-value pairs from a config store.

        Args:
            store_id: The store identifier (e.g., Parameter Store path,
                Secrets Manager secret ID).

        Returns:
            Dict of config key-value pairs.
        """

    @property
    def caching(self) -> bool:
        """Whether this backend already holds values between reads.

        Refreshing on top of one costs a request to re-read a cache rather
        than the store, so a backend that does its own caching says so and the
        config layer leaves it alone. Whether that applies is the backend's to
        know: on AWS it depends on whether the function runs behind the
        parameters and secrets extension.
        """
        return False
