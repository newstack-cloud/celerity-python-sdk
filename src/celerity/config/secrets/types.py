"""The contract a secret resolver satisfies, whichever cloud it reads from."""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class SecretResolver(Protocol):
    """Reads a credential that a config namespace refers to rather than contains.

    Connection details for a cache or a database are published to the resources
    namespace as ordinary parameters, but the credential itself stays in the
    secret store that owns it and the namespace carries only a reference.
    Copying the value into the namespace would leave a second copy of something
    that rotates on a schedule the application does not control, and the copy
    would go stale silently — surfacing much later as an authentication failure
    with nothing to connect it to.

    This differs from a config backend, which reads a store holding a whole
    namespace of config values. A resolver reads one secret holding one
    credential, either as a bare string or as a small object of fields.

    Resource packages take a resolver rather than reaching for a store directly,
    so that resolving ``myCache_authTokenSecretId`` stays the same operation
    whichever cloud the application is deployed to.
    """

    async def get_string(self, ref: str) -> str:
        """Fetch a secret whose value is a single credential string."""
        ...

    async def get_fields(self, ref: str) -> dict[str, str]:
        """Fetch a secret holding an object of credential fields."""
        ...
