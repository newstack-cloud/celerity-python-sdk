"""The cache AUTH token when the namespace refers to it rather than holds it."""

from __future__ import annotations

import pytest

from celerity.resources.cache import credentials as credentials_module
from celerity.resources.cache.credentials import CachePasswordAuth, resolve_cache_credentials
from celerity.resources.cache.errors import CacheError

SECRET_ID = "arn:aws:secretsmanager:eu-west-2:1:secret:c-auth"


class FakeConfigNamespace:
    """In-memory config namespace for testing."""

    def __init__(self, data: dict[str, str]) -> None:
        self._data = data

    async def get(self, key: str) -> str | None:
        return self._data.get(key)

    async def get_or_throw(self, key: str) -> str:
        val = self._data.get(key)
        if val is None:
            raise KeyError(key)
        return val

    async def get_all(self) -> dict[str, str]:
        return dict(self._data)


class FakeSecretResolver:
    """Records which secrets were read, without reaching any secret store."""

    def __init__(self, value: str | None = None, error: Exception | None = None) -> None:
        self.reads: list[str] = []
        self._value = value
        self._error = error

    async def get_string(self, ref: str) -> str:
        self.reads.append(ref)
        if self._error:
            raise self._error
        return self._value or ""

    async def get_fields(self, ref: str) -> dict[str, str]:
        raise NotImplementedError


@pytest.fixture
def secrets(monkeypatch: pytest.MonkeyPatch) -> FakeSecretResolver:
    """Stand in for whichever store the platform would resolve to.

    These tests are about which source is consulted and in what order, not about
    talking to any particular cloud.
    """
    resolver = FakeSecretResolver(value="generated-token")
    monkeypatch.setattr(credentials_module, "resolve_secret_resolver", lambda _platform: resolver)
    return resolver


class TestAuthTokenFromSecretReference:
    # How a deployed cache works: the token is generated into the secret store
    # and the namespace holds its id. Writing the value into the parameter store
    # instead would leave a copy that nothing updates when the token rotates.
    @pytest.mark.asyncio
    async def test_fetches_the_token_from_the_referenced_secret(
        self, secrets: FakeSecretResolver
    ) -> None:
        ns = FakeConfigNamespace(
            {
                "myCache_host": "clustercfg.example.cache.amazonaws.com",
                "myCache_authTokenSecretId": SECRET_ID,
            }
        )

        _, auth = await resolve_cache_credentials(ns, "myCache")  # type: ignore[arg-type]

        assert isinstance(auth, CachePasswordAuth)
        assert auth.password == "generated-token"
        assert secrets.reads == [SECRET_ID]

    # Local development seeds the literal, because there the token is a fixed
    # constant. It wins so a local run never reaches for a secret store.
    @pytest.mark.asyncio
    async def test_literal_wins_and_no_secret_is_read(self, secrets: FakeSecretResolver) -> None:
        ns = FakeConfigNamespace(
            {
                "myCache_host": "valkey",
                "myCache_authToken": "local-token",
                "myCache_authTokenSecretId": SECRET_ID,
            }
        )

        _, auth = await resolve_cache_credentials(ns, "myCache")  # type: ignore[arg-type]

        assert isinstance(auth, CachePasswordAuth)
        assert auth.password == "local-token"
        assert secrets.reads == []

    # A local cache with no auth at all is legitimate.
    @pytest.mark.asyncio
    async def test_no_password_when_neither_is_present(self, secrets: FakeSecretResolver) -> None:
        ns = FakeConfigNamespace({"myCache_host": "valkey"})

        _, auth = await resolve_cache_credentials(ns, "myCache")  # type: ignore[arg-type]

        assert isinstance(auth, CachePasswordAuth)
        assert auth.password is None
        assert secrets.reads == []

    # A reference with nowhere to resolve it — config published for a deployed
    # cache but the app running somewhere with no secret store. Connecting
    # without a password would surface much later as an auth failure.
    @pytest.mark.asyncio
    async def test_fails_when_no_store_is_configured_for_the_platform(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CELERITY_PLATFORM", "local")
        ns = FakeConfigNamespace(
            {
                "myCache_host": "clustercfg.example.cache.amazonaws.com",
                "myCache_authTokenSecretId": SECRET_ID,
            }
        )

        with pytest.raises(CacheError, match="no secret store"):
            await resolve_cache_credentials(ns, "myCache")  # type: ignore[arg-type]

    # An unreadable secret is usually a missing IAM grant, and the raw store
    # error says nothing about which cache it belongs to.
    @pytest.mark.asyncio
    async def test_reports_which_cache_and_secret_failed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        resolver = FakeSecretResolver(error=RuntimeError("AccessDeniedException"))
        monkeypatch.setattr(
            credentials_module, "resolve_secret_resolver", lambda _platform: resolver
        )
        ns = FakeConfigNamespace(
            {
                "myCache_host": "clustercfg.example.cache.amazonaws.com",
                "myCache_authTokenSecretId": SECRET_ID,
            }
        )

        with pytest.raises(CacheError) as excinfo:
            await resolve_cache_credentials(ns, "myCache")  # type: ignore[arg-type]

        message = str(excinfo.value)
        assert "myCache" in message
        assert "secret:c-auth" in message
        assert "AccessDeniedException" in message
