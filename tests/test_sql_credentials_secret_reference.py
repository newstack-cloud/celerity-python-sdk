"""The application user's password when the namespace refers to it."""

from __future__ import annotations

import json

import pytest

from celerity.resources.sql_database import credentials as credentials_module
from celerity.resources.sql_database.credentials import resolve_database_credentials
from celerity.resources.sql_database.errors import SqlDatabaseError

BASE = {
    "ordersDb_host": "orders.proxy-abc.eu-west-2.rds.amazonaws.com",
    "ordersDb_user": "celerity_app",
    "ordersDb_database": "orders",
    "ordersDb_engine": "postgres",
}

SECRET_ID = "arn:aws:secretsmanager:eu-west-2:1:secret:orders-app-user"


class FakeConfigNamespace:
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

    def __init__(
        self,
        raw: str = "",
        error: Exception | None = None,
    ) -> None:
        self.reads: list[str] = []
        self._raw = raw
        self._error = error

    async def get_string(self, ref: str) -> str:
        self.reads.append(ref)
        if self._error:
            raise self._error
        return self._raw

    async def get_fields(self, ref: str) -> dict[str, str]:
        raise NotImplementedError


def use_resolver(
    monkeypatch: pytest.MonkeyPatch, resolver: FakeSecretResolver
) -> FakeSecretResolver:
    monkeypatch.setattr(credentials_module, "resolve_secret_resolver", lambda _platform: resolver)
    return resolver


@pytest.fixture
def secrets(monkeypatch: pytest.MonkeyPatch) -> FakeSecretResolver:
    """Stand in for whichever store the platform would resolve to."""
    return use_resolver(
        monkeypatch,
        FakeSecretResolver(raw=json.dumps({"username": "celerity_app", "password": "generated"})),
    )


@pytest.mark.asyncio
async def test_takes_the_password_from_the_referenced_secret(
    secrets: FakeSecretResolver,
) -> None:
    ns = FakeConfigNamespace({**BASE, "ordersDb_credentialsSecretId": SECRET_ID})

    _, auth = await resolve_database_credentials(ns, "ordersDb")  # type: ignore[arg-type]

    assert auth.password == "generated"
    assert secrets.reads == [SECRET_ID]


@pytest.mark.asyncio
async def test_literal_password_wins(secrets: FakeSecretResolver) -> None:
    ns = FakeConfigNamespace(
        {**BASE, "ordersDb_password": "celerity", "ordersDb_credentialsSecretId": SECRET_ID}
    )

    _, auth = await resolve_database_credentials(ns, "ordersDb")  # type: ignore[arg-type]

    assert auth.password == "celerity"
    assert secrets.reads == []


# Unlike the cache, where no password is a legitimate local setup, a database in
# password mode with no credential anywhere is a misconfiguration.
@pytest.mark.asyncio
async def test_fails_when_neither_is_present(secrets: FakeSecretResolver) -> None:
    ns = FakeConfigNamespace(dict(BASE))

    with pytest.raises(SqlDatabaseError) as excinfo:
        await resolve_database_credentials(ns, "ordersDb")  # type: ignore[arg-type]

    message = str(excinfo.value)
    assert "ordersDb_password" in message
    assert "ordersDb_credentialsSecretId" in message


# A reference with nowhere to resolve it — config published for a deployed
# database but the app running somewhere with no secret store wired up.
@pytest.mark.asyncio
async def test_fails_when_no_store_is_configured_for_the_platform(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CELERITY_PLATFORM", "local")
    ns = FakeConfigNamespace({**BASE, "ordersDb_credentialsSecretId": SECRET_ID})

    with pytest.raises(SqlDatabaseError, match="no secret store"):
        await resolve_database_credentials(ns, "ordersDb")  # type: ignore[arg-type]


# An unreadable secret is usually a missing IAM grant, and the raw error names
# neither the database nor the secret.
@pytest.mark.asyncio
async def test_reports_which_database_and_secret_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    use_resolver(monkeypatch, FakeSecretResolver(error=RuntimeError("AccessDeniedException")))
    ns = FakeConfigNamespace({**BASE, "ordersDb_credentialsSecretId": SECRET_ID})

    with pytest.raises(SqlDatabaseError) as excinfo:
        await resolve_database_credentials(ns, "ordersDb")  # type: ignore[arg-type]

    message = str(excinfo.value)
    assert "ordersDb" in message
    assert "orders-app-user" in message
    assert "AccessDeniedException" in message


# A secret of the wrong shape — pointed at the master secret by mistake, say.
@pytest.mark.asyncio
async def test_fails_when_the_secret_has_no_password(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    use_resolver(monkeypatch, FakeSecretResolver(raw=json.dumps({"username": "celerity_app"})))
    ns = FakeConfigNamespace({**BASE, "ordersDb_credentialsSecretId": SECRET_ID})

    with pytest.raises(SqlDatabaseError, match="is an object with no password field"):
        await resolve_database_credentials(ns, "ordersDb")  # type: ignore[arg-type]


# The shape is the platform's, not this package's. AWS deploys wrap the password
# in an object to match an AWS-managed RDS secret and its rotation tooling; a
# store that holds the password as a plain string needs no wrapper to be read
# here.
@pytest.mark.asyncio
async def test_takes_a_secret_that_is_the_password_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    use_resolver(monkeypatch, FakeSecretResolver(raw="generated"))
    ns = FakeConfigNamespace({**BASE, "ordersDb_credentialsSecretId": SECRET_ID})

    _, auth = await resolve_database_credentials(ns, "ordersDb")  # type: ignore[arg-type]

    assert auth.password == "generated"
