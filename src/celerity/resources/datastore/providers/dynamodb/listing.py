"""DynamoDB paginated item listing (async iterator)."""

from __future__ import annotations

import base64
import json
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from celerity.resources.datastore.providers.dynamodb.schema import TableSchema

from celerity.resources.datastore.errors import DatastoreError, InvalidCursorError
from celerity.resources.datastore.providers.dynamodb.revision import take_revision
from celerity.resources.datastore.types import ItemListing, ItemResult


class DynamoDBItemListing(ItemListing):
    """AsyncIterator that lazily paginates through DynamoDB query/scan results.

    Each page fetches up to ``limit`` items (or DynamoDB's default page size).
    The cursor is a base64-encoded JSON serialization of DynamoDB's
    ``ExclusiveStartKey``, allowing pagination to be resumed across requests.

    Every item comes back with its revision, which is taken off the item so the
    reserved field never reaches application code whichever read produced it.
    """

    def __init__(
        self,
        client: Any,
        operation: str,
        build_params: Callable[[TableSchema], dict[str, Any]],
        limit: int | None,
        initial_cursor: str | None,
    ) -> None:
        self._client = client
        self._operation = operation
        self._build_params = build_params
        self._request_params: dict[str, Any] | None = None
        self._limit = limit
        self._buffer: list[ItemResult] = []
        self._buffer_index: int = 0
        self._resuming = bool(initial_cursor)
        self._last_evaluated_key: dict[str, Any] | None = (
            _resume(initial_cursor) if initial_cursor else None
        )
        self._exhausted: bool = False

    def __aiter__(self) -> AsyncIterator[ItemResult]:
        return self

    async def __anext__(self) -> ItemResult:
        if self._buffer_index < len(self._buffer):
            item = self._buffer[self._buffer_index]
            self._buffer_index += 1
            return item
        if self._exhausted:
            raise StopAsyncIteration
        await self._fetch_page()
        if not self._buffer:
            raise StopAsyncIteration
        self._buffer_index = 1
        return self._buffer[0]

    async def items(self) -> list[ItemResult]:
        """Fetch all remaining items into a list."""
        result: list[ItemResult] = []
        async for item in self:
            result.append(item)
        return result

    def cursor(self) -> str | None:
        """Return the cursor for resuming pagination, or ``None`` if exhausted."""
        if self._exhausted:
            return None
        if self._last_evaluated_key:
            return _encode_cursor(self._last_evaluated_key)
        return None

    async def _fetch_page(self) -> None:
        """Fetch the next page of results from DynamoDB."""
        if self._request_params is None:
            # Built on first use rather than at construction, because the key
            # attribute names come from the table and reading them is a request.
            self._request_params = self._build_params(await self._client.schema())

        params = {**self._request_params}
        if self._last_evaluated_key:
            params["ExclusiveStartKey"] = self._last_evaluated_key
        if self._limit:
            params["Limit"] = self._limit

        try:
            response = await getattr(self._client, self._operation)(**params)
        except DatastoreError as exc:
            # A position the store will not resume from is the client's cursor
            # being wrong, not the query having failed, so a handler answers a
            # bad request rather than a server error. Only where a cursor was
            # given: without that, a validation failure about anything else
            # would be blamed on a cursor that was never there.
            cause = exc.__cause__
            if self._resuming and isinstance(cause, Exception) and is_refused_cursor(cause):
                raise InvalidCursorError(resource=exc.resource, cause=cause) from cause
            raise

        self._buffer = [take_revision(item) for item in response.get("Items", [])]
        self._buffer_index = 0
        self._last_evaluated_key = response.get("LastEvaluatedKey")
        if not self._last_evaluated_key:
            self._exhausted = True


def _encode_cursor(key: dict[str, Any]) -> str:
    """Base64-encode a DynamoDB LastEvaluatedKey for use as a cursor."""
    return base64.urlsafe_b64encode(json.dumps(key).encode()).decode()


def _decode_cursor(cursor: str) -> dict[str, Any]:
    """Decode a cursor back to a DynamoDB ExclusiveStartKey."""
    return json.loads(base64.urlsafe_b64decode(cursor.encode()).decode())  # type: ignore[no-any-return]


def _resume(cursor: str) -> dict[str, Any]:
    """Read where a previous page stopped.

    A cursor reaches a handler from a client, so a value that does not decode is
    what the client sent rather than a fault here, and is reported as such
    instead of as whatever the decoder happened to raise.
    """
    try:
        return _decode_cursor(cursor)
    except Exception as exc:
        raise InvalidCursorError(cause=exc) from exc


def is_refused_cursor(exc: Exception) -> bool:
    """Whether the store refused to resume from the position a cursor carried.

    A cursor that decodes is not yet one a query can use: a client that decodes a
    cursor and edits the partition inside it produces a position DynamoDB
    validates against the key condition and refuses.  That is the same mistake as
    a malformed cursor and is reported as the same thing, rather than as the query
    having failed.

    The service has several messages for this and no distinct error code, so the
    position they name is what identifies them.
    """
    response = getattr(exc, "response", None) or {}
    error = response.get("Error", {})
    if error.get("Code") != "ValidationException":
        return False
    message = error.get("Message", "")
    return "starting key" in message or "ExclusiveStartKey" in message
