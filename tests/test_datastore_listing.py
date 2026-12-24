"""Tests for DynamoDB paginated item listing."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest

from celerity.resources.datastore.errors import DatastoreError, InvalidCursorError
from celerity.resources.datastore.providers.dynamodb.listing import (
    DynamoDBItemListing,
    _decode_cursor,
    _encode_cursor,
)
from celerity.resources.datastore.providers.dynamodb.revision import REVISION_FIELD
from celerity.resources.datastore.providers.dynamodb.schema import (
    Attribute,
    KeySchema,
    TableSchema,
)
from celerity.resources.datastore.types import UNREVISIONED, new_revision

SCHEMA = TableSchema(table=KeySchema(partition=Attribute("pk")))


def _items(listing_results: list[Any]) -> list[dict[str, Any]]:
    """The items of a listing, without the revision each one also carries."""
    return [result.item for result in listing_results]


def _make_listing(
    pages: list[dict[str, Any]],
    limit: int | None = None,
    initial_cursor: str | None = None,
) -> DynamoDBItemListing:
    """Create a listing backed by a mock that returns pre-defined pages.

    Each page dict should have "Items" and optionally "LastEvaluatedKey".
    """
    mock_client = AsyncMock()
    call_count = 0

    async def fake_op(**_kwargs: dict[str, Any]) -> dict[str, Any]:
        nonlocal call_count
        idx = call_count
        call_count += 1
        if idx < len(pages):
            return pages[idx]
        return {"Items": []}

    mock_client.execute = fake_op
    mock_client.schema = AsyncMock(return_value=SCHEMA)

    return DynamoDBItemListing(
        client=mock_client,
        operation="execute",
        build_params=lambda _schema: {},
        limit=limit,
        initial_cursor=initial_cursor,
    )


class TestDynamoDBItemListing:
    @pytest.mark.asyncio
    async def test_single_page(self) -> None:
        listing = _make_listing(
            [
                {"Items": [{"pk": "1"}, {"pk": "2"}]},
            ]
        )
        items = await listing.items()
        assert _items(items) == [{"pk": "1"}, {"pk": "2"}]

    @pytest.mark.asyncio
    async def test_multiple_pages(self) -> None:
        listing = _make_listing(
            [
                {"Items": [{"pk": "1"}], "LastEvaluatedKey": {"pk": "1"}},
                {"Items": [{"pk": "2"}], "LastEvaluatedKey": {"pk": "2"}},
                {"Items": [{"pk": "3"}]},
            ]
        )
        items = await listing.items()
        assert _items(items) == [{"pk": "1"}, {"pk": "2"}, {"pk": "3"}]

    @pytest.mark.asyncio
    async def test_empty_result(self) -> None:
        listing = _make_listing([{"Items": []}])
        items = await listing.items()
        assert items == []

    @pytest.mark.asyncio
    async def test_async_iteration(self) -> None:
        listing = _make_listing(
            [
                {"Items": [{"pk": "a"}, {"pk": "b"}]},
            ]
        )
        collected = []
        async for item in listing:
            collected.append(item)
        assert _items(collected) == [{"pk": "a"}, {"pk": "b"}]

    @pytest.mark.asyncio
    async def test_cursor_returns_encoded_key(self) -> None:
        listing = _make_listing(
            [
                {"Items": [{"pk": "1"}], "LastEvaluatedKey": {"pk": {"S": "1"}}},
            ]
        )
        # Consume first page
        await listing.__anext__()
        cursor = listing.cursor()
        assert cursor is not None
        decoded = _decode_cursor(cursor)
        assert decoded == {"pk": {"S": "1"}}

    @pytest.mark.asyncio
    async def test_cursor_none_when_exhausted(self) -> None:
        listing = _make_listing([{"Items": [{"pk": "1"}]}])
        await listing.items()
        assert listing.cursor() is None

    @pytest.mark.asyncio
    async def test_resume_from_cursor(self) -> None:
        cursor = _encode_cursor({"pk": {"S": "5"}})
        mock_client = AsyncMock()
        mock_client.execute.return_value = {"Items": [{"pk": "6"}]}
        mock_client.schema = AsyncMock(return_value=SCHEMA)

        listing = DynamoDBItemListing(
            client=mock_client,
            operation="execute",
            build_params=lambda _schema: {"TableName": "test"},
            limit=None,
            initial_cursor=cursor,
        )
        items = await listing.items()
        assert _items(items) == [{"pk": "6"}]

        # Verify ExclusiveStartKey was passed
        call_kwargs = mock_client.execute.call_args.kwargs
        assert call_kwargs["ExclusiveStartKey"] == {"pk": {"S": "5"}}

    @pytest.mark.asyncio
    async def test_limit_passed_to_request(self) -> None:
        mock_client = AsyncMock()
        mock_client.execute.return_value = {"Items": [{"pk": "1"}]}
        mock_client.schema = AsyncMock(return_value=SCHEMA)

        listing = DynamoDBItemListing(
            client=mock_client,
            operation="execute",
            build_params=lambda _schema: {"TableName": "test"},
            limit=5,
            initial_cursor=None,
        )
        await listing.items()
        call_kwargs = mock_client.execute.call_args.kwargs
        assert call_kwargs["Limit"] == 5


class TestCursorEncoding:
    def test_round_trip(self) -> None:
        key = {"pk": {"S": "user-1"}, "sk": {"S": "profile"}}
        encoded = _encode_cursor(key)
        decoded = _decode_cursor(encoded)
        assert decoded == key

    def test_encoded_is_string(self) -> None:
        encoded = _encode_cursor({"pk": {"S": "1"}})
        assert isinstance(encoded, str)


class TestListingRevisions:
    """Every read returns a revision, including one through a query or a scan."""

    @pytest.mark.asyncio
    async def test_the_revision_comes_off_each_item(self) -> None:
        listing = _make_listing([{"Items": [{"pk": "1", REVISION_FIELD: "r-1"}]}])

        results = await listing.items()

        assert results[0].item == {"pk": "1"}
        assert results[0].revision == new_revision("r-1")

    @pytest.mark.asyncio
    async def test_an_item_no_celerity_sdk_wrote_reads_as_unrevisioned(self) -> None:
        listing = _make_listing([{"Items": [{"pk": "1"}]}])

        results = await listing.items()

        assert results[0].revision == UNREVISIONED


class TestListingRequestParams:
    @pytest.mark.asyncio
    async def test_the_request_is_built_from_the_schema_on_first_use(self) -> None:
        # The key attribute names come from the table, and reading them is a
        # request, so it is not made until the listing is actually iterated.
        mock_client = AsyncMock()
        mock_client.execute.return_value = {"Items": []}
        mock_client.schema = AsyncMock(return_value=SCHEMA)
        seen: list[TableSchema] = []

        listing = DynamoDBItemListing(
            client=mock_client,
            operation="execute",
            build_params=lambda schema: (seen.append(schema), {"TableName": "test"})[1],
            limit=None,
            initial_cursor=None,
        )
        mock_client.schema.assert_not_awaited()

        await listing.items()

        assert seen == [SCHEMA]


class TestListingCursorErrors:
    """A cursor is the one input here an outsider chooses.

    A handler hands one to a client and takes it back on the next request, so a
    cursor that is wrong is a bad request rather than a server fault.
    """

    def test_a_cursor_that_does_not_decode_is_the_clients_mistake(self) -> None:
        mock_client = AsyncMock()
        mock_client.schema = AsyncMock(return_value=SCHEMA)

        with pytest.raises(InvalidCursorError):
            DynamoDBItemListing(
                client=mock_client,
                operation="execute",
                build_params=lambda _schema: {},
                limit=None,
                initial_cursor="not a cursor!!",
            )

    @pytest.mark.asyncio
    async def test_a_position_the_store_refuses_is_reported_the_same_way(self) -> None:
        # A client that decodes a cursor and edits the partition inside it
        # produces one that decodes but that DynamoDB refuses.
        listing = _resuming_listing(_refused_by_the_store())

        with pytest.raises(InvalidCursorError):
            await listing.items()

    @pytest.mark.asyncio
    async def test_a_failure_about_something_else_is_not_blamed_on_the_cursor(self) -> None:
        listing = _resuming_listing(
            _validation_failure("ExpressionAttributeValues contains invalid value")
        )

        with pytest.raises(DatastoreError) as caught:
            await listing.items()
        assert not isinstance(caught.value, InvalidCursorError)

    @pytest.mark.asyncio
    async def test_a_cursor_that_was_never_given_is_not_blamed(self) -> None:
        listing = _resuming_listing(_refused_by_the_store(), cursor=None)

        with pytest.raises(DatastoreError) as caught:
            await listing.items()
        assert not isinstance(caught.value, InvalidCursorError)


def _validation_failure(message: str) -> Exception:
    """What botocore raises, with the shape the detector reads."""
    exc = Exception(message)
    exc.response = {"Error": {"Code": "ValidationException", "Message": message}}  # type: ignore[attr-defined]
    return exc


def _refused_by_the_store() -> Exception:
    return _validation_failure("The provided starting key does not match the range key predicate")


def _resuming_listing(cause: Exception, cursor: str | None = "") -> DynamoDBItemListing:
    """A listing whose next page fails the way the client wraps a provider error."""
    wrapped = DatastoreError("DynamoDB query failed", resource="orders", cause=cause)

    mock_client = AsyncMock()
    mock_client.schema = AsyncMock(return_value=SCHEMA)
    mock_client.execute = AsyncMock(side_effect=wrapped)

    return DynamoDBItemListing(
        client=mock_client,
        operation="execute",
        build_params=lambda _schema: {},
        limit=None,
        initial_cursor=_encode_cursor({"pk": {"S": "1"}}) if cursor == "" else cursor,
    )
