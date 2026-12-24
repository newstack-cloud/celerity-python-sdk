"""Integration tests for DynamoDB datastore against LocalStack."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import aioboto3
import pytest

from celerity.resources.datastore.errors import (
    ConditionalCheckFailedError,
    NotFoundError,
    TooManyOperationsError,
)
from celerity.resources.datastore.providers.dynamodb.client import (
    DynamoDBDatastoreClient,
)
from celerity.resources.datastore.providers.dynamodb.types import (
    DynamoDBDatastoreConfig,
)
from celerity.resources.datastore.types import (
    UNREVISIONED,
    AtomicDelete,
    AtomicPut,
    AtomicUpdate,
    Condition,
    ConditionOperator,
    DeleteOperation,
    Increment,
    ItemKey,
    ItemResult,
    PutOperation,
    QueryParams,
    RangeCondition,
    RangeOperator,
    Remove,
    ScanParams,
    Set,
    new_revision,
)

if TYPE_CHECKING:
    from asyncio import AbstractEventLoop
    from collections.abc import AsyncGenerator, Generator

    from celerity.resources.datastore.types import Datastore

TABLE_NAME = "celerity-test-datastore"
ENDPOINT_URL = "http://localhost:4566"
REGION = "us-east-1"


@pytest.fixture(scope="module")
def event_loop() -> Generator[AbstractEventLoop]:
    """Module-scoped event loop for async fixtures."""
    import asyncio

    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="module")
async def dynamodb_table() -> AsyncGenerator[str]:
    """Create the test table with a GSI, seed data, and clean up after."""
    session = aioboto3.Session()
    async with session.client(
        "dynamodb",
        region_name=REGION,
        endpoint_url=ENDPOINT_URL,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    ) as client:
        # Create table
        try:  # noqa: SIM105
            await client.create_table(
                TableName=TABLE_NAME,
                KeySchema=[
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"},
                ],
                AttributeDefinitions=[
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"},
                    {"AttributeName": "status", "AttributeType": "S"},
                    {"AttributeName": "createdAt", "AttributeType": "S"},
                ],
                GlobalSecondaryIndexes=[
                    {
                        "IndexName": "gsi-status",
                        "KeySchema": [
                            {"AttributeName": "status", "KeyType": "HASH"},
                            {"AttributeName": "createdAt", "KeyType": "RANGE"},
                        ],
                        "Projection": {"ProjectionType": "ALL"},
                    },
                ],
                BillingMode="PAY_PER_REQUEST",
            )
        except client.exceptions.ResourceInUseException:
            pass  # Table already exists

        # Seed data: 20 items for user-1, 5 for user-2
        for i in range(20):
            await client.put_item(
                TableName=TABLE_NAME,
                Item={
                    "pk": {"S": "user-1"},
                    "sk": {"S": f"item-{i:02d}"},
                    "status": {"S": "active" if i % 2 == 0 else "inactive"},
                    "createdAt": {"S": f"2024-01-{i + 1:02d}"},
                    "data": {"S": f"value-{i}"},
                },
            )
        for i in range(5):
            await client.put_item(
                TableName=TABLE_NAME,
                Item={
                    "pk": {"S": "user-2"},
                    "sk": {"S": f"item-{i:02d}"},
                    "status": {"S": "active"},
                    "createdAt": {"S": f"2024-02-{i + 1:02d}"},
                    "data": {"S": f"u2-value-{i}"},
                },
            )

        yield TABLE_NAME

        # Teardown
        await client.delete_table(TableName=TABLE_NAME)


@pytest.fixture
async def datastore(dynamodb_table: str) -> AsyncGenerator[Datastore]:
    """Create a DynamoDBDatastore for the test table."""
    config = DynamoDBDatastoreConfig(
        region=REGION,
        endpoint_url=ENDPOINT_URL,
    )
    session = aioboto3.Session()
    client = DynamoDBDatastoreClient(
        session=session, config=config, resource_ids={"test": dynamodb_table}
    )
    ds = client.datastore("test")
    yield ds
    await client.close()


async def collect(listing: Any) -> list[ItemResult]:
    """Read a listing through, which is what the convenience iterator is for."""
    return await listing.items()


class TestGetItem:
    @pytest.mark.asyncio
    async def test_get_existing(self, datastore: Datastore) -> None:
        result = await datastore.get_item(ItemKey("user-1", "item-00"))
        assert result is not None
        assert result.item["pk"] == "user-1"
        assert result.item["sk"] == "item-00"
        assert "data" in result.item

    @pytest.mark.asyncio
    async def test_get_not_found(self, datastore: Datastore) -> None:
        assert await datastore.get_item(ItemKey("user-999", "nope")) is None

    @pytest.mark.asyncio
    async def test_an_item_no_celerity_sdk_wrote_reads_as_unrevisioned(
        self, datastore: Datastore
    ) -> None:
        # The seeded items stand in for every item already in a table on the day
        # revisions are switched on.
        result = await datastore.get_item(ItemKey("user-1", "item-01"))
        assert result is not None
        assert result.revision == UNREVISIONED
        assert "_celerity_rev" not in result.item


class TestPutItem:
    @pytest.mark.asyncio
    async def test_writes_and_reads_back(self, datastore: Datastore) -> None:
        key = ItemKey("user-put", "new-item")
        await datastore.put_item(key, {"data": "hello"})

        result = await datastore.get_item(key)
        assert result is not None
        assert result.item["data"] == "hello"
        assert result.item["pk"] == "user-put"

        await datastore.delete_item(key)

    @pytest.mark.asyncio
    async def test_returns_the_revision_it_wrote(self, datastore: Datastore) -> None:
        # So that a sequence of writes needs no read between them.
        key = ItemKey("user-put", "revision-chain")

        first = await datastore.put_item(key, {"data": "v1"})
        second = await datastore.put_item(key, {"data": "v2"}, if_unchanged=first)

        assert second != first
        result = await datastore.get_item(key)
        assert result is not None
        assert result.revision == second

        await datastore.delete_item(key)

    @pytest.mark.asyncio
    async def test_refuses_a_write_whose_revision_is_no_longer_current(
        self, datastore: Datastore
    ) -> None:
        key = ItemKey("user-put", "stale")
        stale = await datastore.put_item(key, {"data": "v1"})
        await datastore.put_item(key, {"data": "v2"})

        with pytest.raises(ConditionalCheckFailedError):
            await datastore.put_item(key, {"data": "v3"}, if_unchanged=stale)

        await datastore.delete_item(key)

    @pytest.mark.asyncio
    async def test_read_modify_writes_a_legacy_item_through_unrevisioned(
        self, datastore: Datastore
    ) -> None:
        # No migration and no back-fill: the first Celerity write is what gives
        # the item a revision.
        key = ItemKey("user-2", "item-00")
        read = await datastore.get_item(key)
        assert read is not None
        assert read.revision == UNREVISIONED

        await datastore.put_item(key, {**read.item, "status": "paid"}, if_unchanged=read.revision)

        after = await datastore.get_item(key)
        assert after is not None
        assert after.revision != UNREVISIONED

        # The item passes through unrevisioned at most once.
        with pytest.raises(ConditionalCheckFailedError):
            await datastore.put_item(key, {"status": "x"}, if_unchanged=UNREVISIONED)

    @pytest.mark.asyncio
    async def test_conditional_put_fails(self, datastore: Datastore) -> None:
        with pytest.raises(ConditionalCheckFailedError):
            await datastore.put_item(
                ItemKey("user-1", "item-00"),
                {"data": "x"},
                condition=Condition("nonexistent", ConditionOperator.EXISTS),
            )

    @pytest.mark.asyncio
    async def test_create_only_when_absent(self, datastore: Datastore) -> None:
        key = ItemKey("user-create", "only-once")
        await datastore.put_item(
            key, {"data": "first"}, condition=Condition("pk", ConditionOperator.NOT_EXISTS)
        )

        with pytest.raises(ConditionalCheckFailedError):
            await datastore.put_item(
                key, {"data": "second"}, condition=Condition("pk", ConditionOperator.NOT_EXISTS)
            )

        await datastore.delete_item(key)


class TestDeleteItem:
    @pytest.mark.asyncio
    async def test_delete_and_verify(self, datastore: Datastore) -> None:
        key = ItemKey("user-delete", "gone")
        await datastore.put_item(key, {"data": "x"})

        await datastore.delete_item(key)

        assert await datastore.get_item(key) is None

    @pytest.mark.asyncio
    async def test_deleting_nothing_is_not_an_error(self, datastore: Datastore) -> None:
        await datastore.delete_item(ItemKey("user-delete", "never-existed"))


class TestUpdateItem:
    @pytest.mark.asyncio
    async def test_mutates_named_parts_and_leaves_the_rest_alone(
        self, datastore: Datastore
    ) -> None:
        key = ItemKey("user-update", "item-1")
        await datastore.put_item(key, {"data": "keep", "status": "new", "holdReason": "review"})

        await datastore.update_item(
            key,
            [
                Set(["status"], "shipped"),
                Increment(["attempts"], 1),
                Remove(["holdReason"]),
            ],
        )

        result = await datastore.get_item(key)
        assert result is not None
        assert result.item["status"] == "shipped"
        assert result.item["attempts"] == 1
        assert result.item["data"] == "keep"
        assert "holdReason" not in result.item

        await datastore.delete_item(key)

    @pytest.mark.asyncio
    async def test_increments_a_field_the_item_does_not_have(self, datastore: Datastore) -> None:
        # Which is what makes this a counter rather than a read-then-add.
        key = ItemKey("user-update", "counter")
        await datastore.put_item(key, {})

        await datastore.update_item(key, [Increment(["attempts"], 5)])
        await datastore.update_item(key, [Increment(["attempts"], -2)])

        result = await datastore.get_item(key)
        assert result is not None
        assert result.item["attempts"] == 3

        await datastore.delete_item(key)

    @pytest.mark.asyncio
    async def test_sets_a_nested_field_without_replacing_its_parent(
        self, datastore: Datastore
    ) -> None:
        key = ItemKey("user-update", "nested")
        await datastore.put_item(key, {"address": {"city": "York", "postcode": "YO1"}})

        await datastore.update_item(key, [Set(["address", "city"], "Leeds")])

        result = await datastore.get_item(key)
        assert result is not None
        assert result.item["address"] == {"city": "Leeds", "postcode": "YO1"}

        await datastore.delete_item(key)

    @pytest.mark.asyncio
    async def test_reports_not_found_rather_than_creating_the_item(
        self, datastore: Datastore
    ) -> None:
        # DynamoDB's own UpdateItem would create it. The contract is the
        # stricter behaviour, because Firestore and Cosmos DB cannot do
        # otherwise.
        key = ItemKey("user-update", "absent")

        with pytest.raises(NotFoundError):
            await datastore.update_item(key, [Set(["status"], "x")])

        assert await datastore.get_item(key) is None

    @pytest.mark.asyncio
    async def test_applies_a_condition_and_skips_the_read_it_would_need(
        self, datastore: Datastore
    ) -> None:
        key = ItemKey("user-update", "conditional")
        await datastore.put_item(key, {"status": "paid"})

        await datastore.update_item(
            key,
            [Set(["status"], "refunded")],
            condition=Condition("status", ConditionOperator.EQ, "paid"),
        )
        result = await datastore.get_item(key)
        assert result is not None
        assert result.item["status"] == "refunded"

        with pytest.raises(ConditionalCheckFailedError):
            await datastore.update_item(
                key,
                [Set(["status"], "again")],
                condition=Condition("status", ConditionOperator.EQ, "paid"),
            )

        await datastore.delete_item(key)

    @pytest.mark.asyncio
    async def test_refuses_more_operations_than_the_narrowest_store_takes(
        self, datastore: Datastore
    ) -> None:
        with pytest.raises(TooManyOperationsError):
            await datastore.update_item(
                ItemKey("user-update", "too-many"),
                [Set([f"field{i}"], i) for i in range(11)],
            )


class TestQuery:
    @pytest.mark.asyncio
    async def test_key_only(self, datastore: Datastore) -> None:
        results = await collect(datastore.query(QueryParams(partition="user-1")))
        assert len(results) == 20
        assert all(result.item["pk"] == "user-1" for result in results)

    @pytest.mark.asyncio
    async def test_returns_a_revision_with_every_item(self, datastore: Datastore) -> None:
        results = await collect(datastore.query(QueryParams(partition="user-1", limit=1)))
        assert results[0].revision is not None
        assert "_celerity_rev" not in results[0].item

    @pytest.mark.asyncio
    async def test_range_condition(self, datastore: Datastore) -> None:
        results = await collect(
            datastore.query(
                QueryParams(
                    partition="user-1",
                    range_condition=RangeCondition(RangeOperator.BETWEEN, "item-02", "item-04"),
                )
            )
        )
        assert [result.item["sk"] for result in results] == ["item-02", "item-03", "item-04"]

    @pytest.mark.asyncio
    async def test_prefix_range_condition(self, datastore: Datastore) -> None:
        results = await collect(
            datastore.query(
                QueryParams(
                    partition="user-1",
                    range_condition=RangeCondition(RangeOperator.STARTS_WITH, "item-1"),
                )
            )
        )
        assert len(results) == 10

    @pytest.mark.asyncio
    async def test_filter_condition(self, datastore: Datastore) -> None:
        results = await collect(
            datastore.query(
                QueryParams(
                    partition="user-1",
                    filter_condition=Condition("status", ConditionOperator.EQ, "active"),
                )
            )
        )
        assert len(results) == 10
        assert all(result.item["status"] == "active" for result in results)

    @pytest.mark.asyncio
    async def test_descending(self, datastore: Datastore) -> None:
        results = await collect(
            datastore.query(QueryParams(partition="user-1", scan_forward=False, limit=3))
        )
        assert results[0].item["sk"] == "item-19"

    @pytest.mark.asyncio
    async def test_projection_returns_the_key_fields_it_cannot_leave_out(
        self, datastore: Datastore
    ) -> None:
        results = await collect(
            datastore.query(QueryParams(partition="user-1", projection=["status"], limit=1))
        )
        assert "status" in results[0].item
        assert "data" not in results[0].item
        assert results[0].item["pk"] == "user-1"
        assert "sk" in results[0].item

    @pytest.mark.asyncio
    async def test_pagination(self, datastore: Datastore) -> None:
        results = await collect(datastore.query(QueryParams(partition="user-1", limit=3)))
        assert len(results) == 20

    @pytest.mark.asyncio
    async def test_cursor_resume(self, datastore: Datastore) -> None:
        # The cursor is a page position: after a page is consumed and before the
        # next is fetched, it is the end of the page just read.
        listing = datastore.query(QueryParams(partition="user-1", limit=5))
        seen: list[str] = []
        cursor: str | None = None
        async for result in listing:
            seen.append(result.item["sk"])
            if len(seen) == 5:
                cursor = listing.cursor()
                break
        assert cursor is not None

        resumed = await collect(datastore.query(QueryParams(partition="user-1", cursor=cursor)))

        assert resumed[0].item["sk"] == "item-05"
        assert len(resumed) == 15

    @pytest.mark.asyncio
    async def test_gsi(self, datastore: Datastore) -> None:
        results = await collect(
            datastore.query(QueryParams(partition="inactive", index_name="gsi-status"))
        )
        assert len(results) == 10
        assert all(result.item["status"] == "inactive" for result in results)


class TestScan:
    @pytest.mark.asyncio
    async def test_all_items(self, datastore: Datastore) -> None:
        results = await collect(datastore.scan())
        assert len(results) >= 25

    @pytest.mark.asyncio
    async def test_with_filter(self, datastore: Datastore) -> None:
        results = await collect(
            datastore.scan(
                ScanParams(filter_condition=Condition("data", ConditionOperator.STARTS_WITH, "u2-"))
            )
        )
        assert len(results) == 5

    @pytest.mark.asyncio
    async def test_pagination(self, datastore: Datastore) -> None:
        every = await collect(datastore.scan())
        paged = await collect(datastore.scan(ScanParams(limit=2)))
        assert len(paged) == len(every)


class TestBatchGetItems:
    @pytest.mark.asyncio
    async def test_batch_get(self, datastore: Datastore) -> None:
        result = await datastore.batch_get_items(
            [
                ItemKey("user-1", "item-00"),
                ItemKey("user-1", "item-01"),
                ItemKey("user-2", "item-01"),
            ]
        )

        assert len(result.items) == 3
        assert result.unprocessed_keys == []
        assert all(item.revision is not None for item in result.items)

    @pytest.mark.asyncio
    async def test_a_key_that_holds_nothing_is_simply_absent(self, datastore: Datastore) -> None:
        result = await datastore.batch_get_items(
            [ItemKey("user-1", "item-00"), ItemKey("nope", "nope")]
        )

        assert len(result.items) == 1


class TestBatchWriteItems:
    @pytest.mark.asyncio
    async def test_put_and_delete(self, datastore: Datastore) -> None:
        result = await datastore.batch_write_items(
            [
                PutOperation(key=ItemKey("user-batch", "a"), item={"data": "A"}),
                PutOperation(key=ItemKey("user-batch", "b"), item={"data": "B"}),
            ]
        )
        assert result.unprocessed_operations == []

        stored = await datastore.get_item(ItemKey("user-batch", "a"))
        assert stored is not None
        assert stored.item["data"] == "A"

        await datastore.batch_write_items(
            [
                DeleteOperation(key=ItemKey("user-batch", "a")),
                DeleteOperation(key=ItemKey("user-batch", "b")),
            ]
        )
        assert await datastore.get_item(ItemKey("user-batch", "a")) is None

    @pytest.mark.asyncio
    async def test_splits_a_batch_larger_than_one_request(self, datastore: Datastore) -> None:
        operations: list[PutOperation | DeleteOperation] = [
            PutOperation(key=ItemKey("user-batch-large", f"item-{i:03d}"), item={"n": i})
            for i in range(30)
        ]

        result = await datastore.batch_write_items(operations)
        assert result.unprocessed_operations == []

        stored = await collect(datastore.query(QueryParams(partition="user-batch-large")))
        assert len(stored) == 30

        await datastore.batch_write_items(
            [DeleteOperation(key=ItemKey("user-batch-large", f"item-{i:03d}")) for i in range(30)]
        )


class TestAtomicWrite:
    @pytest.mark.asyncio
    async def test_applies_a_put_an_update_and_a_delete_together(
        self, datastore: Datastore
    ) -> None:
        await datastore.put_item(ItemKey("atomic", "counter"), {"attempts": 0})
        await datastore.put_item(ItemKey("atomic", "basket"), {"data": "basket"})

        await datastore.atomic_write(
            "atomic",
            [
                AtomicPut(key=ItemKey("atomic", "order"), item={"total": 99}),
                AtomicUpdate(
                    key=ItemKey("atomic", "counter"),
                    operations=[Increment(["attempts"], 1)],
                ),
                AtomicDelete(key=ItemKey("atomic", "basket")),
            ],
        )

        order = await datastore.get_item(ItemKey("atomic", "order"))
        counter = await datastore.get_item(ItemKey("atomic", "counter"))
        assert order is not None
        assert order.item["total"] == 99
        assert counter is not None
        assert counter.item["attempts"] == 1
        assert await datastore.get_item(ItemKey("atomic", "basket")) is None

    @pytest.mark.asyncio
    async def test_applies_none_when_one_precondition_does_not_hold(
        self, datastore: Datastore
    ) -> None:
        key = ItemKey("atomic-rollback", "guarded")
        await datastore.put_item(key, {"data": "original"})
        stale = new_revision("0" * 32)

        with pytest.raises(ConditionalCheckFailedError):
            await datastore.atomic_write(
                "atomic-rollback",
                [
                    AtomicPut(
                        key=ItemKey("atomic-rollback", "sibling"),
                        item={"data": "should not land"},
                    ),
                    AtomicPut(key=key, item={"data": "changed"}, if_unchanged=stale),
                ],
            )

        unchanged = await datastore.get_item(key)
        assert unchanged is not None
        assert unchanged.item["data"] == "original"
        assert await datastore.get_item(ItemKey("atomic-rollback", "sibling")) is None

    @pytest.mark.asyncio
    async def test_refuses_an_operation_outside_the_partition_it_was_given(
        self, datastore: Datastore
    ) -> None:
        with pytest.raises(Exception, match="partition"):
            await datastore.atomic_write(
                "atomic", [AtomicDelete(key=ItemKey("somewhere-else", "x"))]
            )
