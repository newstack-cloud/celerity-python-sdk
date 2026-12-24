"""Tests for DynamoDB datastore provider (mock DynamoDB client)."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from celerity.resources.datastore.errors import (
    ConditionalCheckFailedError,
    DatastoreError,
    InvalidRevisionError,
    NotFoundError,
    TooManyOperationsError,
)
from celerity.resources.datastore.providers.dynamodb.client import (
    DynamoDBDatastore,
)
from celerity.resources.datastore.providers.dynamodb.revision import REVISION_FIELD
from celerity.resources.datastore.providers.dynamodb.schema import (
    Attribute,
    KeySchema,
    TableSchema,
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
    PutOperation,
    QueryParams,
    Remove,
    Revision,
    ScanParams,
    Set,
    new_revision,
)

# The key schema the real provider reads with DescribeTable. A stand-in here,
# because what these cases are about is the request this package builds from a
# schema rather than the one call that reads it.
COMPOSITE = TableSchema(
    table=KeySchema(partition=Attribute("customerId"), sort=Attribute("orderId")),
    indexes={
        "byStatus": KeySchema(partition=Attribute("status"), sort=Attribute("orderId")),
    },
)

KEY = ItemKey(partition="c-1", sort="o-1")


class FakeSchemaCache:
    def __init__(self, schema: TableSchema = COMPOSITE) -> None:
        self._schema = schema

    async def schema(self) -> TableSchema:
        return self._schema


@pytest.fixture
def mock_client() -> AsyncMock:
    """Create a mock DynamoDB low-level client."""
    client = AsyncMock()
    client.exceptions = MagicMock()
    client.exceptions.ConditionalCheckFailedException = type(
        "ConditionalCheckFailedException", (Exception,), {}
    )
    client.exceptions.TransactionCanceledException = type(
        "TransactionCanceledException", (Exception,), {}
    )
    return client


def make_datastore(
    mock_client: AsyncMock,
    schema: TableSchema = COMPOSITE,
) -> DynamoDBDatastore:
    async def provider() -> AsyncMock:
        return mock_client

    return DynamoDBDatastore(
        client_provider=provider,
        table_name="test-table",
        schemas=FakeSchemaCache(schema),  # type: ignore[arg-type]
    )


@pytest.fixture
def datastore(mock_client: AsyncMock) -> DynamoDBDatastore:
    return make_datastore(mock_client)


def refused(mock_client: AsyncMock, item: dict[str, Any] | None = None) -> Exception:
    """The exception DynamoDB raises when a precondition does not hold."""
    error = mock_client.exceptions.ConditionalCheckFailedException("Condition not met")
    error.response = {"Item": item} if item else {}
    return error


class TestGetItem:
    @pytest.mark.asyncio
    async def test_addresses_an_item_by_the_attributes_the_table_keys_on(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.get_item.return_value = {
            "Item": {"customerId": {"S": "c-1"}, "orderId": {"S": "o-1"}}
        }

        await datastore.get_item(KEY)

        mock_client.get_item.assert_awaited_once_with(
            TableName="test-table",
            Key={"customerId": {"S": "c-1"}, "orderId": {"S": "o-1"}},
        )

    @pytest.mark.asyncio
    async def test_reports_a_key_that_holds_nothing_as_none(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.get_item.return_value = {}

        assert await datastore.get_item(KEY) is None

    @pytest.mark.asyncio
    async def test_returns_the_revision_and_keeps_it_off_the_item(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.get_item.return_value = {
            "Item": {
                "customerId": {"S": "c-1"},
                "orderId": {"S": "o-1"},
                REVISION_FIELD: {"S": "r-1"},
            }
        }

        result = await datastore.get_item(KEY)

        assert result is not None
        assert result.revision == new_revision("r-1")
        assert result.item == {"customerId": "c-1", "orderId": "o-1"}

    @pytest.mark.asyncio
    async def test_reads_an_item_no_celerity_sdk_wrote_as_unrevisioned(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        # Every table is full of these on the day revisions are switched on, and
        # the contract makes them usable rather than a special case.
        mock_client.get_item.return_value = {
            "Item": {"customerId": {"S": "c-1"}, "orderId": {"S": "o-1"}}
        }

        result = await datastore.get_item(KEY)

        assert result is not None
        assert result.revision == UNREVISIONED

    @pytest.mark.asyncio
    async def test_refuses_a_key_naming_a_sort_value_the_table_does_not_declare(
        self, mock_client: AsyncMock
    ) -> None:
        flat = make_datastore(
            mock_client,
            TableSchema(table=KeySchema(partition=Attribute("customerId"))),
        )

        with pytest.raises(DatastoreError):
            await flat.get_item(KEY)
        mock_client.get_item.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_sends_a_key_value_as_the_type_the_table_declared(
        self, mock_client: AsyncMock
    ) -> None:
        numeric = make_datastore(
            mock_client,
            TableSchema(table=KeySchema(partition=Attribute("accountId", "N"))),
        )
        mock_client.get_item.return_value = {}

        await numeric.get_item(ItemKey(partition="42"))

        assert mock_client.get_item.await_args.kwargs["Key"] == {"accountId": {"N": "42"}}

    @pytest.mark.asyncio
    async def test_wraps_provider_errors(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.get_item.side_effect = RuntimeError("timeout")

        with pytest.raises(DatastoreError):
            await datastore.get_item(KEY)


class TestPutItem:
    @pytest.mark.asyncio
    async def test_writes_the_key_over_the_item_and_stamps_a_revision(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        revision = await datastore.put_item(KEY, {"customerId": "wrong", "total": 10})

        item = mock_client.put_item.await_args.kwargs["Item"]
        assert item["customerId"] == {"S": "c-1"}
        assert item["orderId"] == {"S": "o-1"}
        assert item[REVISION_FIELD] == {"S": revision.value}

    @pytest.mark.asyncio
    async def test_an_unconditional_write_carries_no_expression(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.put_item(KEY, {})

        assert "ConditionExpression" not in mock_client.put_item.await_args.kwargs

    @pytest.mark.asyncio
    async def test_omits_the_values_map_for_a_condition_carrying_none(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        # DynamoDB rejects an empty ExpressionAttributeValues rather than
        # ignoring it, and not_exists contributes no values.
        await datastore.put_item(
            KEY, {}, condition=Condition("customerId", ConditionOperator.NOT_EXISTS)
        )

        kwargs = mock_client.put_item.await_args.kwargs
        assert kwargs["ConditionExpression"] == "(attribute_not_exists(#f0))"
        assert kwargs["ExpressionAttributeNames"] == {"#f0": "customerId"}
        assert "ExpressionAttributeValues" not in kwargs

    @pytest.mark.asyncio
    async def test_requires_the_stored_revision(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.put_item(KEY, {}, if_unchanged=new_revision("r-1"))

        kwargs = mock_client.put_item.await_args.kwargs
        assert kwargs["ConditionExpression"] == "(#rev = :rev)"
        assert kwargs["ExpressionAttributeValues"] == {":rev": {"S": "r-1"}}

    @pytest.mark.asyncio
    async def test_requires_the_absence_of_a_revision_for_unrevisioned(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.put_item(KEY, {}, if_unchanged=UNREVISIONED)

        kwargs = mock_client.put_item.await_args.kwargs
        assert kwargs["ConditionExpression"] == "(attribute_not_exists(#rev))"
        assert "ExpressionAttributeValues" not in kwargs

    @pytest.mark.asyncio
    async def test_combines_a_condition_and_if_unchanged(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.put_item(
            KEY,
            {},
            condition=Condition("status", ConditionOperator.EQ, "paid"),
            if_unchanged=new_revision("r-1"),
        )

        assert mock_client.put_item.await_args.kwargs["ConditionExpression"] == (
            "(#f0 = :f0) AND (#rev = :rev)"
        )

    @pytest.mark.asyncio
    async def test_refuses_a_revision_that_did_not_come_from_a_read(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        # A variable that was never assigned would otherwise turn a concurrency
        # check into no check at all, which is the failure nothing would notice.
        with pytest.raises(InvalidRevisionError):
            await datastore.put_item(KEY, {}, if_unchanged=Revision())
        mock_client.put_item.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reports_a_refused_write_as_a_condition_failure(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.put_item.side_effect = refused(mock_client)

        with pytest.raises(ConditionalCheckFailedError):
            await datastore.put_item(KEY, {}, if_unchanged=new_revision("r-1"))


class TestDeleteItem:
    @pytest.mark.asyncio
    async def test_reports_a_refused_delete_as_a_condition_failure(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.delete_item.side_effect = refused(mock_client)

        with pytest.raises(ConditionalCheckFailedError):
            await datastore.delete_item(
                KEY, condition=Condition("status", ConditionOperator.EQ, "x")
            )

    @pytest.mark.asyncio
    async def test_wraps_provider_errors(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.delete_item.side_effect = RuntimeError("timeout")

        with pytest.raises(DatastoreError):
            await datastore.delete_item(KEY)


class TestUpdateItem:
    @pytest.mark.asyncio
    async def test_carries_an_existence_precondition_so_it_never_creates(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        # DynamoDB's UpdateItem is an upsert and Firestore's is not. The contract
        # normalises to the stricter of the two, and this is where that happens.
        await datastore.update_item(KEY, [Set(["status"], "shipped")])

        assert mock_client.update_item.await_args.kwargs["ConditionExpression"] == (
            "(attribute_exists(#ex0))"
        )

    @pytest.mark.asyncio
    async def test_builds_set_remove_and_increment_into_one_expression(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.update_item(
            KEY,
            [
                Set(["status"], "shipped"),
                Increment(["attempts"], 1),
                Remove(["holdReason"]),
            ],
        )

        kwargs = mock_client.update_item.await_args.kwargs
        assert kwargs["UpdateExpression"] == (
            "SET #urev = :urev, #u0_0 = :u0, #u1_0 = if_not_exists(#u1_0, :uz1) + :u1 REMOVE #u2_0"
        )

    @pytest.mark.asyncio
    async def test_asks_for_the_old_item_so_a_refusal_can_be_told_apart(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.update_item(KEY, [Set(["status"], "x")])

        assert (
            mock_client.update_item.await_args.kwargs["ReturnValuesOnConditionCheckFailure"]
            == "ALL_OLD"
        )

    @pytest.mark.asyncio
    async def test_tells_an_absent_item_from_a_condition_that_did_not_hold(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.update_item.side_effect = refused(mock_client)

        with pytest.raises(NotFoundError):
            await datastore.update_item(KEY, [Set(["status"], "x")])

    @pytest.mark.asyncio
    async def test_reports_a_condition_failure_where_the_item_was_there(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.update_item.side_effect = refused(mock_client, {"customerId": {"S": "c-1"}})

        with pytest.raises(ConditionalCheckFailedError):
            await datastore.update_item(KEY, [Set(["status"], "x")])

    @pytest.mark.asyncio
    async def test_refuses_more_operations_than_the_narrowest_store_takes(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        with pytest.raises(TooManyOperationsError):
            await datastore.update_item(KEY, [Set([f"f{i}"], i) for i in range(11)])
        mock_client.update_item.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_refuses_an_update_that_changes_nothing(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        with pytest.raises(DatastoreError):
            await datastore.update_item(KEY, [])
        mock_client.update_item.assert_not_awaited()


class TestQueryAndScan:
    @pytest.mark.asyncio
    async def test_a_query_names_the_partition_attribute_the_table_keys_on(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.query.return_value = {"Items": []}

        await datastore.query(QueryParams(partition="c-1")).items()

        kwargs = mock_client.query.await_args.kwargs
        assert kwargs["KeyConditionExpression"] == "#k0 = :k0"
        assert kwargs["ExpressionAttributeNames"]["#k0"] == "customerId"

    @pytest.mark.asyncio
    async def test_a_query_on_an_index_reads_the_index_key_schema(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.query.return_value = {"Items": []}

        await datastore.query(QueryParams(partition="active", index_name="byStatus")).items()

        kwargs = mock_client.query.await_args.kwargs
        assert kwargs["IndexName"] == "byStatus"
        assert kwargs["ExpressionAttributeNames"]["#k0"] == "status"

    @pytest.mark.asyncio
    async def test_a_projection_asks_for_the_key_fields_and_the_revision(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        # Without them a returned item cannot be identified, and a projected
        # read would produce a revision no later write could use.
        mock_client.query.return_value = {"Items": []}

        await datastore.query(QueryParams(partition="c-1", projection=["status"])).items()

        names = mock_client.query.await_args.kwargs["ExpressionAttributeNames"]
        assert names["#p0"] == "status"
        assert set(names.values()) >= {"status", "customerId", "orderId", REVISION_FIELD}

    @pytest.mark.asyncio
    async def test_a_query_returns_a_revision_with_every_item(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.query.return_value = {
            "Items": [
                {
                    "customerId": {"S": "c-1"},
                    "orderId": {"S": "o-1"},
                    REVISION_FIELD: {"S": "r-1"},
                }
            ]
        }

        results = await datastore.query(QueryParams(partition="c-1")).items()

        assert results[0].revision == new_revision("r-1")
        assert REVISION_FIELD not in results[0].item

    @pytest.mark.asyncio
    async def test_a_scan_names_no_index_and_no_read_consistency(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.scan.return_value = {"Items": []}

        await datastore.scan(ScanParams()).items()

        kwargs = mock_client.scan.await_args.kwargs
        assert "IndexName" not in kwargs
        assert "ConsistentRead" not in kwargs


class TestBatchGetItems:
    @pytest.mark.asyncio
    async def test_returns_a_revision_with_every_item(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.batch_get_item.return_value = {
            "Responses": {
                "test-table": [
                    {
                        "customerId": {"S": "c-1"},
                        "orderId": {"S": "o-1"},
                        REVISION_FIELD: {"S": "r-1"},
                    }
                ]
            }
        }

        result = await datastore.batch_get_items([KEY])

        assert result.items[0].item == {"customerId": "c-1", "orderId": "o-1"}
        assert result.items[0].revision == new_revision("r-1")
        assert result.unprocessed_keys == []

    @pytest.mark.asyncio
    async def test_splits_more_keys_than_one_request_takes(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.batch_get_item.return_value = {"Responses": {}}
        keys = [ItemKey(partition="c-1", sort=f"o-{i}") for i in range(150)]

        await datastore.batch_get_items(keys)

        assert mock_client.batch_get_item.await_count == 2
        first = mock_client.batch_get_item.await_args_list[0].kwargs["RequestItems"]
        assert len(first["test-table"]["Keys"]) == 100

    @pytest.mark.asyncio
    async def test_wraps_provider_errors(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.batch_get_item.side_effect = RuntimeError("timeout")

        with pytest.raises(DatastoreError):
            await datastore.batch_get_items([KEY])


class TestBatchWriteItems:
    @pytest.mark.asyncio
    async def test_writes_the_key_over_a_put_and_stamps_a_revision(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.batch_write_item.return_value = {}

        await datastore.batch_write_items([PutOperation(key=KEY, item={"total": 10})])

        requests = mock_client.batch_write_item.await_args.kwargs["RequestItems"]["test-table"]
        item = requests[0]["PutRequest"]["Item"]
        assert item["customerId"] == {"S": "c-1"}
        assert REVISION_FIELD in item

    @pytest.mark.asyncio
    async def test_splits_more_operations_than_one_request_takes(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        mock_client.batch_write_item.return_value = {}
        operations: list[PutOperation | DeleteOperation] = [
            DeleteOperation(key=ItemKey(partition="c-1", sort=f"o-{i}")) for i in range(30)
        ]

        await datastore.batch_write_items(operations)

        assert mock_client.batch_write_item.await_count == 2

    @pytest.mark.asyncio
    async def test_hands_back_what_it_could_not_apply(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        # Retried within the call, and what survives every retry is reported
        # rather than raised, so a caller can retry it with its own backoff.
        mock_client.batch_write_item.return_value = {
            "UnprocessedItems": {
                "test-table": [
                    {
                        "DeleteRequest": {
                            "Key": {"customerId": {"S": "c-1"}, "orderId": {"S": "o-1"}}
                        }
                    }
                ]
            }
        }

        result = await datastore.batch_write_items([DeleteOperation(key=KEY)])

        assert result.unprocessed_operations == [DeleteOperation(key=KEY)]


class TestAtomicWrite:
    @pytest.mark.asyncio
    async def test_carries_puts_updates_and_deletes_in_one_transaction(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.atomic_write(
            "c-1",
            [
                AtomicPut(key=KEY, item={"total": 10}),
                AtomicUpdate(
                    key=ItemKey(partition="c-1", sort="counter"),
                    operations=[Increment(["orders"], 1)],
                ),
                AtomicDelete(key=ItemKey(partition="c-1", sort="basket")),
            ],
        )

        items = mock_client.transact_write_items.await_args.kwargs["TransactItems"]
        assert [next(iter(item)) for item in items] == ["Put", "Update", "Delete"]

    @pytest.mark.asyncio
    async def test_refuses_an_operation_outside_the_partition_it_was_given(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        # DynamoDB would apply this. The contract is the narrowest of the
        # stores, and Cosmos DB's batch is scoped to one logical partition.
        with pytest.raises(DatastoreError, match="partition"):
            await datastore.atomic_write(
                "c-1", [AtomicDelete(key=ItemKey(partition="c-2", sort="o-1"))]
            )
        mock_client.transact_write_items.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_refuses_more_operations_than_the_narrowest_store_takes(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        operations = [AtomicDelete(key=ItemKey(partition="c-1", sort=f"o-{i}")) for i in range(101)]

        with pytest.raises(TooManyOperationsError):
            await datastore.atomic_write("c-1", operations)
        mock_client.transact_write_items.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_sends_nothing_for_an_empty_batch(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.atomic_write("c-1", [])

        mock_client.transact_write_items.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reports_a_cancellation_caused_by_a_precondition(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        error = mock_client.exceptions.TransactionCanceledException("cancelled")
        error.response = {
            "CancellationReasons": [{"Code": "None"}, {"Code": "ConditionalCheckFailed"}]
        }
        mock_client.transact_write_items.side_effect = error

        with pytest.raises(ConditionalCheckFailedError):
            await datastore.atomic_write("c-1", [AtomicDelete(key=KEY)])

    @pytest.mark.asyncio
    async def test_leaves_a_cancellation_the_caller_cannot_act_on_alone(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        error = mock_client.exceptions.TransactionCanceledException("cancelled")
        error.response = {"CancellationReasons": [{"Code": "TransactionConflict"}]}
        mock_client.transact_write_items.side_effect = error

        with pytest.raises(DatastoreError) as caught:
            await datastore.atomic_write("c-1", [AtomicDelete(key=KEY)])
        assert not isinstance(caught.value, ConditionalCheckFailedError)

    @pytest.mark.asyncio
    async def test_a_put_inside_a_batch_may_carry_if_unchanged(
        self, datastore: DynamoDBDatastore, mock_client: AsyncMock
    ) -> None:
        await datastore.atomic_write(
            "c-1", [AtomicPut(key=KEY, item={}, if_unchanged=new_revision("r-1"))]
        )

        put = mock_client.transact_write_items.await_args.kwargs["TransactItems"][0]["Put"]
        assert put["ConditionExpression"] == "(#rev = :rev)"
