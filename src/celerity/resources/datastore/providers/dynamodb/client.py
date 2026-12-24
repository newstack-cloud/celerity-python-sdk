"""DynamoDB datastore client and per-table datastore implementation."""

from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack
from functools import partial
from typing import TYPE_CHECKING, Any, cast

from celerity.resources.datastore.errors import (
    ConditionalCheckFailedError,
    DatastoreError,
    NotFoundError,
    TooManyOperationsError,
)
from celerity.resources.datastore.providers.dynamodb.expressions import (
    build_filter_expression,
    build_key_condition_expression,
    build_projection_expression,
    build_update_expression,
    build_write_condition,
    exists_condition,
)
from celerity.resources.datastore.providers.dynamodb.listing import (
    DynamoDBItemListing,
)
from celerity.resources.datastore.providers.dynamodb.marshall import (
    marshall_item,
    unmarshall_item,
)
from celerity.resources.datastore.providers.dynamodb.revision import (
    REVISION_FIELD,
    check_revision,
    next_revision,
    take_revision,
)
from celerity.resources.datastore.providers.dynamodb.schema import (
    SchemaCache,
    key_attributes,
    key_from,
    projected,
)
from celerity.resources.datastore.types import (
    MAX_ATOMIC_OPERATIONS,
    MAX_UPDATE_OPERATIONS,
    AtomicDelete,
    AtomicOperation,
    AtomicPut,
    AtomicUpdate,
    BatchGetResult,
    BatchWriteResult,
    ConditionExpression,
    Datastore,
    DatastoreClient,
    DeleteOperation,
    ItemKey,
    ItemListing,
    ItemResult,
    PutOperation,
    QueryParams,
    Revision,
    ScanParams,
    UpdateOperation,
    new_revision,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    import aioboto3
    from types_aiobotocore_dynamodb.client import DynamoDBClient

    from celerity.resources.datastore.providers.dynamodb.expressions import ExpressionResult
    from celerity.resources.datastore.providers.dynamodb.schema import TableSchema
    from celerity.resources.datastore.providers.dynamodb.types import (
        DynamoDBDatastoreConfig,
    )
    from celerity.types.telemetry import CelerityTracer

logger = logging.getLogger("celerity.datastore.dynamodb")

_MAX_BATCH_RETRIES = 5
_BATCH_BASE_DELAY = 0.05  # 50ms

_BATCH_GET_LIMIT = 100
"""DynamoDB takes at most a hundred keys in one BatchGetItem."""

_BATCH_WRITE_LIMIT = 25
"""DynamoDB takes at most twenty-five operations in one BatchWriteItem."""


class DynamoDBDatastoreClient(DatastoreClient):
    """DatastoreClient backed by aioboto3 DynamoDB."""

    def __init__(
        self,
        session: aioboto3.Session,
        config: DynamoDBDatastoreConfig,
        tracer: CelerityTracer | None = None,
        resource_ids: dict[str, str] | None = None,
        resource_regions: dict[str, str] | None = None,
    ) -> None:
        self._session = session
        self._config = config
        self._tracer = tracer
        self._resource_ids = resource_ids or {}
        self._resource_regions = resource_regions or {}
        self._exit_stack = AsyncExitStack()
        # One client per region, keyed by it, with the empty string standing for
        # the application's own. A single client was enough while every table was
        # one the deployment created for this application, since those are all in
        # its region. A table the blueprint declares as external may be anywhere,
        # and a service routes a request by the region the client was built for.
        self._clients: dict[str, DynamoDBClient] = {}
        # Keyed by region and table rather than table alone, since a table name
        # is only unique within one region and two regions may hold one of the
        # same name.
        self._schemas: dict[tuple[str, str], SchemaCache] = {}

    async def _ensure_client(self, region: str = "") -> DynamoDBClient:
        """Lazily create the DynamoDB client for a region on first use.

        An empty region is the application's own, which is what the
        deployment records for everything it created for this application.
        """
        client = self._clients.get(region)
        if client is None:
            kwargs: dict[str, Any] = {}
            # The recorded region where there is one, and the captured
            # configuration's otherwise, which is the application's own.
            if region or self._config.region:
                kwargs["region_name"] = region or self._config.region
            if self._config.endpoint_url:
                kwargs["endpoint_url"] = self._config.endpoint_url
            if self._config.credentials:
                kwargs["aws_access_key_id"] = self._config.credentials.access_key_id
                kwargs["aws_secret_access_key"] = self._config.credentials.secret_access_key
            client = await self._exit_stack.enter_async_context(
                self._session.client("dynamodb", **kwargs)
            )
            self._clients[region] = client
            logger.debug(
                "created DynamoDB client region=%s endpoint=%s",
                region or self._config.region,
                self._config.endpoint_url,
            )
        return client

    def datastore(self, name: str) -> Datastore:
        """Get a datastore handle for a named resource."""
        table_name = self._resource_ids.get(name)
        if not table_name:
            raise DatastoreError(f"No table name configured for resource {name!r}")
        # One schema cache per table, held on the client rather than the handle,
        # so that taking a handle per request still reads the key schema once
        # rather than once per request.
        region = self._resource_regions.get(name, "")
        for_region = partial(self._ensure_client, region)
        schemas = self._schemas.get((region, table_name))
        if schemas is None:
            schemas = SchemaCache(for_region, table_name)
            self._schemas[(region, table_name)] = schemas
        return DynamoDBDatastore(
            client_provider=for_region,
            table_name=table_name,
            schemas=schemas,
            tracer=self._tracer,
        )

    async def close(self) -> None:
        """Close the underlying client session."""
        await self._exit_stack.aclose()
        self._clients.clear()
        self._schemas.clear()


class DynamoDBDatastore(Datastore):
    """Per-table Datastore implementation using DynamoDB."""

    def __init__(
        self,
        client_provider: Callable[[], Awaitable[DynamoDBClient]],
        table_name: str,
        schemas: SchemaCache,
        tracer: CelerityTracer | None = None,
    ) -> None:
        self._client_provider = client_provider
        self._table_name = table_name
        self._schemas = schemas
        self._tracer = tracer

    # -------------------------------------------------------------------
    # Tracing helper
    # -------------------------------------------------------------------

    async def _traced(
        self,
        name: str,
        fn: Callable[..., Awaitable[Any]],
        attributes: dict[str, Any] | None = None,
    ) -> Any:
        """Execute *fn* within a tracer span if a tracer is available."""
        if not self._tracer:
            return await fn()
        return await self._tracer.with_span(name, lambda _span: fn(), attributes=attributes)

    # -------------------------------------------------------------------
    # Public API (thin wrappers that add tracing)
    # -------------------------------------------------------------------

    async def get_item(self, key: ItemKey) -> ItemResult | None:
        result: ItemResult | None = await self._traced(
            "celerity.datastore.get_item",
            lambda: self._get_item(key),
            attributes={"datastore.table": self._table_name},
        )
        return result

    async def put_item(
        self,
        key: ItemKey,
        item: dict[str, Any],
        *,
        if_unchanged: Revision | None = None,
        condition: ConditionExpression | None = None,
    ) -> Revision:
        check_revision(if_unchanged, self._table_name)
        result: Revision = await self._traced(
            "celerity.datastore.put_item",
            lambda: self._put_item(key, item, if_unchanged, condition),
            attributes={"datastore.table": self._table_name},
        )
        return result

    async def delete_item(
        self,
        key: ItemKey,
        *,
        if_unchanged: Revision | None = None,
        condition: ConditionExpression | None = None,
    ) -> None:
        check_revision(if_unchanged, self._table_name)
        await self._traced(
            "celerity.datastore.delete_item",
            lambda: self._delete_item(key, if_unchanged, condition),
            attributes={"datastore.table": self._table_name},
        )

    async def update_item(
        self,
        key: ItemKey,
        operations: Sequence[UpdateOperation],
        *,
        if_unchanged: Revision | None = None,
        condition: ConditionExpression | None = None,
    ) -> Revision:
        check_revision(if_unchanged, self._table_name)
        if not operations:
            raise DatastoreError(
                f"An update of table {self._table_name!r} changes nothing",
                resource=self._table_name,
            )
        if len(operations) > MAX_UPDATE_OPERATIONS:
            raise TooManyOperationsError(
                "update_item",
                MAX_UPDATE_OPERATIONS,
                len(operations),
                resource=self._table_name,
            )
        result: Revision = await self._traced(
            "celerity.datastore.update_item",
            lambda: self._update_item(key, operations, if_unchanged, condition),
            attributes={"datastore.table": self._table_name},
        )
        return result

    def query(self, params: QueryParams) -> ItemListing:
        return DynamoDBItemListing(
            client=self,
            operation="_execute_query",
            build_params=lambda schema: self._build_query_params(schema, params),
            limit=params.limit,
            initial_cursor=params.cursor,
        )

    def scan(self, params: ScanParams | None = None) -> ItemListing:
        return DynamoDBItemListing(
            client=self,
            operation="_execute_scan",
            build_params=lambda schema: self._build_scan_params(schema, params),
            limit=params.limit if params else None,
            initial_cursor=params.cursor if params else None,
        )

    async def batch_get_items(self, keys: list[ItemKey]) -> BatchGetResult:
        result: BatchGetResult = await self._traced(
            "celerity.datastore.batch_get_items",
            lambda: self._batch_get_items(keys),
            attributes={
                "datastore.table": self._table_name,
                "datastore.batch_size": len(keys),
            },
        )
        return result

    async def batch_write_items(
        self,
        operations: Sequence[PutOperation | DeleteOperation],
    ) -> BatchWriteResult:
        result: BatchWriteResult = await self._traced(
            "celerity.datastore.batch_write_items",
            lambda: self._batch_write_items(operations),
            attributes={
                "datastore.table": self._table_name,
                "datastore.batch_size": len(operations),
            },
        )
        return result

    async def atomic_write(
        self,
        partition: str | int,
        operations: Sequence[AtomicOperation],
    ) -> None:
        if not operations:
            return

        if len(operations) > MAX_ATOMIC_OPERATIONS:
            raise TooManyOperationsError(
                "atomic_write",
                MAX_ATOMIC_OPERATIONS,
                len(operations),
                resource=self._table_name,
            )

        # DynamoDB would take a wider transaction than this: any partition, any
        # table. The contract is the narrowest of the stores rather than the
        # widest, so a write DynamoDB would have applied is refused here when
        # Cosmos DB could not have.
        for operation in operations:
            if operation.key.partition != partition:
                raise DatastoreError(
                    f"An atomic write on table {self._table_name!r} is in partition "
                    f"{partition!r}, and an operation addresses "
                    f"{operation.key.partition!r}",
                    resource=self._table_name,
                )

        await self._traced(
            "celerity.datastore.atomic_write",
            lambda: self._atomic_write(operations),
            attributes={
                "datastore.table": self._table_name,
                "datastore.batch_size": len(operations),
            },
        )

    # -------------------------------------------------------------------
    # Implementation methods
    # -------------------------------------------------------------------

    async def _get_item(self, key: ItemKey) -> ItemResult | None:
        logger.debug("get_item %s %s", self._table_name, key)
        client = await self._client_provider()
        schema = await self._schemas.schema()

        try:
            response = await client.get_item(
                TableName=self._table_name,
                Key=marshall_item(key_attributes(schema, self._table_name, key)),
            )
        except DatastoreError:
            raise
        except Exception as exc:
            raise _wrap_error(exc, "get_item", self._table_name) from exc

        raw_item: dict[str, Any] | None = response.get("Item")
        if not raw_item:
            return None
        return take_revision(unmarshall_item(raw_item))

    async def _put_item(
        self,
        key: ItemKey,
        item: dict[str, Any],
        if_unchanged: Revision | None,
        condition: ConditionExpression | None,
    ) -> Revision:
        logger.debug("put_item %s %s", self._table_name, key)
        client = await self._client_provider()
        schema = await self._schemas.schema()

        revision = next_revision()
        # The key is written over the item rather than taken from it, so that an
        # item that does not carry its own key attributes is still addressable
        # and one that does cannot be written under a different key by accident.
        attributes = {
            **item,
            **key_attributes(schema, self._table_name, key),
            REVISION_FIELD: revision,
        }

        params: dict[str, Any] = {
            "TableName": self._table_name,
            "Item": marshall_item(attributes),
        }
        _apply_write_condition(params, build_write_condition(if_unchanged, condition))

        try:
            await client.put_item(**params)
        except client.exceptions.ConditionalCheckFailedException as exc:
            raise ConditionalCheckFailedError(
                str(exc), resource=self._table_name, cause=exc
            ) from exc
        except DatastoreError:
            raise
        except Exception as exc:
            raise _wrap_error(exc, "put_item", self._table_name) from exc

        return new_revision(revision)

    async def _delete_item(
        self,
        key: ItemKey,
        if_unchanged: Revision | None,
        condition: ConditionExpression | None,
    ) -> None:
        logger.debug("delete_item %s %s", self._table_name, key)
        client = await self._client_provider()
        schema = await self._schemas.schema()

        params: dict[str, Any] = {
            "TableName": self._table_name,
            "Key": marshall_item(key_attributes(schema, self._table_name, key)),
        }
        _apply_write_condition(params, build_write_condition(if_unchanged, condition))

        try:
            await client.delete_item(**params)
        except client.exceptions.ConditionalCheckFailedException as exc:
            raise ConditionalCheckFailedError(
                str(exc), resource=self._table_name, cause=exc
            ) from exc
        except DatastoreError:
            raise
        except Exception as exc:
            raise _wrap_error(exc, "delete_item", self._table_name) from exc

    async def _update_item(
        self,
        key: ItemKey,
        operations: Sequence[UpdateOperation],
        if_unchanged: Revision | None,
        condition: ConditionExpression | None,
    ) -> Revision:
        logger.debug("update_item %s %s", self._table_name, key)
        client = await self._client_provider()
        schema = await self._schemas.schema()

        revision = next_revision()
        update = build_update_expression(operations, revision, self._table_name)
        # DynamoDB's UpdateItem is an upsert: given a key that holds nothing it
        # creates the item. Firestore and Cosmos DB refuse, and the contract is
        # the stricter of the two, so an existence precondition goes on every
        # update here. Without it the same handler would create a half-populated
        # item on one store and report not-found on another.
        precondition = build_write_condition(
            if_unchanged, condition, exists_condition(schema.table)
        )
        # The existence check is always present, so there is always a condition.
        assert precondition is not None

        params: dict[str, Any] = {
            "TableName": self._table_name,
            "Key": marshall_item(key_attributes(schema, self._table_name, key)),
            "UpdateExpression": update.expression,
            "ConditionExpression": precondition.expression,
            "ExpressionAttributeNames": {
                **update.attribute_names,
                **precondition.attribute_names,
            },
            # So that a refusal can say whether the item was there. Without it,
            # "no such item" and "your condition did not hold" are the same error.
            "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
        }
        values = {**update.attribute_values, **precondition.attribute_values}
        if values:
            params["ExpressionAttributeValues"] = marshall_item(values)

        try:
            await client.update_item(**params)
        except client.exceptions.ConditionalCheckFailedException as exc:
            raise self._refused_update(exc) from exc
        except DatastoreError:
            raise
        except Exception as exc:
            raise _wrap_error(exc, "update_item", self._table_name) from exc

        return new_revision(revision)

    def _refused_update(self, exc: Exception) -> DatastoreError:
        """Say which of the two preconditions an update failed.

        Every update carries an existence check as well as whatever the caller
        asked for, so a refusal is ambiguous on its own. DynamoDB returns the old
        item with the refusal when there was one, so its absence is what
        distinguishes an item that was never there from a condition that did not
        hold.
        """
        returned = getattr(exc, "response", {}).get("Item")
        if not returned:
            return NotFoundError(
                f"No item found in table {self._table_name!r}",
                resource=self._table_name,
                cause=exc,
            )
        return ConditionalCheckFailedError(str(exc), resource=self._table_name, cause=exc)

    async def _batch_get_items(self, keys: list[ItemKey]) -> BatchGetResult:
        logger.debug("batch_get_items %s count=%d", self._table_name, len(keys))
        client = await self._client_provider()
        schema = await self._schemas.schema()

        items: list[ItemResult] = []
        unprocessed_keys: list[ItemKey] = []

        for chunk in _chunked(keys, _BATCH_GET_LIMIT):
            request_items: dict[str, Any] = {
                self._table_name: {
                    "Keys": [
                        marshall_item(key_attributes(schema, self._table_name, key))
                        for key in chunk
                    ]
                }
            }
            try:
                for attempt in range(_MAX_BATCH_RETRIES):
                    response = await client.batch_get_item(RequestItems=request_items)
                    for raw in response.get("Responses", {}).get(self._table_name, []):
                        items.append(take_revision(unmarshall_item(raw)))

                    unprocessed = response.get("UnprocessedKeys", {})
                    if not unprocessed or self._table_name not in unprocessed:
                        break

                    request_items = {self._table_name: unprocessed[self._table_name]}
                    if attempt < _MAX_BATCH_RETRIES - 1:
                        await asyncio.sleep(_BATCH_BASE_DELAY * (2**attempt))
                else:
                    # Handed back rather than raised: the contract's answer to a
                    # store that can partly fail is the list of what it did not
                    # do, so the caller can retry with its own backoff.
                    unprocessed_keys.extend(
                        key_from(schema, unmarshall_item(raw))
                        for raw in request_items[self._table_name].get("Keys", [])
                    )
            except DatastoreError:
                raise
            except Exception as exc:
                raise _wrap_error(exc, "batch_get_items", self._table_name) from exc

        return BatchGetResult(items=items, unprocessed_keys=unprocessed_keys)

    async def _batch_write_items(
        self,
        operations: Sequence[PutOperation | DeleteOperation],
    ) -> BatchWriteResult:
        logger.debug("batch_write_items %s count=%d", self._table_name, len(operations))
        client = await self._client_provider()
        schema = await self._schemas.schema()

        unprocessed_operations: list[PutOperation | DeleteOperation] = []

        for chunk in _chunked(list(operations), _BATCH_WRITE_LIMIT):
            request_items: dict[str, list[Any]] = {
                self._table_name: [self._write_request(schema, op) for op in chunk]
            }
            try:
                for attempt in range(_MAX_BATCH_RETRIES):
                    response = await client.batch_write_item(RequestItems=request_items)
                    unprocessed = response.get("UnprocessedItems", {})
                    if not unprocessed or self._table_name not in unprocessed:
                        break

                    request_items = {self._table_name: list(unprocessed[self._table_name])}
                    if attempt < _MAX_BATCH_RETRIES - 1:
                        await asyncio.sleep(_BATCH_BASE_DELAY * (2**attempt))
                else:
                    unprocessed_operations.extend(
                        self._operation_from(schema, request)
                        for request in request_items[self._table_name]
                    )
            except DatastoreError:
                raise
            except Exception as exc:
                raise _wrap_error(exc, "batch_write_items", self._table_name) from exc

        return BatchWriteResult(unprocessed_operations=unprocessed_operations)

    def _write_request(
        self,
        schema: TableSchema,
        operation: PutOperation | DeleteOperation,
    ) -> dict[str, Any]:
        key = key_attributes(schema, self._table_name, operation.key)
        if isinstance(operation, PutOperation):
            item = {**operation.item, **key, REVISION_FIELD: next_revision()}
            return {"PutRequest": {"Item": marshall_item(item)}}
        return {"DeleteRequest": {"Key": marshall_item(key)}}

    def _operation_from(
        self,
        schema: TableSchema,
        request: dict[str, Any],
    ) -> PutOperation | DeleteOperation:
        if "PutRequest" in request:
            item = unmarshall_item(request["PutRequest"]["Item"])
            key = key_from(schema, item)
            item.pop(REVISION_FIELD, None)
            return PutOperation(key=key, item=item)
        return DeleteOperation(
            key=key_from(schema, unmarshall_item(request["DeleteRequest"]["Key"]))
        )

    async def _atomic_write(self, operations: Sequence[AtomicOperation]) -> None:
        logger.debug("atomic_write %s count=%d", self._table_name, len(operations))
        client = await self._client_provider()
        schema = await self._schemas.schema()

        items = [self._transact_item(schema, operation) for operation in operations]

        try:
            await client.transact_write_items(TransactItems=cast("Any", items))
        except client.exceptions.TransactionCanceledException as exc:
            if _cancelled_by_condition(exc):
                raise ConditionalCheckFailedError(
                    str(exc), resource=self._table_name, cause=exc
                ) from exc
            raise _wrap_error(exc, "atomic_write", self._table_name) from exc
        except DatastoreError:
            raise
        except Exception as exc:
            raise _wrap_error(exc, "atomic_write", self._table_name) from exc

    def _transact_item(
        self,
        schema: TableSchema,
        operation: AtomicOperation,
    ) -> dict[str, Any]:
        key = marshall_item(key_attributes(schema, self._table_name, operation.key))

        if isinstance(operation, AtomicDelete):
            check_revision(operation.if_unchanged, self._table_name)
            params: dict[str, Any] = {"TableName": self._table_name, "Key": key}
            _apply_write_condition(
                params, build_write_condition(operation.if_unchanged, operation.condition)
            )
            return {"Delete": params}

        if isinstance(operation, AtomicUpdate):
            check_revision(operation.if_unchanged, self._table_name)
            if len(operation.operations) > MAX_UPDATE_OPERATIONS:
                raise TooManyOperationsError(
                    "an update inside atomic_write",
                    MAX_UPDATE_OPERATIONS,
                    len(operation.operations),
                    resource=self._table_name,
                )
            update = build_update_expression(
                operation.operations, next_revision(), self._table_name
            )
            precondition = build_write_condition(
                operation.if_unchanged, operation.condition, exists_condition(schema.table)
            )
            # The existence check is always present.
            assert precondition is not None
            params = {
                "TableName": self._table_name,
                "Key": key,
                "UpdateExpression": update.expression,
                "ConditionExpression": precondition.expression,
                "ExpressionAttributeNames": {
                    **update.attribute_names,
                    **precondition.attribute_names,
                },
            }
            values = {**update.attribute_values, **precondition.attribute_values}
            if values:
                params["ExpressionAttributeValues"] = marshall_item(values)
            return {"Update": params}

        # A put inside a batch may carry if_unchanged but not an arbitrary
        # condition: Cosmos DB would need the read its batch forbids, so the
        # portable shape is the narrower one.
        # The union has three members and the other two are handled above.
        assert isinstance(operation, AtomicPut)
        check_revision(operation.if_unchanged, self._table_name)
        item = {
            **operation.item,
            **key_attributes(schema, self._table_name, operation.key),
            REVISION_FIELD: next_revision(),
        }
        params = {"TableName": self._table_name, "Item": marshall_item(item)}
        _apply_write_condition(params, build_write_condition(operation.if_unchanged, None))
        return {"Put": params}

    async def _execute_query(self, **params: Any) -> dict[str, Any]:
        """Execute a DynamoDB query. Called by DynamoDBItemListing."""
        logger.debug("query %s", self._table_name)
        client = await self._client_provider()
        try:
            response = await client.query(**params)
            result: dict[str, Any] = dict(response)
            raw_items: list[dict[str, Any]] = result.get("Items", [])
            result["Items"] = [unmarshall_item(item) for item in raw_items]
            return result
        except Exception as exc:
            raise _wrap_error(exc, "query", self._table_name) from exc

    async def _execute_scan(self, **params: Any) -> dict[str, Any]:
        """Execute a DynamoDB scan. Called by DynamoDBItemListing."""
        logger.debug("scan %s", self._table_name)
        client = await self._client_provider()
        try:
            response = await client.scan(**params)
            result: dict[str, Any] = dict(response)
            raw_items: list[dict[str, Any]] = result.get("Items", [])
            result["Items"] = [unmarshall_item(item) for item in raw_items]
            return result
        except Exception as exc:
            raise _wrap_error(exc, "scan", self._table_name) from exc

    async def schema(self) -> TableSchema:
        """The table's key schema, for the listing that builds its own request."""
        return await self._schemas.schema()

    def _build_query_params(self, schema: TableSchema, params: QueryParams) -> dict[str, Any]:
        """Build the DynamoDB query request parameters."""
        keys = schema.keys_for(self._table_name, params.index_name)
        key_expr = build_key_condition_expression(
            keys,
            params.partition,
            params.range_condition,
            self._table_name,
        )

        request: dict[str, Any] = {
            "TableName": self._table_name,
            "KeyConditionExpression": key_expr.expression,
            "ExpressionAttributeNames": {**key_expr.attribute_names},
            "ExpressionAttributeValues": marshall_item(key_expr.attribute_values),
            "ScanIndexForward": params.scan_forward,
        }

        if params.index_name:
            request["IndexName"] = params.index_name

        if params.projection:
            projection = build_projection_expression(
                projected(schema, keys, params.projection, REVISION_FIELD)
            )
            request["ProjectionExpression"] = projection.expression
            request["ExpressionAttributeNames"].update(projection.attribute_names)

        if params.filter_condition:
            filter_expr = build_filter_expression(params.filter_condition)
            request["FilterExpression"] = filter_expr.expression
            request["ExpressionAttributeNames"].update(filter_expr.attribute_names)
            request["ExpressionAttributeValues"].update(marshall_item(filter_expr.attribute_values))

        return request

    def _build_scan_params(
        self,
        schema: TableSchema,
        params: ScanParams | None,
    ) -> dict[str, Any]:
        """Build the DynamoDB scan request parameters.

        No index: scanning a named index is not in the portable contract, since
        three of the stores it is written against have no index a query can name
        and on PostgreSQL the planner chooses one.
        """
        request: dict[str, Any] = {"TableName": self._table_name}

        if params is None:
            return request

        names: dict[str, str] = {}
        values: dict[str, Any] = {}

        if params.projection:
            projection = build_projection_expression(
                projected(schema, schema.table, params.projection, REVISION_FIELD)
            )
            request["ProjectionExpression"] = projection.expression
            names.update(projection.attribute_names)

        if params.filter_condition:
            filter_expr = build_filter_expression(params.filter_condition)
            request["FilterExpression"] = filter_expr.expression
            names.update(filter_expr.attribute_names)
            values.update(marshall_item(filter_expr.attribute_values))

        if names:
            request["ExpressionAttributeNames"] = names
        if values:
            request["ExpressionAttributeValues"] = values

        return request


def _apply_write_condition(
    params: dict[str, Any],
    condition: ExpressionResult | None,
) -> None:
    """Merge a precondition into a request, leaving an unconditional write free
    of an empty expression.

    DynamoDB rejects an empty ``ExpressionAttributeValues`` map rather than
    ignoring it, and a condition built only from ``exists`` or ``not_exists``
    contributes no values at all.
    """
    if condition is None:
        return
    params["ConditionExpression"] = condition.expression
    if condition.attribute_names:
        params["ExpressionAttributeNames"] = {
            **params.get("ExpressionAttributeNames", {}),
            **condition.attribute_names,
        }
    if condition.attribute_values:
        params["ExpressionAttributeValues"] = {
            **params.get("ExpressionAttributeValues", {}),
            **marshall_item(condition.attribute_values),
        }


def _cancelled_by_condition(exc: Exception) -> bool:
    """Whether a transaction was cancelled because one of its preconditions did
    not hold, as opposed to for a reason the caller cannot act on such as a
    capacity limit or a conflicting transaction.

    DynamoDB reports every cancellation the same way and puts the reason for
    each operation in ``CancellationReasons``, so the distinction the contract
    draws has to be read from there.
    """
    reasons = getattr(exc, "response", {}).get("CancellationReasons", [])
    return any(reason.get("Code") == "ConditionalCheckFailed" for reason in reasons)


def _chunked(items: list[Any], size: int) -> list[list[Any]]:
    return [items[start : start + size] for start in range(0, len(items), size)]


def _wrap_error(exc: Exception, operation: str, table_name: str) -> DatastoreError:
    """Wrap a provider exception in DatastoreError."""
    return DatastoreError(
        f"DynamoDB {operation} failed: {exc}",
        resource=table_name,
        cause=exc,
    )
