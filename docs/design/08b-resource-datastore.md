# Phase 8b: Datastore Resource (DynamoDB)

## Objective

Implement the datastore resource abstraction with a DynamoDB provider via `aioboto3`. The datastore follows a two-level pattern: `DatastoreClient` manages the connection and yields per-table `Datastore` handles. Supports get, put, delete, query, scan, and batch operations with a type-safe expression builder that converts condition dataclasses to DynamoDB expression syntax.

## Dependencies

- Phase 8 (Shared) -- resource links, config, tokens, layer patterns
- `aioboto3` -- async DynamoDB client

## Node SDK Reference

- `celerity-node-sdk/packages/datastore/src/types.ts` -- Datastore, DatastoreClient ABCs, ItemKey, option/result types
- `celerity-node-sdk/packages/datastore/src/errors.ts` -- DatastoreError, ConditionalCheckFailedError
- `celerity-node-sdk/packages/datastore/src/providers/dynamodb/dynamodb-datastore-client.ts` -- Client creation
- `celerity-node-sdk/packages/datastore/src/providers/dynamodb/dynamodb-datastore.ts` -- Full implementation
- `celerity-node-sdk/packages/datastore/src/providers/dynamodb/expressions.ts` -- Expression builder
- `celerity-node-sdk/packages/datastore/src/providers/dynamodb/listing.ts` -- Paginated query/scan iterator

## Module Layout

```
src/celerity/resources/datastore/
├── __init__.py              # Re-exports Datastore, DatastoreClient, get_datastore, DEFAULT_DATASTORE_TOKEN, etc.
├── types.py                 # DatastoreClient, Datastore ABCs, ItemKey, all option/result types
├── errors.py                # DatastoreError, ConditionalCheckFailedError
├── factory.py               # create_datastore_client()
├── params.py                # DatastoreParam marker, DatastoreResource alias, datastore_token(), get_datastore()
├── layer.py                 # DatastoreLayer
└── providers/
    └── dynamodb/
        ├── __init__.py
        ├── types.py         # DynamoDBDatastoreConfig
        ├── config.py        # capture_dynamodb_config()
        ├── expressions.py   # build_key_condition_expression, build_filter_expression
        ├── client.py        # DynamoDBDatastoreClient, DynamoDBDatastore
        └── listing.py       # DynamoDBItemListing (AsyncIterator for query/scan)
```

## API Surface

### DatastoreClient ABC

```python
class DatastoreClient(ABC):
    """Top-level datastore client managing the provider connection.

    Resource name to provider-specific identifier mapping (e.g.
    DynamoDB table name) is resolved at construction time so
    ``datastore()`` takes only the logical resource name.
    """

    @abstractmethod
    def datastore(self, name: str) -> Datastore:
        """Get a datastore handle for a named resource.

        Args:
            name: The logical resource name. The provider maps this
                to a physical identifier internally.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying client session."""
```

### Datastore ABC

```python
class Datastore(ABC):
    """Per-table datastore handle with full DynamoDB-like API."""

    @abstractmethod
    async def get_item(
        self,
        key: ItemKey,
        options: GetItemOptions | None = None,
    ) -> dict[str, Any] | None: ...

    @abstractmethod
    async def put_item(
        self,
        item: dict[str, Any],
        options: PutItemOptions | None = None,
    ) -> None: ...

    @abstractmethod
    async def delete_item(
        self,
        key: ItemKey,
        options: DeleteItemOptions | None = None,
    ) -> None: ...

    @abstractmethod
    def query(
        self,
        params: QueryParams,
    ) -> ItemListing: ...

    @abstractmethod
    def scan(
        self,
        params: ScanParams | None = None,
    ) -> ItemListing: ...

    @abstractmethod
    async def batch_get_items(
        self,
        keys: list[ItemKey],
        options: BatchGetItemsOptions | None = None,
    ) -> list[dict[str, Any]]: ...

    @abstractmethod
    async def batch_write_items(
        self,
        operations: list[PutOperation | DeleteOperation],
    ) -> None: ...
```

### ItemKey and Option Types

```python
# celerity/resources/datastore/types.py

type ItemKey = dict[str, Any]
"""Partition key and optional sort key: {"pk": "user-1", "sk": "profile"}."""

@dataclass(frozen=True)
class GetItemOptions:
    consistent_read: bool = False
    projection: list[str] | None = None

@dataclass(frozen=True)
class PutItemOptions:
    condition: ConditionExpression | None = None

@dataclass(frozen=True)
class DeleteItemOptions:
    condition: ConditionExpression | None = None

@dataclass(frozen=True)
class BatchGetItemsOptions:
    consistent_read: bool = False
    projection: list[str] | None = None

@dataclass(frozen=True)
class PutOperation:
    item: dict[str, Any]

@dataclass(frozen=True)
class DeleteOperation:
    key: ItemKey

@dataclass(frozen=True)
class QueryParams:
    key_condition: KeyCondition
    range_condition: RangeCondition | None = None
    filter_condition: ConditionExpression | None = None
    index_name: str | None = None
    scan_forward: bool = True
    consistent_read: bool = False
    limit: int | None = None
    cursor: str | None = None
    projection: list[str] | None = None

@dataclass(frozen=True)
class ScanParams:
    filter_condition: ConditionExpression | None = None
    limit: int | None = None
    cursor: str | None = None
    projection: list[str] | None = None
```

### Query Expression Types

```python
# celerity/resources/datastore/types.py

@dataclass(frozen=True)
class KeyCondition:
    """Partition key equality condition (always required for query)."""
    key: str
    value: Any

@dataclass(frozen=True)
class RangeCondition:
    """Sort key condition for queries."""
    key: str
    operator: RangeOperator
    value: Any
    value2: Any | None = None  # Only for "between"

class RangeOperator(StrEnum):
    EQ = "eq"
    LT = "lt"
    LE = "le"
    GT = "gt"
    GE = "ge"
    BETWEEN = "between"
    STARTS_WITH = "starts_with"

@dataclass(frozen=True)
class Condition:
    """Filter condition for query/scan or conditional writes."""
    field: str
    operator: ConditionOperator
    value: Any = None          # Not used for "exists"
    value2: Any | None = None  # Only for "between"

class ConditionOperator(StrEnum):
    EQ = "eq"
    NE = "ne"
    LT = "lt"
    LE = "le"
    GT = "gt"
    GE = "ge"
    BETWEEN = "between"
    STARTS_WITH = "starts_with"
    CONTAINS = "contains"
    EXISTS = "exists"

@dataclass(frozen=True)
class AndGroup:
    """A group of conditions combined with AND logic. All conditions must be true."""
    and_: list[ConditionExpression]

@dataclass(frozen=True)
class OrGroup:
    """A group of conditions combined with OR logic. At least one must be true."""
    or_: list[ConditionExpression]

type ConditionExpression = Condition | list[Condition] | AndGroup | OrGroup
"""One or more conditions combined with logical operators.

A single Condition, a list of Conditions (implicit AND), or explicit
AndGroup/OrGroup for compound logic with recursive nesting.
"""
```

#### Composite Expression Examples

```python
# Single condition (unchanged)
Condition("status", ConditionOperator.EQ, "active")

# List of conditions (implicit AND)
[Condition("status", ConditionOperator.EQ, "active"), Condition("age", ConditionOperator.GT, 18)]
# -> "#f0 = :f0 AND #f1 > :f1"

# Explicit AND group
AndGroup(and_=[Condition("status", ConditionOperator.EQ, "active"), Condition("age", ConditionOperator.GT, 18)])
# -> "#f0 = :f0 AND #f1 > :f1"

# OR group
OrGroup(or_=[Condition("status", ConditionOperator.EQ, "active"), Condition("status", ConditionOperator.EQ, "pending")])
# -> "#f0 = :f0 OR #f1 = :f1"

# Nested (AND containing OR)
AndGroup(and_=[
    Condition("age", ConditionOperator.GT, 18),
    OrGroup(or_=[
        Condition("status", ConditionOperator.EQ, "active"),
        Condition("status", ConditionOperator.EQ, "pending"),
    ]),
])
# -> "#f0 > :f0 AND (#f1 = :f1 OR #f2 = :f2)"
```

### ItemListing (AsyncIterator)

```python
class ItemListing(ABC):
    """Async iterator over query/scan results with cursor-based pagination."""

    @abstractmethod
    def __aiter__(self) -> AsyncIterator[dict[str, Any]]: ...

    @abstractmethod
    async def __anext__(self) -> dict[str, Any]: ...

    @abstractmethod
    async def items(self) -> list[dict[str, Any]]:
        """Fetch all remaining items into a list."""

    @abstractmethod
    def cursor(self) -> str | None:
        """Return the cursor for resuming pagination, or None if exhausted."""
```

### Expression Builder

```python
# celerity/resources/datastore/providers/dynamodb/expressions.py

@dataclass
class ExpressionResult:
    """Result of building a DynamoDB expression."""
    expression: str
    attribute_names: dict[str, str]
    attribute_values: dict[str, Any]

def build_key_condition_expression(
    key_condition: KeyCondition,
    range_condition: RangeCondition | None = None,
) -> ExpressionResult:
    """Build a KeyConditionExpression from key and optional range conditions.

    Uses #k0/:k0 indexed placeholders for the partition key and
    #k1/:k1 for the sort key to avoid reserved word conflicts.

    Examples:
        KeyCondition("userId", "user-1")
        -> "#k0 = :k0"

        KeyCondition("userId", "user-1") + RangeCondition("createdAt", RangeOperator.GE, "2024-01")
        -> "#k0 = :k0 AND #k1 >= :k1"

        KeyCondition("userId", "user-1") + RangeCondition("sk", RangeOperator.BETWEEN, "a", "z")
        -> "#k0 = :k0 AND #k1 BETWEEN :k1a AND :k1b"

        KeyCondition("userId", "user-1") + RangeCondition("title", RangeOperator.STARTS_WITH, "Hello")
        -> "#k0 = :k0 AND begins_with(#k1, :k1)"
    """

def build_filter_expression(
    conditions: ConditionExpression,
) -> ExpressionResult:
    """Build a FilterExpression (or ConditionExpression for writes).

    Supports single conditions, lists of conditions (implicit AND),
    and explicit AndGroup/OrGroup with recursive nesting.
    Uses #f/:f prefixed placeholders with an incrementing counter
    for unique names across arbitrarily deep expression trees.

    Handles all ConditionOperator variants:
        EQ         -> "#f0 = :f0"
        NE         -> "#f0 <> :f0"
        LT         -> "#f0 < :f0"
        LE         -> "#f0 <= :f0"
        GT         -> "#f0 > :f0"
        GE         -> "#f0 >= :f0"
        BETWEEN    -> "#f0 BETWEEN :f0a AND :f0b"
        STARTS_WITH -> "begins_with(#f0, :f0)"
        CONTAINS   -> "contains(#f0, :f0)"
        EXISTS     -> "attribute_exists(#f0)"

    Parenthesization rules for composite expressions:
    - Root-level groups: no parentheses
    - Nested groups with multiple children: wrapped in (...)
    - Single-child groups: unwrapped (simplified)
    """

def merge_expressions(
    *results: ExpressionResult,
) -> ExpressionResult:
    """Merge multiple ExpressionResults with AND, combining name/value maps."""
```

### DynamoDB Provider -- Config

```python
# celerity/resources/datastore/providers/dynamodb/types.py

@dataclass(frozen=True)
class DynamoDBDatastoreConfig:
    table_name: str
    region: str | None = None
    endpoint_url: str | None = None  # For local DynamoDB / LocalStack

# celerity/resources/datastore/providers/dynamodb/config.py

def capture_dynamodb_config(
    config_namespace: ConfigNamespace,
    config_key: str,
) -> DynamoDBDatastoreConfig:
    """Resolve DynamoDB config from resource link config keys.

    Config keys read:
        {configKey}_tableName   (required)
        {configKey}_region      (optional, falls back to AWS_REGION env)
        {configKey}_endpoint    (optional, for local development)
    """
```

### DynamoDB Provider -- Client

```python
# celerity/resources/datastore/providers/dynamodb/client.py

class DynamoDBDatastoreClient(DatastoreClient):
    """DatastoreClient backed by aioboto3 DynamoDB."""

    def __init__(
        self,
        session: aioboto3.Session,
        config: DynamoDBDatastoreConfig,
        tracer: CelerityTracer | None = None,
        resource_ids: dict[str, str] | None = None,
    ) -> None:
        self._session = session
        self._config = config
        self._tracer = tracer
        self._resource_ids = resource_ids or {}
        self._client: Any | None = None

    def datastore(self, name: str) -> Datastore:
        table_name = self._resource_ids.get(name)
        if not table_name:
            raise DatastoreError(f"No table name configured for resource {name!r}")
        return DynamoDBDatastore(
            client=self._client,
            table_name=table_name,
            tracer=self._tracer,
        )

    async def close(self) -> None:
        if self._client:
            await self._client.__aexit__(None, None, None)

class DynamoDBDatastore(Datastore):
    """Per-table Datastore implementation using DynamoDB."""

    def __init__(self, client, table_name, tracer) -> None: ...

    async def get_item(self, key, options=None):
        """Calls dynamodb.get_item with optional ConsistentRead and ProjectionExpression."""

    async def put_item(self, item, options=None):
        """Calls dynamodb.put_item. If options.condition is set, builds a
        ConditionExpression. Catches ConditionalCheckFailedException and
        wraps it as ConditionalCheckFailedError."""

    async def delete_item(self, key, options=None):
        """Calls dynamodb.delete_item. Supports conditional deletes like put_item."""

    def query(self, params):
        """Returns a DynamoDBItemListing configured for query.

        Builds KeyConditionExpression from params.key_condition + params.range_condition.
        Optionally builds FilterExpression from params.filter_condition.
        Passes IndexName, ScanIndexForward, ConsistentRead, Limit, ExclusiveStartKey.
        """
        return DynamoDBItemListing(...)

    def scan(self, params=None):
        """Returns a DynamoDBItemListing configured for scan.

        Optionally builds FilterExpression from params.filter_condition.
        Passes Limit, ExclusiveStartKey.
        """
        return DynamoDBItemListing(...)

    async def batch_get_items(self, keys, options=None):
        """Calls dynamodb.batch_get_item.

        Handles UnprocessedKeys by retrying with exponential backoff
        until all items are fetched or max retries exceeded.
        """

    async def batch_write_items(self, operations):
        """Calls dynamodb.batch_write_item.

        Converts PutOperation/DeleteOperation to DynamoDB request format.
        Handles UnprocessedItems by retrying with exponential backoff
        until all writes complete or max retries exceeded.
        """
```

### DynamoDB Provider -- Listing (Paginated Iterator)

```python
# celerity/resources/datastore/providers/dynamodb/listing.py

class DynamoDBItemListing(ItemListing):
    """AsyncIterator that lazily paginates through DynamoDB query/scan results.

    Each page fetches up to `limit` items (or DynamoDB's default page size).
    The cursor is a base64-encoded JSON serialization of DynamoDB's
    ExclusiveStartKey, allowing pagination to be resumed across requests.

    Usage:
        listing = datastore.query(params)

        # Iterate one at a time
        async for item in listing:
            print(item)

        # Or fetch all at once
        items = await listing.items()

        # Get cursor for next page
        next_cursor = listing.cursor()
    """

    def __init__(
        self,
        client: Any,
        operation: str,     # "query" or "scan"
        request_params: dict[str, Any],
        limit: int | None,
        initial_cursor: str | None,
    ) -> None:
        self._client = client
        self._operation = operation
        self._request_params = request_params
        self._limit = limit
        self._buffer: list[dict[str, Any]] = []
        self._buffer_index: int = 0
        self._last_evaluated_key: dict[str, Any] | None = (
            _decode_cursor(initial_cursor) if initial_cursor else None
        )
        self._exhausted: bool = False
        self._page_fetched: bool = False

    def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        return self

    async def __anext__(self) -> dict[str, Any]:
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

    async def items(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        async for item in self:
            result.append(item)
        return result

    def cursor(self) -> str | None:
        if self._exhausted:
            return None
        if self._last_evaluated_key:
            return _encode_cursor(self._last_evaluated_key)
        return None

    async def _fetch_page(self) -> None:
        """Fetch the next page of results from DynamoDB."""
        params = {**self._request_params}
        if self._last_evaluated_key:
            params["ExclusiveStartKey"] = self._last_evaluated_key
        if self._limit:
            params["Limit"] = self._limit

        response = await getattr(self._client, self._operation)(**params)
        self._buffer = response.get("Items", [])
        self._buffer_index = 0
        self._last_evaluated_key = response.get("LastEvaluatedKey")
        if not self._last_evaluated_key:
            self._exhausted = True


def _encode_cursor(key: dict[str, Any]) -> str:
    """Base64-encode a DynamoDB LastEvaluatedKey for use as a cursor."""
    import base64
    import json
    return base64.urlsafe_b64encode(json.dumps(key).encode()).decode()


def _decode_cursor(cursor: str) -> dict[str, Any]:
    """Decode a cursor back to a DynamoDB ExclusiveStartKey."""
    import base64
    import json
    return json.loads(base64.urlsafe_b64decode(cursor.encode()).decode())
```

### Error Types

```python
# celerity/resources/datastore/errors.py

class DatastoreError(Exception):
    """Base error for all datastore operations."""

    def __init__(self, message: str, *, resource: str | None = None) -> None:
        super().__init__(message)
        self.resource = resource

class ConditionalCheckFailedError(DatastoreError):
    """Raised when a conditional put or delete fails.

    This occurs when the ConditionExpression evaluates to false,
    e.g., trying to put an item only if it doesn't already exist.
    """
```

### DI Integration

```python
# celerity/resources/datastore/params.py

from typing import Annotated
from celerity.resources._tokens import default_token, resource_token

# --- Marker class (carries DI metadata) ---

class DatastoreParam:
    """DI marker for datastore injection. Used inside Annotated[...]."""

    def __init__(self, name: str | None = None) -> None:
        self.resource_type = "datastore"
        self.resource_name = name

# --- Token factories ---

def datastore_token(resource_name: str) -> str:
    return resource_token("datastore", resource_name)

DEFAULT_DATASTORE_TOKEN = default_token("datastore")

# --- Type-safe aliases (what developers import and use) ---

DatastoreResource = Annotated[Datastore, DatastoreParam()]
"""Default datastore — type checker sees Datastore, DI resolves via celerity:datastore:default."""

# --- Programmatic helper (non-DI) ---

async def get_datastore(
    container: ServiceContainer, resource_name: str | None = None,
) -> Datastore:
    """Resolve a Datastore handle from the container without DI."""
    token = datastore_token(resource_name) if resource_name else DEFAULT_DATASTORE_TOKEN
    result: Datastore = await container.resolve(token)
    return result
```

#### Three Access Patterns

```python
from celerity.resources.datastore import DatastoreResource, DatastoreParam, get_datastore

# 1. Handler parameter injection — type checker knows this is Datastore
@http_get("/items")
async def list_items(self, ds: DatastoreResource) -> HttpResponse:
    item = await ds.get_item({"pk": "user-1"})  # ✓ autocomplete for Datastore methods

# 2. Constructor injection (DI) — type-safe, same syntax
@injectable()
class OrderService:
    def __init__(self, ds: DatastoreResource) -> None:
        self.ds = ds  # type checker: Datastore ✓

# Named resource (when multiple datastores exist):
@injectable()
class AuditService:
    def __init__(self, ds: Annotated[Datastore, DatastoreParam("orders")]) -> None:
        self.ds = ds  # type checker: Datastore ✓

# 3. Programmatic helper (non-DI)
ds = await get_datastore(container)
named = await get_datastore(container, "orders")
```

### DatastoreLayer

```python
# celerity/resources/datastore/layer.py

class DatastoreLayer(CelerityLayer):
    """Reads the resource links file, creates DatastoreClient instances,
    and registers per-resource Datastore tokens in the DI container.

    handle():
    1. Read the resource links file for datastore resources
    2. Resolve tracer (optional, via contextlib.suppress)
    3. Resolve all resource name → physical ID mappings from config service
    4. create_datastore_client(tracer=tracer, resource_ids=mapping) — one shared client
    5. For each datastore resource link:
       a. client.datastore(resource_name) — resolves table name internally
       b. Register under datastore_token(resource_name)
    6. If single datastore resource, also register under DEFAULT_DATASTORE_TOKEN

    Idempotent: subsequent calls to handle() are no-ops.
    dispose() closes all DatastoreClient instances.
    """

    async def handle(self, context: LayerContext, next_handler: NextHandler) -> None:
        """Initialize datastore resources and call next handler."""

    async def dispose(self) -> None:
        """Close all DatastoreClient instances."""
```

## Design Decisions

### Two-level abstraction: DatastoreClient -> Datastore

**Decision:** Separate `DatastoreClient` (connection/session management) from `Datastore` (per-table operations).

**Rationale:** A single DynamoDB client session can serve multiple tables. The `DatastoreClient` owns the `aioboto3` session lifecycle, while each `Datastore` handle is bound to a specific table name. This mirrors the `CacheClient -> Cache` pattern and allows multiple tables to share a single connection.

### `aioboto3` for DynamoDB access

**Decision:** Use `aioboto3` as the async DynamoDB client.

**Rationale:** `aioboto3` wraps `boto3` with native async support using `aiohttp`. It provides the same API surface as `boto3` (including `batch_get_item`, `batch_write_item`, `query`, `scan`) without requiring manual thread pool executors. It integrates naturally with the SDK's async-first architecture.

### Expression builder with dataclass inputs

**Decision:** Define `KeyCondition`, `RangeCondition`, and `Condition` as frozen dataclasses, with a builder module that converts them to DynamoDB expression strings with placeholder attribute names and values.

**Rationale:** DynamoDB expressions require `ExpressionAttributeNames` (e.g., `#pk`) and `ExpressionAttributeValues` (e.g., `:pk`) to avoid conflicts with reserved words. The builder encapsulates this complexity behind a clean dataclass API. Users never construct raw expression strings. The `ExpressionResult` dataclass bundles the expression, names, and values together for easy merging.

### Cursor as base64-encoded JSON

**Decision:** Serialize DynamoDB's `LastEvaluatedKey` as base64-encoded JSON for the cursor string.

**Rationale:** `LastEvaluatedKey` is a dict of DynamoDB typed attribute values. Base64 encoding produces an opaque, URL-safe string that can be passed between requests. JSON serialization handles all DynamoDB attribute types (S, N, B). This is the same approach used by the Node SDK.

### ConditionalCheckFailedError as a distinct error type

**Decision:** Catch DynamoDB's `ConditionalCheckFailedException` and wrap it as `ConditionalCheckFailedError`, a subclass of `DatastoreError`.

**Rationale:** Conditional write failures are an expected control flow in many patterns (e.g., optimistic locking, insert-if-not-exists). A distinct error type lets callers catch this specific case without parsing error messages, while still inheriting from `DatastoreError` for generic error handling.

### Composite condition expressions with AND/OR groups

**Decision:** Support recursive AND/OR composition via `ConditionExpression = Condition | list[Condition] | AndGroup | OrGroup`. Use `and_`/`or_` as field names in `AndGroup`/`OrGroup` dataclasses.

**Rationale:** The Node SDK supports `ConditionExpression = Condition | Condition[] | AndGroup | OrGroup` for combining multiple filter conditions with AND/OR logic. Python needs the same capability for parity. `and`/`or` are Python reserved words, so the trailing underscore convention (PEP 8) is used: `and_`/`or_`. The expression builder uses indexed placeholders (`#f0`, `#f1`, `:f0`, `:f1`) with a shared mutable counter to ensure uniqueness across arbitrarily deep expression trees. Parenthesization follows the Node SDK rules: root-level groups are not parenthesized, nested groups with multiple children are wrapped in `(...)`, and single-child groups are unwrapped.

### Batch retry with exponential backoff for unprocessed items

**Decision:** `batch_get_items` and `batch_write_items` automatically retry unprocessed items with exponential backoff.

**Rationale:** DynamoDB may return `UnprocessedKeys` or `UnprocessedItems` when provisioned throughput is exceeded. Transparently retrying is the expected behavior -- callers should not need to implement retry logic for batch operations. Exponential backoff avoids thundering herd issues.

## Testing Strategy

### Test files

```
tests/
├── test_datastore_types.py          # DatastoreError, ConditionalCheckFailedError, option dataclasses
├── test_datastore_params.py         # DatastoreParam marker, DatastoreResource alias, datastore_token(), DEFAULT_DATASTORE_TOKEN, get_datastore()
├── test_datastore_helpers.py        # get_datastore() resolution from container
├── test_datastore_expressions.py    # build_key_condition_expression, build_filter_expression for all operators
├── test_datastore_provider.py       # Mock DynamoDB client, all operations, error wrapping, tracer spans
├── test_datastore_listing.py        # query/scan pagination, cursor encode/decode, filter integration
├── test_datastore_layer.py          # Token registration, default token, idempotent
└── integration/
    └── test_datastore_dynamodb.py   # Full integration with LocalStack DynamoDB
```

### Unit Tests (no DynamoDB needed)

**`test_datastore_types.py`:**
- DatastoreError has message and resource property
- ConditionalCheckFailedError is subclass of DatastoreError
- GetItemOptions construction with consistent_read, projection
- PutItemOptions construction with condition
- DeleteItemOptions construction with condition
- QueryParams construction with all fields
- ScanParams construction with all fields
- KeyCondition construction
- RangeCondition construction for each RangeOperator
- Condition construction for each ConditionOperator
- PutOperation, DeleteOperation construction
- BatchGetItemsOptions construction

**`test_datastore_params.py`:**
- `DEFAULT_DATASTORE_TOKEN` value is `"celerity:datastore:default"`
- `datastore_token("orders")` returns `"celerity:datastore:orders"`
- `get_datastore()` without args resolves default token
- `get_datastore("orders")` resolves named token
- `DatastoreResource` alias resolves to `Annotated[Datastore, DatastoreParam()]`
- `Annotated[Datastore, DatastoreParam("audit-log")]` resolves to named datastore with correct marker

**`test_datastore_helpers.py`:**
- `get_datastore()` resolves Datastore from container using default token
- `get_datastore("orders")` resolves from container using named token
- Raises when token not registered in container

**`test_datastore_expressions.py`:**
- `build_key_condition_expression` with key-only condition
- `build_key_condition_expression` with key + range EQ
- `build_key_condition_expression` with key + range LT, LE, GT, GE
- `build_key_condition_expression` with key + range BETWEEN (uses value and value2)
- `build_key_condition_expression` with key + range STARTS_WITH (uses `begins_with()`)
- `build_filter_expression` with EQ, NE, LT, LE, GT, GE
- `build_filter_expression` with BETWEEN
- `build_filter_expression` with STARTS_WITH (uses `begins_with()`)
- `build_filter_expression` with CONTAINS (uses `contains()`)
- `build_filter_expression` with EXISTS (uses `attribute_exists()`, no value)
- All expressions produce correct `attribute_names` and `attribute_values` maps
- Composite: list of conditions (implicit AND)
- Composite: explicit `AndGroup`
- Composite: `OrGroup`
- Composite: nested AND containing OR with correct parenthesization
- Composite: nested OR containing AND with correct parenthesization
- Composite: single-child groups unwrapped (no unnecessary parens)
- Composite: BETWEEN and EXISTS operators in composite expressions
- Composite: indexed placeholder uniqueness across multiple conditions
- Composite: deeply nested expression tree
- `merge_expressions` combines two results with AND

**`test_datastore_provider.py`:**
- **get_item:** calls DynamoDB get_item with correct TableName and Key
- **get_item:** returns None when item not found
- **get_item:** passes ConsistentRead when option set
- **get_item:** passes ProjectionExpression when option set
- **put_item:** calls DynamoDB put_item with correct Item
- **put_item:** builds ConditionExpression when condition option set
- **put_item:** catches ConditionalCheckFailedException, raises ConditionalCheckFailedError
- **delete_item:** calls DynamoDB delete_item with correct Key
- **delete_item:** supports conditional delete
- **delete_item:** catches ConditionalCheckFailedException, raises ConditionalCheckFailedError
- **query:** constructs correct KeyConditionExpression
- **query:** passes IndexName, ScanIndexForward, ConsistentRead, Limit
- **query:** applies FilterExpression when filter_condition set
- **scan:** calls DynamoDB scan with correct TableName
- **scan:** applies FilterExpression when filter_condition set
- **batch_get_items:** calls batch_get_item, assembles results
- **batch_get_items:** retries UnprocessedKeys with backoff
- **batch_write_items:** calls batch_write_item with PutRequest and DeleteRequest
- **batch_write_items:** retries UnprocessedItems with backoff
- **error wrapping:** DynamoDB ClientError wrapped in DatastoreError
- **tracer spans:** operations create tracer spans with correct names

**`test_datastore_listing.py`:**
- Iterates all items from a single page
- Fetches next page when buffer exhausted
- Stops iteration when no LastEvaluatedKey
- `items()` collects all pages into a list
- `cursor()` returns base64-encoded LastEvaluatedKey
- `cursor()` returns None when exhausted
- Cursor round-trip: encode then decode preserves key
- Resumes pagination from a provided cursor
- Respects limit parameter per page

**`test_datastore_layer.py`:**
- No-op when no datastore resource links
- Creates client and registers per-resource datastore token
- Registers default token when single datastore resource
- Does NOT register default token when multiple datastore resources
- Idempotent (second handle call does not re-init)
- Passes through to next handler
- `dispose()` calls `client.close()` for all clients

### Integration Tests (LocalStack DynamoDB)

**`integration/test_datastore_dynamodb.py`:**

**Global setup:**
- Create DynamoDB table with partition key `pk` (S) and sort key `sk` (S)
- Create GSI `gsi-status` with partition key `status` (S) and sort key `createdAt` (S)
- Seed 20 items for `user-1` (pk=`user-1`, sk=`item-0` through `item-19`, with `status` and `createdAt` attributes)
- Seed 5 items for `user-2` (pk=`user-2`, sk=`item-0` through `item-4`)

**Tests:**

- **getItem:** retrieve a known item by pk+sk, verify all attributes returned
- **getItem not found:** returns None for non-existent key
- **putItem (upsert):** put a new item, then get it back
- **putItem (conditional -- success):** put with `Condition(field="pk", operator=ConditionOperator.EXISTS)`, succeeds when item exists
- **putItem (conditional -- ConditionalCheckFailed):** put with condition that fails, raises ConditionalCheckFailedError
- **deleteItem:** delete an item, verify get returns None
- **query (key-only):** query pk=`user-1`, verify 20 items returned
- **query (range condition):** query pk=`user-1` with range sk >= `item-10`, verify correct subset
- **query (filter condition):** query pk=`user-1` with filter on `status` attribute
- **query (descending):** query pk=`user-1` with `scan_forward=False`, verify reverse order
- **query (pagination):** query pk=`user-1` with `limit=5`, collect pages, verify all 20 items
- **query (cursor resume):** query first page, use cursor to resume, verify no duplicates
- **query (GSI):** query on `gsi-status` index with `status` key condition
- **query (consistent read):** query with `consistent_read=True` (main table only)
- **scan (all items):** scan entire table, verify 25 total items
- **scan (filter):** scan with filter condition on `status`, verify correct subset
- **scan (pagination):** scan with `limit=10`, collect all pages
- **batch_get_items:** batch get 5 items by key, verify all returned
- **batch_write_items:** batch put 3 items + delete 2 items, verify state

**Global teardown:** Delete the test table.

## Acceptance Criteria

- [ ] DatastoreClient and Datastore ABCs defined with all methods
- [ ] DatastoreError with resource identifier
- [ ] ConditionalCheckFailedError as DatastoreError subclass
- [ ] ItemKey, all option/result dataclasses defined
- [ ] KeyCondition, RangeCondition (all operators), Condition (all operators) dataclasses
- [ ] Expression builder converts conditions to DynamoDB expression syntax with placeholders
- [ ] DynamoDB provider: get_item with consistent read and projection support
- [ ] DynamoDB provider: put_item with conditional expression support
- [ ] DynamoDB provider: delete_item with conditional expression support
- [ ] DynamoDB provider: ConditionalCheckFailedException caught and wrapped
- [ ] DynamoDB provider: query with key condition, range condition, filter, index, direction
- [ ] DynamoDB provider: scan with optional filter
- [ ] DynamoDB provider: batch_get_items with UnprocessedKeys retry
- [ ] DynamoDB provider: batch_write_items with UnprocessedItems retry
- [ ] DynamoDBItemListing: async iteration with lazy page fetching
- [ ] DynamoDBItemListing: cursor encode/decode for pagination resume
- [ ] DatastoreLayer registers per-resource and default tokens
- [ ] DI parameter types: DatastoreParam marker, DatastoreResource `Annotated` alias, `Annotated[Datastore, DatastoreParam("name")]` for named resources
- [ ] DI helpers: datastore_token(), get_datastore(), DEFAULT_DATASTORE_TOKEN
- [ ] All operations wrapped in DatastoreError on failure
- [ ] Full integration test suite against LocalStack DynamoDB
