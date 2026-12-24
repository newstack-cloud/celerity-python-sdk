# Phase 8d: Queue Resource (Message Queue)

## Objective

Implement the message queue resource abstraction with two providers: SQS for AWS production deployments and Redis Streams for local development. The queue uses a two-level API (client -> per-queue handle) supporting standard and FIFO queues, message attributes, batching with auto-chunking, and partial failure handling.

## Dependencies

- Phase 8 (Shared) -- resource links, config, tokens, layer patterns
- `aioboto3` -- async SQS client for AWS provider
- `redis[hiredis]` -- async Redis client for local dev provider

## Node SDK Reference

- `celerity-node-sdk/packages/queue/src/types.ts` -- Queue, QueueClient ABCs
- `celerity-node-sdk/packages/queue/src/providers/sqs/sqs-queue-client.ts` -- SQS provider
- `celerity-node-sdk/packages/queue/src/providers/redis/redis-queue-client.ts` -- Redis Streams provider

## Module Layout

```
src/celerity/resources/queue/
├── __init__.py              # Re-exports QueueClient, Queue, get_queue, DEFAULT_QUEUE_TOKEN, etc.
├── types.py                 # QueueClient, Queue ABCs, SendMessageOptions, BatchSend types
├── errors.py                # QueueError
├── factory.py               # create_queue_client()
├── params.py                # QueueParam marker, QueueResource alias, queue_token(), get_queue()
├── layer.py                 # QueueLayer
└── providers/
    ├── __init__.py
    ├── sqs/
    │   ├── __init__.py
    │   ├── types.py         # SQSQueueConfig
    │   ├── config.py        # capture_sqs_config()
    │   └── client.py        # SQSQueueClient, SQSQueue
    └── redis/
        ├── __init__.py
        ├── types.py         # RedisQueueConfig
        └── client.py        # RedisQueueClient, RedisQueue
```

## API Surface

### QueueClient ABC

```python
class QueueClient(ABC):
    """Top-level queue client managing provider connections."""

    @abstractmethod
    def queue(self, name: str) -> Queue:
        """Get a queue handle for a named queue resource."""

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying provider connection."""
```

### Queue ABC

```python
class Queue(ABC):
    """Per-queue handle for sending messages."""

    @abstractmethod
    async def send_message(
        self,
        body: str,
        options: SendMessageOptions | None = None,
    ) -> str:
        """Send a single message to the queue.

        Returns the message ID assigned by the provider.
        """

    @abstractmethod
    async def send_message_batch(
        self,
        entries: list[BatchSendEntry],
    ) -> BatchSendResult:
        """Send a batch of messages to the queue.

        Automatically chunks batches larger than the provider limit
        (10 for SQS). Returns a result containing successful and
        failed entries.
        """
```

### Message Types

```python
# celerity/resources/queue/types.py

@dataclass(frozen=True)
class SendMessageOptions:
    """Options for sending a single message."""
    group_id: str | None = None
    deduplication_id: str | None = None
    delay_seconds: int | None = None
    attributes: dict[str, str] | None = None

@dataclass(frozen=True)
class BatchSendEntry:
    """A single entry in a batch send request."""
    id: str
    body: str
    group_id: str | None = None
    deduplication_id: str | None = None
    delay_seconds: int | None = None
    attributes: dict[str, str] | None = None

@dataclass(frozen=True)
class BatchSendSuccess:
    """A successfully sent message in a batch."""
    id: str
    message_id: str

@dataclass(frozen=True)
class BatchSendFailure:
    """A failed message in a batch."""
    id: str
    code: str
    message: str
    sender_fault: bool

@dataclass(frozen=True)
class BatchSendResult:
    """Result of a batch send operation."""
    successful: list[BatchSendSuccess]
    failed: list[BatchSendFailure]
```

### QueueError

```python
# celerity/resources/queue/errors.py

class QueueError(Exception):
    """Error raised by queue operations.

    Wraps provider-specific errors (SQS ClientError, Redis errors)
    with a consistent interface.
    """

    def __init__(
        self,
        message: str,
        *,
        resource: str | None = None,
        cause: Exception | None = None,
    ) -> None:
        super().__init__(message)
        self.resource = resource
        self.__cause__ = cause
```

### Factory

```python
# celerity/resources/queue/factory.py

def create_queue_client(
    config: SQSQueueConfig | None = None,
    tracer: CelerityTracer | None = None,
    provider: Platform | None = None,
    resource_ids: dict[str, str] | None = None,
) -> QueueClient:
    """Create a QueueClient for the detected platform.

    Provider selection is based on ``CELERITY_PLATFORM``:

    - ``"aws"`` → SQS
    - ``"local"`` → Redis Streams (always Redis regardless of deploy target)
    - ``"gcp"`` → Pub/Sub (not yet implemented)
    - ``"azure"`` → Service Bus (not yet implemented)

    Args:
        config: Optional provider-specific config.
        tracer: Optional tracer for instrumenting operations.
        provider: Override platform detection (mainly for testing).
        resource_ids: Mapping of resource name to provider-specific queue
            identifier (e.g. SQS URL). Resolved by the layer from the
            config service before client creation.
    """
    resolved_provider = provider or detect_platform()

    if resolved_provider == "aws":
        ...SQSQueueClient...

    if resolved_provider == "local":
        # Local environments always use Redis Streams regardless of deploy
        # target. The Celerity CLI manages the Redis instance.
        ...RedisQueueClient...

    # Future: "gcp" -> Pub/Sub, "azure" -> Service Bus
    raise QueueError(f"Unsupported queue provider: {resolved_provider!r}")
```

### DI Parameter Types and Helpers

```python
# celerity/resources/queue/params.py

from typing import Annotated
from celerity.resources._tokens import default_token, resource_token

# --- Marker class (carries DI metadata) ---

class QueueParam:
    """DI marker for queue injection. Used inside Annotated[...]."""

    resource_type: str = "queue"

    def __init__(self, name: str | None = None) -> None:
        self.resource_name = name

# --- Token factories ---

def queue_token(name: str) -> str:
    return resource_token("queue", name)

DEFAULT_QUEUE_TOKEN = default_token("queue")

# --- Type-safe aliases (what developers import and use) ---

QueueResource = Annotated[Queue, QueueParam()]
"""Default queue — type checker sees Queue, DI resolves via celerity:queue:default."""

# --- Programmatic helper (non-DI) ---

async def get_queue(
    container: ServiceContainer, resource_name: str | None = None,
) -> Queue:
    """Resolve a Queue handle from the container without DI."""
    token = queue_token(resource_name) if resource_name else DEFAULT_QUEUE_TOKEN
    result: Queue = await container.resolve(token)
    return result
```

#### Three Access Patterns

```python
from celerity.resources.queue import QueueResource, QueueParam, get_queue

# 1. Handler parameter injection — type checker knows this is Queue
@http_post("/send")
async def send(self, queue: QueueResource) -> HttpResponse:
    await queue.send_message("hello")  # ✓ autocomplete for Queue methods

# 2. Constructor injection (DI) — type-safe, same syntax
@injectable()
class NotificationService:
    def __init__(self, queue: QueueResource) -> None:
        self.queue = queue  # type checker: Queue ✓

# Named resource (when multiple queues exist):
@injectable()
class OrderProcessor:
    def __init__(self, queue: Annotated[Queue, QueueParam("orders")]) -> None:
        self.queue = queue  # type checker: Queue ✓

# 3. Programmatic helper (non-DI)
queue = await get_queue(container)
named = await get_queue(container, "orders")
```

### QueueLayer

```python
# celerity/resources/queue/layer.py

class QueueLayer(CelerityLayer):
    """System layer for queue resources.

    Reads the Celerity CLI-generated resource links file, creates a shared
    ``QueueClient``, resolves per-resource queue URLs from
    the config service, and registers ``Queue`` handles in the
    DI container.

    handle():
    1. Read the resource links file for queue resources
    2. Resolve tracer (optional, via contextlib.suppress)
    3. Resolve all resource name → queue URL mappings from config service
    4. create_queue_client(tracer=tracer, resource_ids=mapping) — one shared client
    5. For each queue resource link:
       a. client.queue(resource_name) — resolves URL internally
       b. Register under queue_token(resource_name)
    6. If single queue resource, also register under DEFAULT_QUEUE_TOKEN

    dispose(): Close the QueueClient.
    Idempotent: second handle() call is a no-op.
    """
```

## Provider Implementations

### SQS Provider (AWS)

```python
# celerity/resources/queue/providers/sqs/types.py

@dataclass(frozen=True)
class SQSQueueConfig:
    """SQS client configuration.

    This is shared across all queue resources — per-resource queue
    URLs are resolved separately by the layer.
    """
    region: str | None = None
    endpoint_url: str | None = None

# celerity/resources/queue/providers/sqs/config.py

def capture_sqs_config() -> SQSQueueConfig:
    """Capture SQS client configuration from environment variables.

    This is the only place that reads environment variables for SQS config.

    Environment variables::

        AWS_REGION / AWS_DEFAULT_REGION              -- AWS region
        CELERITY_AWS_SQS_ENDPOINT / AWS_ENDPOINT_URL -- endpoint override
    """
```

```python
# celerity/resources/queue/providers/sqs/client.py

logger = logging.getLogger("celerity.queue.sqs")

class SQSQueueClient(QueueClient):
    """QueueClient backed by SQS via aioboto3."""

    def __init__(
        self,
        session: aioboto3.Session,
        config: SQSQueueConfig,
        tracer: CelerityTracer | None = None,
        resource_ids: dict[str, str] | None = None,
    ) -> None:
        self._session = session
        self._config = config
        self._tracer = tracer
        self._resource_ids = resource_ids or {}
        self._exit_stack = AsyncExitStack()
        self._client: SQSClient | None = None

    async def _ensure_client(self) -> SQSClient:
        """Lazily create the SQS client on first use."""
        if self._client is None:
            kwargs: dict[str, Any] = {}
            if self._config.region:
                kwargs["region_name"] = self._config.region
            if self._config.endpoint_url:
                kwargs["endpoint_url"] = self._config.endpoint_url
            self._client = await self._exit_stack.enter_async_context(
                self._session.client("sqs", **kwargs)
            )
            logger.debug(
                "created SQS client region=%s endpoint=%s",
                self._config.region,
                self._config.endpoint_url,
            )
        return self._client

    def queue(self, name: str) -> Queue:
        queue_url = self._resource_ids.get(name)
        if not queue_url:
            raise QueueError(f"No queue URL configured for resource {name!r}")
        return SQSQueue(
            client_provider=self._ensure_client,
            queue_url=queue_url,
            tracer=self._tracer,
        )

    async def close(self) -> None:
        await self._exit_stack.aclose()
        self._client = None


class SQSQueue(Queue):
    """Queue implementation backed by SQS.

    All operations are instrumented with tracer spans via _traced().
    Debug logging on each operation via logger.debug().
    All exceptions wrapped in QueueError.

    send_message:
        Calls SQS SendMessage with:
        - QueueUrl, MessageBody
        - MessageGroupId: options.group_id (FIFO queues)
        - MessageDeduplicationId: options.deduplication_id (FIFO queues)
        - DelaySeconds: options.delay_seconds
        - MessageAttributes: options.attributes (each as StringValue type)
        Traced via self._tracer as "celerity.queue.send_message".

    send_message_batch:
        Calls SQS SendMessageBatch. SQS limits batches to 10 entries,
        so this method auto-chunks larger batches into groups of 10.
        Traced via self._tracer as "celerity.queue.send_message_batch".
    """

    def __init__(
        self,
        client_provider: Callable[[], Awaitable[SQSClient]],
        queue_url: str,
        tracer: CelerityTracer | None = None,
    ) -> None:
        self._client_provider = client_provider
        self._queue_url = queue_url
        self._tracer = tracer

    async def _traced(
        self,
        name: str,
        fn: Callable[..., Awaitable[Any]],
        attributes: dict[str, Any] | None = None,
    ) -> Any:
        """Execute *fn* within a tracer span if a tracer is available."""
        if not self._tracer:
            return await fn()
        return await self._tracer.with_span(
            name, lambda _span: fn(), attributes=attributes
        )

    async def send_message(
        self,
        body: str,
        options: SendMessageOptions | None = None,
    ) -> str:
        return await self._traced(
            "celerity.queue.send_message",
            lambda: self._send_message(body, options),
            attributes={"queue.url": self._queue_url},
        )

    async def send_message_batch(
        self,
        entries: list[BatchSendEntry],
    ) -> BatchSendResult:
        return await self._traced(
            "celerity.queue.send_message_batch",
            lambda: self._send_message_batch(entries),
            attributes={
                "queue.url": self._queue_url,
                "queue.batch_size": len(entries),
            },
        )

    async def _send_message(self, body: str, options: SendMessageOptions | None) -> str:
        """Implementation: calls SQS SendMessage."""
        logger.debug("send_message %s", self._queue_url)
        ...

    async def _send_message_batch(self, entries: list[BatchSendEntry]) -> BatchSendResult:
        """Implementation: auto-chunks and calls SQS SendMessageBatch."""
        logger.debug("send_message_batch %s count=%d", self._queue_url, len(entries))
        ...
```

### Redis Streams Provider (Local Dev)

```python
# celerity/resources/queue/providers/redis/types.py

@dataclass(frozen=True)
class RedisQueueConfig:
    """Configuration for the Redis Streams queue provider."""
    url: str  # Default: redis://localhost:6379 from CELERITY_REDIS_ENDPOINT
```

```python
# celerity/resources/queue/providers/redis/client.py

logger = logging.getLogger("celerity.queue.redis")

class RedisQueueClient(QueueClient):
    """QueueClient backed by Redis Streams for local development.

    Simple, single-node Redis -- no cluster mode, TLS, or IAM.
    Designed exclusively for local development and testing.

    Redis URL sourced from CELERITY_REDIS_ENDPOINT env var,
    defaulting to redis://localhost:6379.
    """

    def __init__(
        self,
        client: Redis,
        config: RedisQueueConfig,
        tracer: CelerityTracer | None = None,
    ) -> None:
        self._client = client
        self._config = config
        self._tracer = tracer

    def queue(self, name: str) -> Queue:
        return RedisQueue(
            client=self._client,
            stream_key=f"celerity:queue:{name}",
            tracer=self._tracer,
        )

    async def close(self) -> None:
        await self._client.aclose()


class RedisQueue(Queue):
    """Queue implementation using Redis Streams.

    Stream key format: "celerity:queue:{name}"

    All operations are instrumented with tracer spans via _traced().
    Debug logging on each operation via logger.debug().
    All exceptions wrapped in QueueError.

    send_message:
        Uses XADD to append to the stream with fields:
        - body: the message body
        - timestamp: ISO 8601 UTC timestamp
        - message_type: "standard"
        - group_id: options.group_id (if set)
        - dedup_id: options.deduplication_id (if set)
        - attributes: JSON-serialised options.attributes (if set)

        Returns the stream entry ID as the message ID.
        Traced via self._tracer as "celerity.queue.send_message".

        Note: delay_seconds is accepted but ignored in the Redis
        provider (Redis Streams has no native delayed delivery).

    send_message_batch:
        Uses redis.pipeline() to execute multiple XADD commands
        atomically. Each entry produces one XADD with the same
        field structure as send_message.

        Returns BatchSendResult with all entries in successful
        (Redis pipeline either fully succeeds or raises).
        Traced via self._tracer as "celerity.queue.send_message_batch".

        All Redis errors are wrapped in QueueError.
    """

    def __init__(
        self,
        client: Redis,
        stream_key: str,
        tracer: CelerityTracer | None = None,
    ) -> None:
        self._client = client
        self._stream_key = stream_key
        self._tracer = tracer

    async def _traced(
        self,
        name: str,
        fn: Callable[..., Awaitable[Any]],
        attributes: dict[str, Any] | None = None,
    ) -> Any:
        """Execute *fn* within a tracer span if a tracer is available."""
        if not self._tracer:
            return await fn()
        return await self._tracer.with_span(
            name, lambda _span: fn(), attributes=attributes
        )

    async def send_message(
        self,
        body: str,
        options: SendMessageOptions | None = None,
    ) -> str:
        return await self._traced(
            "celerity.queue.send_message",
            lambda: self._send_message(body, options),
            attributes={"queue.stream_key": self._stream_key},
        )

    async def send_message_batch(
        self,
        entries: list[BatchSendEntry],
    ) -> BatchSendResult:
        return await self._traced(
            "celerity.queue.send_message_batch",
            lambda: self._send_message_batch(entries),
            attributes={
                "queue.stream_key": self._stream_key,
                "queue.batch_size": len(entries),
            },
        )

    async def _send_message(self, body: str, options: SendMessageOptions | None) -> str:
        """Implementation: calls Redis XADD."""
        logger.debug("send_message %s", self._stream_key)
        ...

    async def _send_message_batch(self, entries: list[BatchSendEntry]) -> BatchSendResult:
        """Implementation: pipeline of XADD commands."""
        logger.debug("send_message_batch %s count=%d", self._stream_key, len(entries))
        ...

    def _build_stream_fields(
        self,
        body: str,
        options: SendMessageOptions | None,
    ) -> dict[str, str]:
        """Build the XADD field dict.

        Always includes: body, timestamp, message_type.
        Conditionally includes: group_id, dedup_id, attributes.
        """
```

## Design Decisions

### Two-level API: QueueClient -> Queue

**Decision:** Use a two-level abstraction where `QueueClient` manages the provider connection and `Queue` is a per-queue handle.

**Rationale:** Mirrors the cache resource pattern (`CacheClient` -> `Cache`). A single provider connection (SQS client, Redis connection) can serve multiple queue handles, avoiding redundant connections when an application interacts with multiple queues.

### SQS batch auto-chunking at 10

**Decision:** `send_message_batch` automatically splits batches larger than 10 entries into multiple SQS `SendMessageBatch` calls.

**Rationale:** SQS enforces a hard limit of 10 messages per `SendMessageBatch` call. Rather than forcing callers to manage chunking, the SDK handles it transparently. Partial failures from individual chunks are accumulated into a single `BatchSendResult`, giving callers a consistent interface regardless of batch size.

### Redis Streams for local dev only

**Decision:** The Redis provider uses simple standalone Redis Streams with no cluster, TLS, or IAM support.

**Rationale:** The Redis queue provider exists solely for local development parity. Production deployments use SQS. Keeping the Redis provider simple (single node, no auth complexity) reduces maintenance burden and matches the local development use case where a single Valkey instance is spun up via Docker.

### FIFO support via group_id and deduplication_id

**Decision:** FIFO queue semantics are expressed through `group_id` and `deduplication_id` fields on `SendMessageOptions` and `BatchSendEntry`, rather than separate FIFO-specific types.

**Rationale:** SQS uses `MessageGroupId` and `MessageDeduplicationId` to enable FIFO ordering and deduplication. These map directly to optional fields on the send options. The Redis provider stores these as stream fields for structural parity, though it does not enforce FIFO ordering or deduplication natively.

### Platform-based provider selection

**Decision:** `create_queue_client()` reads `CELERITY_PLATFORM` to select the provider: `"aws"` → SQS, `"local"` → Redis Streams, with future `"gcp"` → Pub/Sub and `"azure"` → Service Bus. Local environments always use Redis Streams regardless of deploy target.

**Rationale:** Matches the Node SDK pattern. Unlike the datastore (where local emulators differ per cloud provider), queue messaging locally always uses Redis Streams as a lightweight, protocol-agnostic stand-in. The Celerity CLI manages the Redis instance and local-events sidecar.

### Environment variable config capture (matching datastore/bucket)

**Decision:** `capture_sqs_config()` reads SQS configuration directly from environment variables (`AWS_REGION`, `CELERITY_AWS_SQS_ENDPOINT`, `AWS_ENDPOINT_URL`) rather than from the config service.

**Rationale:** Consistent with the datastore (`capture_dynamodb_config()`) and bucket (`capture_s3_config()`) patterns. AWS service endpoint/region configuration is deployment-level infrastructure, not application-level secrets, so environment variables are the appropriate source. Per-resource queue URLs are resolved from the config service in the layer.

### Instrumentation via _traced() helper

**Decision:** All `SQSQueue` and `RedisQueue` operations are wrapped in a `_traced()` helper that creates tracer spans when a tracer is available. Debug logging is added to each implementation method in both providers.

**Rationale:** Consistent with the datastore and bucket implementations, including the Redis cache provider which has both tracing and debug logging. Span names follow the pattern `celerity.queue.{operation}` and are shared across providers (same operation semantics regardless of backend). The tracer is optional — when `None`, operations run unwrapped with zero overhead. Debug logging uses `logging.getLogger("celerity.queue.sqs")` for SQS and `logging.getLogger("celerity.queue.redis")` for Redis, enabling provider-specific log filtering.

### Sync factory with optional config/tracer

**Decision:** `create_queue_client()` is synchronous, takes optional `config` and `tracer` parameters, and defaults to reading config from environment variables when no config is provided.

**Rationale:** Matches the datastore (`create_datastore_client()`) and bucket (`create_object_storage()`) factory signatures. The SQS client is lazily initialised on first use via `_ensure_client()`, so the factory itself doesn't need to be async.

### Lazy client creation via AsyncExitStack

**Decision:** `SQSQueueClient` creates the aioboto3 SQS client lazily on first use, managed by `AsyncExitStack`.

**Rationale:** Matches the datastore (`DynamoDBDatastoreClient`) and bucket (`S3ObjectStorage`) patterns. Lazy creation avoids connecting to AWS during bootstrap, and `AsyncExitStack` ensures proper cleanup of the async context manager.

### Redis URL from CELERITY_REDIS_ENDPOINT

**Decision:** The Redis provider reads its connection URL from `CELERITY_REDIS_ENDPOINT`, defaulting to `redis://localhost:6379`.

**Rationale:** Reuses the same environment variable as the cache resource's local development mode. A single Redis/Valkey instance serves both cache and queue resources locally, simplifying the developer setup.

## Testing Strategy

### Test files

```
tests/
├── test_queue_types.py              # QueueError, SendMessageOptions, BatchSendEntry, BatchSendResult
├── test_queue_params.py             # QueueParam marker, QueueResource alias, queue_token(), DEFAULT_QUEUE_TOKEN, get_queue()
├── test_queue_helpers.py            # get_queue() resolution from DI container
├── test_queue_sqs_provider.py       # SQSQueue unit tests (mock SQS client)
├── test_queue_redis_provider.py     # RedisQueue unit tests (mock Redis client)
├── test_queue_layer.py              # QueueLayer: token registration, default token, idempotent
└── integration/
    ├── test_queue_sqs.py            # Full integration against LocalStack SQS
    └── test_queue_redis.py          # Full integration against Docker Valkey
```

### Unit Tests (no providers needed)

**`test_queue_types.py`:**
- QueueError has message and `queue` property
- QueueError with no queue name defaults to None
- SendMessageOptions construction with all fields
- SendMessageOptions defaults (all None)
- BatchSendEntry construction with all fields
- BatchSendEntry defaults (optional fields None)
- BatchSendSuccess construction
- BatchSendFailure construction with sender_fault flag
- BatchSendResult with mixed successful and failed entries
- BatchSendResult with empty lists

**`test_queue_params.py`:**
- `DEFAULT_QUEUE_TOKEN` equals `"celerity:queue:default"`
- `queue_token("orders")` returns `"celerity:queue:orders"`
- `queue_token("notifications")` returns `"celerity:queue:notifications"`
- `get_queue()` returns DI marker for default queue token
- `QueueResource` alias resolves to `Annotated[Queue, QueueParam()]`
- `Annotated[Queue, QueueParam("orders")]` resolves to named queue with correct marker

**`test_queue_helpers.py`:**
- `get_queue()` resolves QueueClient from container when registered
- `get_queue()` raises when no queue registered

**`test_queue_sqs_provider.py`:**
Unit tests focus on what integration tests cannot cover: error wrapping, tracer spans, and wire-level SQS parameter formatting.
- **error wrapping:** SQS exceptions wrapped in QueueError with cause
- **tracer spans:** send_message creates span "celerity.queue.send_message" with queue.url attribute
- **tracer spans:** send_message_batch creates span with queue.url and queue.batch_size attributes
- **tracer spans:** operations work correctly when tracer is None
- **wire-level params:** MessageGroupId included when group_id set
- **wire-level params:** MessageDeduplicationId included when deduplication_id set
- **wire-level params:** DelaySeconds included when delay_seconds set
- **wire-level params:** MessageAttributes formatted correctly when attributes set
- **wire-level params:** optional params omitted when not set
- **batch chunking:** auto-chunks >10 entries into batches of 10
- **batch chunking:** 25 entries produces 3 chunks (10, 10, 5)
- **batch chunking:** collects partial failures across chunks

**`test_queue_redis_provider.py`:**
- **send_message:** calls XADD on correct stream key
- **send_message:** stream fields include body, timestamp, message_type
- **send_message:** includes group_id field when set
- **send_message:** includes dedup_id field when set
- **send_message:** includes JSON-serialised attributes field when set
- **send_message:** omits optional fields when not set
- **send_message:** returns stream entry ID as message ID
- **send_message_batch:** uses redis.pipeline() for multiple XADD calls
- **send_message_batch:** each entry produces correct stream fields
- **send_message_batch:** returns all entries in successful list
- **send_message_batch:** pipeline execute called once
- **error wrapping:** Redis errors wrapped in QueueError
- **tracer spans:** send_message creates span "celerity.queue.send_message" with queue.stream_key attribute
- **tracer spans:** send_message_batch creates span with queue.stream_key and queue.batch_size attributes
- **tracer spans:** operations work correctly when tracer is None

**`test_queue_layer.py`:**
- No-op when no queue resource links
- Creates client and registers per-resource queue token
- Registers default token when single queue resource
- Does NOT register default token when multiple queue resources
- Idempotent (second handle call does not re-init)
- Passes through to next handler
- `dispose()` calls `client.close()` for all clients

### Integration Tests

**`integration/test_queue_sqs.py` (LocalStack SQS):**
- Send message and receive it from queue
- Send message with attributes, verify attributes on receive
- Send message to FIFO queue with group_id and deduplication_id
- Deduplication: same dedup_id within window produces single message
- Batch send <=10 messages, receive all
- Batch send >10 messages (auto-chunk), receive all
- Batch send with partial invalid entries, verify partial failure result
- Error case: send to non-existent queue URL

**`integration/test_queue_redis.py` (Docker Valkey):**
- Send message, verify with XRANGE on stream
- Send message with group_id and dedup_id, verify stream fields
- Send message with attributes, verify JSON-serialised attributes field
- Stream key format is `celerity:queue:{name}`
- Batch send, verify all entries in stream via XRANGE
- Batch send, verify stream entry count matches batch size
- Stream fields: body, timestamp, message_type always present
- Stream fields: optional fields absent when not provided

**Global setup:** Clean `celerity:queue:*` streams before/after each test.

## Acceptance Criteria

- [ ] QueueClient and Queue ABCs defined with all methods
- [ ] QueueError with queue name identifier
- [ ] SendMessageOptions, BatchSendEntry, BatchSendSuccess, BatchSendFailure, BatchSendResult types
- [ ] create_queue_client() sync factory with optional config/tracer (matching datastore/bucket)
- [ ] DI parameter types: QueueParam marker, QueueResource `Annotated` alias, `Annotated[Queue, QueueParam("name")]` for named resources
- [ ] DI helpers: queue_token(), get_queue(), DEFAULT_QUEUE_TOKEN
- [ ] QueueLayer reads the resource links file and registers tokens
- [ ] SQS provider: SendMessage with all options (body, group_id, deduplication_id, delay_seconds, attributes)
- [ ] SQS provider: SendMessageBatch with auto-chunking >10 into batches of 10
- [ ] SQS provider: partial failure handling across chunks
- [ ] SQS provider: all ClientErrors wrapped in QueueError
- [ ] Redis provider: XADD to `celerity:queue:{name}` stream with correct fields
- [ ] Redis provider: batch via redis.pipeline()
- [ ] Redis provider: URL from CELERITY_REDIS_ENDPOINT, default redis://localhost:6379
- [ ] FIFO queue support via group_id and deduplication_id
- [ ] Integration tests against LocalStack SQS
- [ ] Integration tests against Docker Valkey
- [ ] SQS provider: all operations traced via _traced() helper with span names celerity.queue.{operation}
- [ ] SQS provider: debug logging via logging.getLogger("celerity.queue.sqs") on each operation
- [ ] Redis provider: all operations traced via _traced() helper with span names celerity.queue.{operation}
- [ ] Redis provider: debug logging via logging.getLogger("celerity.queue.redis") on each operation
- [ ] Tracer resolved in QueueLayer via contextlib.suppress, passed to factory
- [ ] SQS config captured from environment variables (matching datastore/bucket pattern)
- [ ] Lazy SQS client creation via AsyncExitStack (matching datastore/bucket pattern)
- [ ] All operations wrapped in QueueError on failure
