# Phase 8e: Topic Resource (Pub/Sub)

## Objective

Implement the topic (pub/sub) resource abstraction with two providers: SNS for AWS production deployments and Redis Pub/Sub for local development. The topic resource follows a two-level client pattern (TopicClient -> Topic handle) and supports FIFO topics via group_id and deduplication_id, batch publishing with auto-chunking for SNS limits, and partial failure handling.

## Dependencies

- Phase 8 (Shared) -- resource links, config, tokens, layer patterns
- `aioboto3` -- async SNS client for AWS provider
- `redis[hiredis]` -- async Redis client for local dev provider

## Module Layout

```
src/celerity/resources/topic/
├── __init__.py              # Re-exports TopicClient, Topic, get_topic, DEFAULT_TOPIC_TOKEN, etc.
├── types.py                 # TopicClient, Topic ABCs, PublishOptions, BatchPublishEntry, BatchPublishResult
├── errors.py                # TopicError
├── factory.py               # create_topic_client()
├── params.py                # TopicParam marker, TopicResource alias, topic_token(), get_topic()
├── layer.py                 # TopicLayer
└── providers/
    ├── __init__.py
    ├── sns/
    │   ├── __init__.py
    │   ├── types.py         # SNSTopicConfig
    │   ├── config.py        # capture_sns_config()
    │   └── client.py        # SNSTopicClient, SNSTopic
    └── redis/
        ├── __init__.py
        ├── types.py         # RedisTopicConfig
        └── client.py        # RedisTopicClient, RedisTopic
```

## API Surface

### TopicClient ABC

```python
class TopicClient(ABC):
    """Top-level topic client managing the underlying connection.

    Resource name to provider-specific identifier mapping (e.g. SNS
    topic ARN) is resolved at construction time so ``topic()`` takes
    only the logical resource name.
    """

    @abstractmethod
    def topic(self, name: str) -> Topic:
        """Get a topic handle for a named resource.

        Args:
            name: The logical resource name. The provider maps this
                to a physical identifier internally.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying connection."""
```

### Topic ABC

```python
class Topic(ABC):
    """Per-resource topic handle for publishing messages."""

    @abstractmethod
    async def publish(
        self,
        body: str,
        options: PublishOptions | None = None,
    ) -> str:
        """Publish a single message to the topic.

        Returns the message ID assigned by the provider.
        """

    @abstractmethod
    async def publish_batch(
        self,
        entries: list[BatchPublishEntry],
    ) -> BatchPublishResult:
        """Publish a batch of messages to the topic.

        Auto-chunks entries exceeding the provider batch limit (10 for SNS).
        Returns a result containing successful and failed entries.
        """
```

### PublishOptions

```python
@dataclass(frozen=True)
class PublishOptions:
    """Options for a single publish operation."""
    group_id: str | None = None
    deduplication_id: str | None = None
    subject: str | None = None
    attributes: dict[str, str] | None = None
```

### BatchPublishEntry

```python
@dataclass(frozen=True)
class BatchPublishEntry:
    """A single entry in a batch publish request."""
    id: str
    body: str
    group_id: str | None = None
    deduplication_id: str | None = None
    subject: str | None = None
    attributes: dict[str, str] | None = None
```

### BatchPublishResult

```python
@dataclass(frozen=True)
class BatchPublishFailure:
    """A single failed entry in a batch publish result."""
    id: str
    code: str
    message: str
    sender_fault: bool

@dataclass(frozen=True)
class BatchPublishSuccess:
    """A single successful entry in a batch publish result."""
    id: str
    message_id: str

@dataclass(frozen=True)
class BatchPublishResult:
    """Result of a batch publish operation."""
    successful: list[BatchPublishSuccess]
    failed: list[BatchPublishFailure]
```

### TopicError

```python
class TopicError(Exception):
    """Error raised by topic operations.

    Wraps provider-specific errors (SNS ClientError, Redis errors)
    into a consistent error type.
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

### DI Parameter Types and Helpers

```python
# celerity/resources/topic/params.py

from typing import Annotated
from celerity.resources._tokens import default_token, resource_token

# --- Marker class (carries DI metadata) ---

class TopicParam:
    """DI marker for topic injection. Used inside Annotated[...]."""

    resource_type: str = "topic"

    def __init__(self, name: str | None = None) -> None:
        self.resource_name = name

# --- Token factories ---

def topic_token(name: str) -> str:
    return resource_token("topic", name)

DEFAULT_TOPIC_TOKEN = default_token("topic")

# --- Type-safe aliases (what developers import and use) ---

TopicResource = Annotated[Topic, TopicParam()]
"""Default topic — type checker sees Topic, DI resolves via celerity:topic:default."""

# --- Programmatic helper (non-DI) ---

async def get_topic(
    container: ServiceContainer, resource_name: str | None = None,
) -> Topic:
    """Resolve a Topic handle from the container without DI."""
    token = topic_token(resource_name) if resource_name else DEFAULT_TOPIC_TOKEN
    result: Topic = await container.resolve(token)
    return result
```

#### Three Access Patterns

```python
from celerity.resources.topic import TopicResource, TopicParam, get_topic

# 1. Handler parameter injection — type checker knows this is Topic
@http_post("/publish")
async def publish(self, topic: TopicResource) -> HttpResponse:
    await topic.publish("hello")  # ✓ autocomplete for Topic methods

# 2. Constructor injection (DI) — type-safe, same syntax
@injectable()
class EventPublisher:
    def __init__(self, topic: TopicResource) -> None:
        self.topic = topic  # type checker: Topic ✓

# Named resource (when multiple topics exist):
@injectable()
class OrderNotifier:
    def __init__(self, topic: Annotated[Topic, TopicParam("orders")]) -> None:
        self.topic = topic  # type checker: Topic ✓

# 3. Programmatic helper (non-DI)
topic = await get_topic(container)
named = await get_topic(container, "orders")
```

## Provider: SNS (AWS)

### SNS Configuration

```python
# celerity/resources/topic/providers/sns/types.py

@dataclass(frozen=True)
class SNSTopicConfig:
    """SNS client configuration.

    This is shared across all topic resources — per-resource topic
    ARNs are resolved separately by the layer.
    """
    region: str | None = None
    endpoint_url: str | None = None
```

### SNS Config Capture

```python
# celerity/resources/topic/providers/sns/config.py

def capture_sns_config() -> SNSTopicConfig:
    """Capture SNS client configuration from environment variables.

    This is the only place that reads environment variables for SNS config.

    Environment variables::

        AWS_REGION / AWS_DEFAULT_REGION              -- AWS region
        CELERITY_AWS_SNS_ENDPOINT / AWS_ENDPOINT_URL -- endpoint override
    """
```

### SNS Client Implementation

```python
# celerity/resources/topic/providers/sns/client.py

logger = logging.getLogger("celerity.topic.sns")

class SNSTopicClient(TopicClient):
    """TopicClient backed by SNS via aioboto3."""

    def __init__(
        self,
        session: aioboto3.Session,
        config: SNSTopicConfig,
        tracer: CelerityTracer | None = None,
        resource_ids: dict[str, str] | None = None,
    ) -> None:
        self._session = session
        self._config = config
        self._tracer = tracer
        self._resource_ids = resource_ids or {}
        self._exit_stack = AsyncExitStack()
        self._client: SNSClient | None = None

    async def _ensure_client(self) -> SNSClient:
        """Lazily create the SNS client on first use."""
        if self._client is None:
            kwargs: dict[str, Any] = {}
            if self._config.region:
                kwargs["region_name"] = self._config.region
            if self._config.endpoint_url:
                kwargs["endpoint_url"] = self._config.endpoint_url
            self._client = await self._exit_stack.enter_async_context(
                self._session.client("sns", **kwargs)
            )
            logger.debug(
                "created SNS client region=%s endpoint=%s",
                self._config.region,
                self._config.endpoint_url,
            )
        return self._client

    def topic(self, name: str) -> Topic:
        topic_arn = self._resource_ids.get(name)
        if not topic_arn:
            raise TopicError(f"No topic ARN configured for resource {name!r}")
        return SNSTopic(
            client_provider=self._ensure_client,
            topic_arn=topic_arn,
            tracer=self._tracer,
        )

    async def close(self) -> None:
        await self._exit_stack.aclose()
        self._client = None


class SNSTopic(Topic):
    """Topic handle backed by a single SNS topic ARN.

    All operations instrumented with tracer spans via _traced().
    Debug logging on each operation.
    All exceptions wrapped in TopicError.
    """

    def __init__(
        self,
        client_provider: Callable[[], Awaitable[SNSClient]],
        topic_arn: str,
        tracer: CelerityTracer | None = None,
    ) -> None:
        self._client_provider = client_provider
        self._topic_arn = topic_arn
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

    async def publish(
        self,
        body: str,
        options: PublishOptions | None = None,
    ) -> str:
        """Publish traced as "celerity.topic.publish"."""
        return await self._traced(
            "celerity.topic.publish",
            lambda: self._publish(body, options),
            attributes={"topic.arn": self._topic_arn},
        )

    async def publish_batch(
        self,
        entries: list[BatchPublishEntry],
    ) -> BatchPublishResult:
        """Publish batch traced as "celerity.topic.publish_batch"."""
        return await self._traced(
            "celerity.topic.publish_batch",
            lambda: self._publish_batch(entries),
            attributes={
                "topic.arn": self._topic_arn,
                "topic.batch_size": len(entries),
            },
        )

    async def _publish(self, body: str, options: PublishOptions | None) -> str:
        """Implementation: SNS Publish with TopicArn, Message, Subject, etc."""
        logger.debug("publish %s", self._topic_arn)
        ...

    async def _publish_batch(self, entries: list[BatchPublishEntry]) -> BatchPublishResult:
        """Implementation: auto-chunks and calls SNS PublishBatch."""
        logger.debug("publish_batch %s count=%d", self._topic_arn, len(entries))
        ...
```

## Provider: Redis (Local Dev)

### Redis Configuration

```python
# celerity/resources/topic/providers/redis/types.py

@dataclass(frozen=True)
class RedisTopicConfig:
    """Configuration for a Redis topic provider."""
    endpoint: str    # From CELERITY_REDIS_ENDPOINT env var
```

### Redis Client Implementation

```python
# celerity/resources/topic/providers/redis/client.py

logger = logging.getLogger("celerity.topic.redis")

class RedisTopicClient(TopicClient):
    """TopicClient backed by Redis Pub/Sub for local development.

    Connects to the Redis instance specified by CELERITY_REDIS_ENDPOINT.
    Uses simple PUBLISH commands -- no cluster mode, TLS, or IAM.
    """

    def __init__(
        self,
        client: Redis,
        tracer: CelerityTracer | None = None,
    ) -> None:
        self._client = client
        self._tracer = tracer

    def topic(self, name: str) -> Topic:
        return RedisTopic(
            client=self._client,
            name=name,
            tracer=self._tracer,
        )

    async def close(self) -> None:
        await self._client.aclose()


class RedisTopic(Topic):
    """Topic handle backed by Redis PUBLISH.

    Publishes to channel: celerity:topic:channel:{name}

    All operations are instrumented with tracer spans via _traced().
    Debug logging on each operation via logger.debug().
    All exceptions wrapped in TopicError.

    Message envelope is JSON:
    {
        "body": "<message body>",
        "messageId": "<uuid4>",
        "subject": "<optional subject>",
        "attributes": {<optional attributes>}
    }

    group_id and deduplication_id are ignored for Redis
    as FIFO semantics are not supported in the local dev provider.
    """

    def __init__(
        self,
        client: Redis,
        name: str,
        tracer: CelerityTracer | None = None,
    ) -> None:
        self._client = client
        self._name = name
        self._channel = f"celerity:topic:channel:{name}"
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

    async def publish(
        self,
        body: str,
        options: PublishOptions | None = None,
    ) -> str:
        """Publish traced as "celerity.topic.publish"."""
        return await self._traced(
            "celerity.topic.publish",
            lambda: self._publish(body, options),
            attributes={"topic.channel": self._channel},
        )

    async def publish_batch(
        self,
        entries: list[BatchPublishEntry],
    ) -> BatchPublishResult:
        """Publish batch traced as "celerity.topic.publish_batch"."""
        return await self._traced(
            "celerity.topic.publish_batch",
            lambda: self._publish_batch(entries),
            attributes={
                "topic.channel": self._channel,
                "topic.batch_size": len(entries),
            },
        )

    async def _publish(self, body: str, options: PublishOptions | None) -> str:
        """Implementation: Redis PUBLISH with JSON envelope.

        Constructs a JSON envelope with:
        - body: the message body
        - messageId: a new UUID4 string
        - subject: from options.subject (omitted if None)
        - attributes: from options.attributes (omitted if None)

        group_id and deduplication_id are ignored.
        Returns the generated messageId.
        Wraps Redis errors in TopicError.
        """
        logger.debug("publish %s", self._channel)
        ...

    async def _publish_batch(self, entries: list[BatchPublishEntry]) -> BatchPublishResult:
        """Implementation: pipeline of Redis PUBLISH commands.

        Uses redis.pipeline() to send all PUBLISH commands in a single
        round-trip. Each entry gets its own JSON envelope with a unique
        messageId (UUID4).

        group_id and deduplication_id are ignored per entry.
        Returns BatchPublishResult with all entries as successful
        (Redis PUBLISH does not support partial failures).
        Wraps Redis errors in TopicError.
        """
        logger.debug("publish_batch %s count=%d", self._channel, len(entries))
        ...
```

## Factory

```python
# celerity/resources/topic/factory.py

def create_topic_client(
    config: SNSTopicConfig | None = None,
    tracer: CelerityTracer | None = None,
    provider: Platform | None = None,
    resource_ids: dict[str, str] | None = None,
) -> TopicClient:
    """Create a TopicClient for the detected platform.

    Provider selection is based on ``CELERITY_PLATFORM``:

    - ``"aws"`` → SNS
    - ``"local"`` → Redis Pub/Sub (always Redis regardless of deploy target)
    - ``"gcp"`` → Pub/Sub (not yet implemented)
    - ``"azure"`` → Service Bus Topics (not yet implemented)

    Args:
        config: Optional provider-specific config.
        tracer: Optional tracer for instrumenting operations.
        provider: Override platform detection (mainly for testing).
    """
    resolved_provider = provider or detect_platform()

    if resolved_provider == "aws":
        ...SNSTopicClient...

    if resolved_provider == "local":
        # Local environments always use Redis Pub/Sub regardless of deploy
        # target. The Celerity CLI manages the Redis instance.
        ...RedisTopicClient...

    # Future: "gcp" -> Pub/Sub, "azure" -> Service Bus Topics
    raise TopicError(f"Unsupported topic provider: {resolved_provider!r}")
```

## Layer

```python
# celerity/resources/topic/layer.py

class TopicLayer(CelerityLayer):
    """System layer for topic resources.

    Reads the Celerity CLI-generated resource links file, creates a shared
    ``TopicClient``, resolves per-resource physical IDs from
    the config service, and registers ``Topic`` handles in the
    DI container.

    handle():
    1. Read the resource links file for topic resources
    2. Resolve tracer (optional, via contextlib.suppress)
    3. Resolve all resource name → physical ID mappings from config service
    4. create_topic_client(tracer=tracer, resource_ids=mapping) — one shared client
    5. For each topic resource link:
       a. client.topic(resource_name) — resolves ARN internally
       b. Register under topic_token(resource_name)
    6. If single topic resource, also register under DEFAULT_TOPIC_TOKEN

    dispose(): Close the TopicClient.
    Idempotent: second handle() call is a no-op.
    """
```

## Design Decisions

### Two-level client pattern (TopicClient -> Topic)

**Decision:** Use a two-level abstraction where `TopicClient` manages the connection and `Topic` provides per-resource publish operations.

**Rationale:** Mirrors the cache resource pattern (CacheClient -> Cache). A single connection/session can serve multiple topic handles, avoiding redundant connections. The TopicClient owns the lifecycle (close), while Topic handles are lightweight and stateless beyond their topic identifier.

### SNS batch auto-chunking at 10 entries

**Decision:** `publish_batch` automatically chunks entries into groups of 10 when using the SNS provider, as SNS PublishBatch has a hard limit of 10 entries per request.

**Rationale:** Exposing the SNS batch limit to callers would leak provider implementation details. Auto-chunking keeps the API clean while respecting the SNS constraint. Results from all chunks are aggregated into a single `BatchPublishResult`, and partial failures from any chunk are captured in the `failed` list.

### Redis Pub/Sub for local development only

**Decision:** The Redis provider uses simple `PUBLISH` commands with no cluster mode, TLS, or IAM support.

**Rationale:** The Redis topic provider exists solely for local development and testing. It provides a lightweight pub/sub mechanism without requiring AWS credentials or LocalStack. FIFO semantics (group_id, deduplication_id) are intentionally ignored since Redis Pub/Sub has no ordering guarantees beyond publish order.

### JSON envelope for Redis messages

**Decision:** Redis messages are wrapped in a JSON envelope containing `body`, `messageId`, `subject`, and `attributes`.

**Rationale:** SNS messages carry metadata (MessageId, Subject, MessageAttributes) alongside the body. The JSON envelope ensures consumers receive a consistent message shape regardless of provider, enabling local testing that closely mirrors production behaviour.

### group_id and deduplication_id ignored for Redis

**Decision:** The Redis provider silently ignores `group_id` and `deduplication_id` fields in publish options.

**Rationale:** These fields are SNS FIFO-specific concepts with no meaningful equivalent in Redis Pub/Sub. Raising an error would break local development for applications that use FIFO topics in production. Silently ignoring them provides the best developer experience.

### Platform-based provider selection

**Decision:** `create_topic_client()` reads `CELERITY_PLATFORM` to select the provider: `"aws"` → SNS, `"local"` → Redis Pub/Sub, with future `"gcp"` → Pub/Sub and `"azure"` → Service Bus Topics. Local environments always use Redis Pub/Sub regardless of deploy target.

**Rationale:** Matches the Node SDK pattern. Unlike the datastore (where local emulators differ per cloud provider), topic pub/sub locally always uses Redis Pub/Sub as a lightweight stand-in. The Celerity CLI manages the Redis instance and local-events sidecar.

### Environment variable config capture (matching datastore/bucket)

**Decision:** `capture_sns_config()` reads SNS configuration directly from environment variables (`AWS_REGION`, `CELERITY_AWS_SNS_ENDPOINT`, `AWS_ENDPOINT_URL`) rather than from the config service.

**Rationale:** Consistent with the datastore (`capture_dynamodb_config()`) and bucket (`capture_s3_config()`) patterns. AWS service endpoint/region configuration is deployment-level infrastructure, not application-level secrets. Per-resource topic ARNs are resolved from the config service in the layer.

### Instrumentation via _traced() helper

**Decision:** All `SNSTopic` and `RedisTopic` operations are wrapped in a `_traced()` helper that creates tracer spans when a tracer is available. Debug logging is added to each implementation method in both providers.

**Rationale:** Consistent with the datastore and bucket implementations, including the Redis cache provider which has both tracing and debug logging. Span names follow the pattern `celerity.topic.{operation}` and are shared across providers (same operation semantics regardless of backend). The tracer is optional — when `None`, operations run unwrapped with zero overhead. Debug logging uses `logging.getLogger("celerity.topic.sns")` for SNS and `logging.getLogger("celerity.topic.redis")` for Redis, enabling provider-specific log filtering.

### Sync factory with optional config/tracer

**Decision:** `create_topic_client()` is synchronous, takes optional `config` and `tracer` parameters, and defaults to reading config from environment variables.

**Rationale:** Matches the datastore (`create_datastore_client()`) and bucket (`create_object_storage()`) factory signatures. The SNS client is lazily initialised on first use via `_ensure_client()`, so the factory doesn't need to be async.

### Lazy client creation via AsyncExitStack

**Decision:** `SNSTopicClient` creates the aioboto3 SNS client lazily on first use, managed by `AsyncExitStack`.

**Rationale:** Matches the datastore (`DynamoDBDatastoreClient`) and bucket (`S3ObjectStorage`) patterns. Lazy creation avoids connecting to AWS during bootstrap.

## Testing Strategy

### Test files

```
tests/
├── test_topic_types.py              # TopicError, PublishOptions, BatchPublishEntry, BatchPublishResult
├── test_topic_params.py             # TopicParam marker, TopicResource alias, topic_token(), DEFAULT_TOPIC_TOKEN, get_topic()
├── test_topic_helpers.py            # get_topic() resolution from DI container
├── test_topic_sns_provider.py       # SNSTopic unit tests (mock SNS client)
├── test_topic_redis_provider.py     # RedisTopic unit tests (mock Redis client)
├── test_topic_layer.py              # TopicLayer: token registration, default token, idempotent
└── integration/
    ├── test_topic_sns.py            # LocalStack SNS+SQS integration
    └── test_topic_redis.py          # Valkey pub/sub integration
```

### Unit Tests (no AWS/Redis needed)

**`test_topic_types.py`:**
- TopicError has message and `topic` property
- TopicError with topic=None
- PublishOptions construction with all fields
- PublishOptions construction with defaults (all None)
- BatchPublishEntry construction with all fields
- BatchPublishEntry construction with minimal fields (id, body only)
- BatchPublishSuccess construction
- BatchPublishFailure construction with code, message, sender_fault
- BatchPublishResult construction with successful and failed lists
- BatchPublishResult with empty lists

**`test_topic_params.py`:**
- `DEFAULT_TOPIC_TOKEN` equals `"celerity:topic:default"`
- `topic_token("orders")` returns `"celerity:topic:orders"`
- `topic_token("notifications")` returns `"celerity:topic:notifications"`
- `get_topic()` uses DEFAULT_TOPIC_TOKEN by default
- `get_topic(topic_token("orders"))` uses the specified token
- `TopicResource` alias resolves to `Annotated[Topic, TopicParam()]`
- `Annotated[Topic, TopicParam("orders")]` resolves to named topic with correct marker

**`test_topic_helpers.py`:**
- `get_topic()` resolves TopicClient from DI container
- `get_topic()` raises when no topic registered
- `get_topic(topic_token("orders"))` resolves specific topic client

**`test_topic_sns_provider.py`:**
Unit tests focus on what integration tests cannot cover: error wrapping, tracer spans, and wire-level SNS parameter formatting.
- **error wrapping:** SNS exceptions wrapped in TopicError with cause
- **tracer spans:** publish creates span "celerity.topic.publish" with topic.arn attribute
- **tracer spans:** publish_batch creates span with topic.arn and topic.batch_size attributes
- **tracer spans:** operations work correctly when tracer is None
- **wire-level params:** Subject included when options.subject set
- **wire-level params:** MessageGroupId included when group_id set
- **wire-level params:** MessageDeduplicationId included when deduplication_id set
- **wire-level params:** MessageAttributes formatted correctly when attributes set
- **wire-level params:** optional params omitted when not set
- **batch chunking:** auto-chunks >10 entries into batches of 10
- **batch chunking:** 25 entries produces 3 calls (10, 10, 5)
- **batch chunking:** collects partial failures across chunks

**`test_topic_redis_provider.py`:**
- **Publish:** calls PUBLISH on `celerity:topic:channel:{name}` with JSON envelope
- **Publish envelope:** contains body and messageId (valid UUID)
- **Publish with subject:** envelope includes subject field
- **Publish with attributes:** envelope includes attributes field
- **Publish without options:** envelope has body and messageId only (no subject or attributes keys)
- **Publish ignores group_id:** group_id in options not present in envelope
- **Publish ignores deduplication_id:** deduplication_id in options not present in envelope
- **Publish returns:** generated messageId (UUID string)
- **Publish error:** wraps Redis error in TopicError
- **PublishBatch:** uses redis.pipeline() to send all PUBLISH commands
- **PublishBatch:** each entry gets unique messageId in its envelope
- **PublishBatch result:** all entries returned as successful
- **PublishBatch error:** wraps Redis error in TopicError
- **tracer spans:** publish creates span "celerity.topic.publish" with topic.channel attribute
- **tracer spans:** publish_batch creates span with topic.channel and topic.batch_size attributes
- **tracer spans:** operations work correctly when tracer is None

**`test_topic_layer.py`:**
- No-op when no topic resource links
- Creates client and registers per-resource topic token
- Registers default token when single topic resource
- Does NOT register default token when multiple topic resources
- Idempotent (second handle call does not re-init)
- Passes through to next handler
- `dispose()` calls `client.close()`

### Integration Tests

**`integration/test_topic_sns.py` (LocalStack SNS + SQS subscriber):**
- Create SNS topic and SQS queue, subscribe queue to topic
- Publish a message -> receive from SQS subscription, verify body
- Publish with subject -> verify Subject in received message
- Publish with attributes -> verify MessageAttributes in received message
- Publish to FIFO topic -> verify MessageGroupId and MessageDeduplicationId
- PublishBatch <= 10 -> receive all messages from SQS
- PublishBatch > 10 (auto-chunking) -> receive all messages from SQS
- PublishBatch partial failure handling (if reproducible with LocalStack)

**Global setup:** Create/delete SNS topics and SQS queues per test.

**`integration/test_topic_redis.py` (Valkey Pub/Sub):**
- Subscribe to channel, then publish -> verify received JSON envelope
- Verify envelope contains body, messageId (valid UUID)
- Publish with subject -> verify subject in envelope
- Publish with attributes -> verify attributes in envelope
- PublishBatch -> verify all messages received via subscription
- PublishBatch -> verify each message has unique messageId

**Global setup:** Subscribe/unsubscribe per test, clean state.

## Acceptance Criteria

- [ ] TopicClient and Topic ABCs defined with publish and publish_batch methods
- [ ] TopicError with topic identifier
- [ ] PublishOptions with group_id, deduplication_id, subject, attributes
- [ ] BatchPublishEntry, BatchPublishSuccess, BatchPublishFailure, BatchPublishResult types
- [ ] DI parameter types: TopicParam marker, TopicResource `Annotated` alias, `Annotated[Topic, TopicParam("name")]` for named resources
- [ ] DI helpers: topic_token(), get_topic(), DEFAULT_TOPIC_TOKEN
- [ ] SNS provider: Publish with all options (subject, group_id, deduplication_id, attributes)
- [ ] SNS provider: PublishBatch with auto-chunking at 10 entries
- [ ] SNS provider: Partial failure handling in batch results
- [ ] SNS provider: ClientError wrapped in TopicError
- [ ] Redis provider: PUBLISH to `celerity:topic:channel:{name}` with JSON envelope
- [ ] Redis provider: Envelope contains body, messageId (UUID), optional subject and attributes
- [ ] Redis provider: group_id and deduplication_id silently ignored
- [ ] Redis provider: Batch publish via redis.pipeline()
- [ ] create_topic_client() sync factory with optional config/tracer (matching datastore/bucket)
- [ ] SNS config captured from environment variables (matching datastore/bucket pattern)
- [ ] Lazy SNS client creation via AsyncExitStack (matching datastore/bucket pattern)
- [ ] SNS provider: all operations traced via _traced() helper with span names celerity.topic.{operation}
- [ ] SNS provider: debug logging via logging.getLogger("celerity.topic.sns") on each operation
- [ ] Redis provider: all operations traced via _traced() helper with span names celerity.topic.{operation}
- [ ] Redis provider: debug logging via logging.getLogger("celerity.topic.redis") on each operation
- [ ] Tracer resolved in TopicLayer via contextlib.suppress, passed to factory
- [ ] Redis URL from CELERITY_REDIS_ENDPOINT env var
- [ ] TopicLayer reads the resource links file and registers tokens
- [ ] TopicLayer registers default token for single topic resource
- [ ] TopicLayer is idempotent
- [ ] Full unit test suite with mock providers
- [ ] Integration tests against LocalStack (SNS+SQS) and Valkey (Redis Pub/Sub)
