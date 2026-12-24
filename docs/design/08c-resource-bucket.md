# Phase 8c: Bucket Resource (S3 Object Storage)

## Objective

Implement the object storage resource abstraction with an S3 provider via `aioboto3`. The design uses a two-level client model: `ObjectStorage` manages the S3 session and produces per-bucket `Bucket` handles. Operations include get (with range reads and streaming body), put, delete, info, exists, list (cursor-based pagination), copy (same/cross-bucket with metadata override), and presigned URL generation. Local environments (MinIO) use `force_path_style=True`.

## Dependencies

- Phase 8 (Shared) -- resource links, config, tokens, layer patterns
- `aioboto3` -- async S3 client (wraps `aiobotocore` which wraps `botocore`)

## Node SDK Reference

- `celerity-node-sdk/packages/bucket/src/types.ts` -- ObjectStorage, Bucket ABCs, ObjectInfo, GetObjectResult
- `celerity-node-sdk/packages/bucket/src/providers/s3/s3-object-storage.ts` -- S3ObjectStorage, S3Bucket
- `celerity-node-sdk/packages/bucket/src/providers/s3/s3-object-listing.ts` -- S3ObjectListing (async iterator)
- `celerity-node-sdk/packages/bucket/src/providers/s3/config.ts` -- S3 config capture

## Module Layout

```
src/celerity/resources/bucket/
├── __init__.py              # Re-exports ObjectStorage, Bucket, get_bucket, DEFAULT_BUCKET_TOKEN, etc.
├── types.py                 # ObjectStorage, Bucket ABCs, ObjectInfo, GetObjectResult, all option types
├── errors.py                # BucketError
├── factory.py               # create_object_storage()
├── params.py                # BucketParam marker, BucketResource alias, bucket_token(), get_bucket()
├── layer.py                 # ObjectStorageLayer
└── providers/
    └── s3/
        ├── __init__.py
        ├── types.py         # S3ObjectStorageConfig
        ├── config.py        # capture_s3_config()
        ├── client.py        # S3ObjectStorage, S3Bucket
        └── listing.py       # S3ObjectListing (AsyncIterator)
```

## API Surface

### ObjectStorage ABC

```python
class ObjectStorage(ABC):
    """Top-level object storage client managing the provider session.

    Resource name to provider-specific identifier mapping (e.g. S3
    bucket name, GCS bucket name) is resolved at construction time
    so ``bucket()`` takes only the logical resource name.
    """

    @abstractmethod
    def bucket(self, name: str) -> Bucket:
        """Get a bucket handle for a named resource.

        Args:
            name: The logical resource name. The provider maps this
                to a physical identifier internally.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying provider session."""
```

### Bucket ABC

```python
class Bucket(ABC):
    """Per-bucket handle with full object storage API."""

    @abstractmethod
    async def get(
        self,
        key: str,
        options: GetObjectOptions | None = None,
    ) -> GetObjectResult | None:
        """Get an object by key. Returns None if not found.

        Supports range reads via options.range_start / options.range_end.
        """

    @abstractmethod
    async def put(
        self,
        key: str,
        body: str | bytes,
        options: PutObjectOptions | None = None,
    ) -> None:
        """Put an object. String bodies are encoded to UTF-8.

        Options: content_type, metadata (custom key-value pairs).
        """

    @abstractmethod
    async def delete(self, key: str) -> None:
        """Delete an object by key. No error if the key does not exist."""

    @abstractmethod
    async def info(self, key: str) -> ObjectInfo | None:
        """Get object metadata (head). Returns None if not found."""

    @abstractmethod
    async def exists(self, key: str) -> bool:
        """Check if an object exists."""

    @abstractmethod
    def list(
        self,
        options: ListObjectsOptions | None = None,
    ) -> AsyncIterator[ObjectInfo]:
        """List objects with cursor-based pagination.

        Options: prefix, max_keys (per page), cursor (continuation token).
        Returns an AsyncIterator that lazily fetches pages.
        """

    @abstractmethod
    async def copy(
        self,
        source_key: str,
        dest_key: str,
        options: CopyObjectOptions | None = None,
    ) -> None:
        """Copy an object within the same bucket or across buckets.

        Options: dest_bucket (cross-bucket copy), metadata (override),
        content_type (override).
        """

    @abstractmethod
    async def sign_url(
        self,
        key: str,
        options: SignUrlOptions | None = None,
    ) -> str:
        """Generate a presigned URL for reading or writing an object.

        Options: expires_in (seconds, default 3600), method ("get" | "put").
        """
```

### Data Types

```python
# celerity/resources/bucket/types.py

@dataclass(frozen=True)
class ObjectInfo:
    """Metadata about a stored object."""
    key: str
    size: int
    content_type: str
    last_modified: datetime
    etag: str
    metadata: dict[str, str]

@dataclass
class GetObjectResult:
    """Result of a get operation with streaming body."""
    body: AsyncIterator[bytes]
    info: ObjectInfo

    async def read(self) -> bytes:
        """Consume the entire body into bytes."""
        chunks: list[bytes] = []
        async for chunk in self.body:
            chunks.append(chunk)
        return b"".join(chunks)

    async def read_text(self, encoding: str = "utf-8") -> str:
        """Consume the entire body into a string."""
        return (await self.read()).decode(encoding)

@dataclass(frozen=True)
class GetObjectOptions:
    """Options for get operations."""
    range_start: int | None = None
    range_end: int | None = None

@dataclass(frozen=True)
class PutObjectOptions:
    """Options for put operations."""
    content_type: str | None = None
    metadata: dict[str, str] | None = None

@dataclass(frozen=True)
class ListObjectsOptions:
    """Options for list operations."""
    prefix: str | None = None
    max_keys: int | None = None
    cursor: str | None = None

@dataclass(frozen=True)
class CopyObjectOptions:
    """Options for copy operations."""
    dest_bucket: str | None = None
    metadata: dict[str, str] | None = None
    content_type: str | None = None

@dataclass(frozen=True)
class SignUrlOptions:
    """Options for presigned URL generation."""
    expires_in: int = 3600
    method: str = "get"   # "get" or "put"
```

### S3 Provider Configuration

```python
# celerity/resources/bucket/providers/s3/types.py

@dataclass(frozen=True)
class S3ObjectStorageConfig:
    """Configuration for the S3 object storage provider."""
    endpoint_url: str | None
    region: str
    force_path_style: bool

# celerity/resources/bucket/providers/s3/config.py

def capture_s3_config(
    config_namespace: ConfigNamespace,
    config_key: str,
) -> S3ObjectStorageConfig:
    """Capture S3 configuration from config keys.

    Config keys read:
        {configKey}_endpoint    (optional, for local/custom endpoints)
        {configKey}_region      (default "us-east-1")
        {configKey}_pathStyle   (default "false", forced to "true" for local)

    In local environments (functions deploy target), force_path_style
    is always True for MinIO compatibility.
    """
```

### S3 Provider -- Client

```python
# celerity/resources/bucket/providers/s3/client.py

class S3ObjectStorage(ObjectStorage):
    """ObjectStorage backed by S3 via aioboto3."""

    def __init__(
        self,
        session: Any,
        config: S3ObjectStorageConfig,
        tracer: Tracer,
        resource_ids: dict[str, str] | None = None,
    ) -> None:
        self._session = session
        self._config = config
        self._tracer = tracer
        self._resource_ids = resource_ids or {}
        self._client: Any = None

    async def _ensure_client(self) -> Any:
        """Lazily create the S3 client on first use."""
        if self._client is None:
            self._client = await self._session.client(
                "s3",
                endpoint_url=self._config.endpoint_url,
                region_name=self._config.region,
                config=Config(s3={"addressing_style": "path"})
                if self._config.force_path_style else None,
            )
        return self._client

    def bucket(self, name: str) -> Bucket:
        bucket_name = self._resource_ids.get(name, name)
        return S3Bucket(
            storage=self,
            bucket_name=bucket_name,
            tracer=self._tracer,
        )

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()


class S3Bucket(Bucket):
    """Per-bucket S3 implementation."""

    def __init__(self, storage: S3ObjectStorage, bucket_name: str, tracer: Tracer) -> None:
        self._storage = storage
        self._bucket_name = bucket_name
        self._tracer = tracer

    async def get(self, key: str, options: GetObjectOptions | None = None) -> GetObjectResult | None:
        """S3 GetObject. Returns None on NoSuchKey (404).

        Range reads: sets Range header from options.range_start/range_end.
        Body is wrapped in an AsyncIterator[bytes] that streams from
        the S3 response body.
        Traced via self._tracer.
        """

    async def put(self, key: str, body: str | bytes, options: PutObjectOptions | None = None) -> None:
        """S3 PutObject. Encodes string bodies to UTF-8.

        Sets ContentType and Metadata from options if provided.
        Traced via self._tracer.
        """

    async def delete(self, key: str) -> None:
        """S3 DeleteObject. No-op if key does not exist.

        Traced via self._tracer.
        """

    async def info(self, key: str) -> ObjectInfo | None:
        """S3 HeadObject. Returns None on 404.

        Populates ObjectInfo from response headers.
        Traced via self._tracer.
        """

    async def exists(self, key: str) -> bool:
        """Delegates to info(), returns True if not None."""

    def list(self, options: ListObjectsOptions | None = None) -> AsyncIterator[ObjectInfo]:
        """Returns S3ObjectListing async iterator.

        Delegates pagination to S3ObjectListing.
        """

    async def copy(self, source_key: str, dest_key: str, options: CopyObjectOptions | None = None) -> None:
        """S3 CopyObject.

        CopySource: {self._bucket_name}/{source_key}
        Destination bucket: options.dest_bucket or self._bucket_name.
        If metadata override provided, sets MetadataDirective='REPLACE'.
        Traced via self._tracer.
        """

    async def sign_url(self, key: str, options: SignUrlOptions | None = None) -> str:
        """S3 generate_presigned_url.

        method="get" -> ClientMethod='get_object'
        method="put" -> ClientMethod='put_object'
        ExpiresIn from options.expires_in.
        Traced via self._tracer.
        """
```

### S3 Provider -- Object Listing

```python
# celerity/resources/bucket/providers/s3/listing.py

class S3ObjectListing:
    """Async iterator over S3 ListObjectsV2 pages.

    Lazily fetches pages using ContinuationToken for cursor-based
    pagination. Each page yields individual ObjectInfo items.
    Traced per-page via the tracer.

    Usage:
        async for obj in bucket.list(ListObjectsOptions(prefix="images/")):
            print(obj.key, obj.size)
    """

    def __init__(
        self,
        client: Any,
        bucket_name: str,
        prefix: str | None,
        max_keys: int | None,
        cursor: str | None,
        tracer: Tracer,
    ) -> None:
        self._client = client
        self._bucket_name = bucket_name
        self._prefix = prefix
        self._max_keys = max_keys
        self._continuation_token = cursor
        self._tracer = tracer
        self._done = False
        self._buffer: list[ObjectInfo] = []
        self._buffer_index = 0

    def __aiter__(self) -> AsyncIterator[ObjectInfo]:
        return self

    async def __anext__(self) -> ObjectInfo:
        """Return next ObjectInfo, fetching a new page if needed.

        Raises StopAsyncIteration when all pages are exhausted.
        Each page fetch is traced via self._tracer.
        """
        if self._buffer_index < len(self._buffer):
            item = self._buffer[self._buffer_index]
            self._buffer_index += 1
            return item

        if self._done:
            raise StopAsyncIteration

        await self._fetch_page()

        if not self._buffer:
            raise StopAsyncIteration

        self._buffer_index = 1
        return self._buffer[0]

    async def _fetch_page(self) -> None:
        """Call S3 ListObjectsV2 and populate the buffer.

        Sets ContinuationToken for subsequent pages.
        Maps S3 Contents entries to ObjectInfo (requires separate
        HeadObject for metadata, or stores empty metadata from list).
        """

    @property
    def cursor(self) -> str | None:
        """The continuation token for resuming pagination."""
        return self._continuation_token
```

### Factory

```python
# celerity/resources/bucket/factory.py

def create_object_storage(
    config: S3ObjectStorageConfig | None = None,
    tracer: CelerityTracer | None = None,
    provider: Platform | None = None,
    resource_ids: dict[str, str] | None = None,
) -> ObjectStorage:
    """Create an ObjectStorage instance for the detected platform.

    Args:
        config: Optional provider-specific config.
        tracer: Optional tracer for instrumenting operations.
        provider: Override platform detection (mainly for testing).
        resource_ids: Mapping of logical resource name to physical
            resource identifier (e.g. S3 bucket name). Resolved by
            the layer from the config service before client creation.
    """
```

### DI Parameter Types and Helpers

```python
# celerity/resources/bucket/params.py

from typing import Annotated
from celerity.resources._tokens import default_token, resource_token

# --- Marker class (carries DI metadata) ---

class BucketParam:
    """DI marker for bucket injection. Used inside Annotated[...]."""

    def __init__(self, name: str | None = None) -> None:
        self.resource_type = "bucket"
        self.resource_name = name

# --- Token factories ---

def bucket_token(resource_name: str) -> str:
    return resource_token("bucket", resource_name)

DEFAULT_BUCKET_TOKEN = default_token("bucket")

# --- Type-safe aliases (what developers import and use) ---

BucketResource = Annotated[Bucket, BucketParam()]
"""Default bucket — type checker sees Bucket, DI resolves via celerity:bucket:default."""

# --- Programmatic helper (non-DI) ---

async def get_bucket(
    container: ServiceContainer, resource_name: str | None = None,
) -> Bucket:
    """Resolve a Bucket handle from the container without DI."""
    token = bucket_token(resource_name) if resource_name else DEFAULT_BUCKET_TOKEN
    result: Bucket = await container.resolve(token)
    return result
```

#### Three Access Patterns

```python
from celerity.resources.bucket import BucketResource, BucketParam, get_bucket

# 1. Handler parameter injection — type checker knows this is Bucket
@http_get("/files")
async def list_files(self, bucket: BucketResource) -> HttpResponse:
    async for obj in bucket.list():  # ✓ autocomplete for Bucket methods
        ...

# 2. Constructor injection (DI) — type-safe, same syntax
@injectable()
class FileService:
    def __init__(self, bucket: BucketResource) -> None:
        self.bucket = bucket  # type checker: Bucket ✓

# Named resource (when multiple buckets exist):
@injectable()
class ImageService:
    def __init__(self, bucket: Annotated[Bucket, BucketParam("images")]) -> None:
        self.bucket = bucket  # type checker: Bucket ✓

# 3. Programmatic helper (non-DI)
bucket = await get_bucket(container)
named = await get_bucket(container, "images")
```

### Layer

```python
# celerity/resources/bucket/layer.py

class ObjectStorageLayer(CelerityLayer):
    """System layer that initialises object storage resources from resource links.

    handle():
    1. Read the resource links file for bucket resources
    2. Resolve tracer (optional, via contextlib.suppress)
    3. Resolve all resource name → physical ID mappings from config service
    4. create_object_storage(tracer=tracer, resource_ids=mapping) — one shared client
    5. For each bucket resource link:
       a. storage.bucket(resource_name) — resolves bucket name internally
       b. Register under bucket_token(resource_name)
    6. If exactly one bucket resource, also register under DEFAULT_BUCKET_TOKEN

    Idempotent: second handle() call is a no-op.
    dispose(): Close all ObjectStorage clients.
    """
```

## Design Decisions

### `aioboto3` for async S3 operations

**Decision:** Use `aioboto3` (which wraps `aiobotocore`) for all S3 operations.

**Rationale:** `aioboto3` is the standard async AWS SDK for Python. It provides the same API surface as `boto3` but backed by `aiohttp` for non-blocking I/O. It handles credential resolution, retries, and session management natively. Unlike synchronous `boto3` in a thread pool, this avoids thread overhead and integrates naturally with the SDK's async-first architecture.

### Two-level client model: ObjectStorage -> Bucket

**Decision:** `ObjectStorage` is the session-level client, `Bucket` is the per-bucket handle. A single `ObjectStorage` can produce multiple `Bucket` handles sharing the same underlying S3 client.

**Rationale:** This mirrors S3's natural model where a single set of credentials and endpoint configuration serves multiple buckets. The two-level design avoids creating redundant sessions and lets cross-bucket copy work through a single client. It also matches the cache pattern (`CacheClient` -> `Cache`) for consistency across resource types.

### `force_path_style=True` for local environments

**Decision:** In local environments (functions deploy target), the S3 provider always sets `s3.addressing_style = "path"` in the botocore config.

**Rationale:** MinIO and LocalStack require path-style addressing (`http://localhost:4566/bucket/key`) rather than virtual-hosted style (`http://bucket.localhost:4566/key`). Virtual-hosted style fails in local environments because DNS resolution for `bucket.localhost` does not exist. Production AWS S3 uses virtual-hosted style by default and does not need this override.

### Streaming body as `AsyncIterator[bytes]`

**Decision:** `GetObjectResult.body` is an `AsyncIterator[bytes]` rather than eagerly reading the full body into memory. Convenience methods `read()` and `read_text()` are provided for small objects.

**Rationale:** Object storage frequently handles large files (images, archives, logs). Streaming avoids loading multi-megabyte objects entirely into memory. The async iterator integrates naturally with async for loops and can be piped to other async consumers. The `read()` and `read_text()` convenience methods cover the common case of small objects where full materialization is acceptable.

### NotFound -> None instead of raising

**Decision:** `get()`, `info()`, and `exists()` return `None` or `False` for missing keys instead of raising `BucketError`.

**Rationale:** Checking for object existence is a normal control flow pattern, not an exceptional condition. Returning `None` enables natural `if result := await bucket.get(key):` patterns. Actual errors (network failures, permission denied) still raise `BucketError`.

### Presigned URL support for both read and write

**Decision:** `sign_url()` supports both `"get"` (download) and `"put"` (upload) methods via the `method` option.

**Rationale:** Presigned URLs are commonly used for both direct browser downloads and direct browser uploads. S3's `generate_presigned_url` supports both `get_object` and `put_object` client methods. Exposing both through a single API keeps the surface minimal while covering the two primary use cases.

### ListObjectsV2 with cursor-based pagination

**Decision:** `list()` returns an `S3ObjectListing` async iterator that uses S3's `ContinuationToken` for cursor-based pagination. The cursor is exposed as a property for resumable listing.

**Rationale:** S3 `ListObjectsV2` natively uses continuation tokens rather than offset-based pagination. Exposing the cursor allows callers to persist and resume listing across requests (e.g., paginated API endpoints). The async iterator pattern hides pagination mechanics while remaining lazy -- pages are only fetched as items are consumed.

## Testing Strategy

### Test files

```
tests/
├── test_bucket_types.py              # BucketError, option/result dataclasses
├── test_bucket_params.py             # BucketParam marker, BucketResource alias, bucket_token(), DEFAULT_BUCKET_TOKEN, get_bucket()
├── test_bucket_helpers.py            # get_bucket() resolution from container
├── test_bucket_provider.py           # S3Bucket unit tests (mock S3 client), all operations, error wrapping, tracer spans
├── test_bucket_listing.py            # S3ObjectListing pagination, error handling, tracer per page
├── test_bucket_layer.py              # ObjectStorageLayer: token registration, default token, idempotent
└── integration/
    └── test_bucket_s3.py             # Full integration against LocalStack S3
```

### Unit Tests (no S3 needed)

**`test_bucket_types.py`:**
- BucketError has name, message, and `bucket` property
- ObjectInfo construction with all fields
- GetObjectResult construction with body and info
- GetObjectOptions with range_start / range_end
- PutObjectOptions with content_type and metadata
- ListObjectsOptions with prefix, max_keys, cursor
- CopyObjectOptions with dest_bucket, metadata, content_type
- SignUrlOptions defaults (expires_in=3600, method="get")

**`test_bucket_params.py`:**
- `DEFAULT_BUCKET_TOKEN` equals `"celerity:bucket:default"`
- `bucket_token("my-bucket")` returns `"celerity:bucket:my-bucket"`
- `BucketResource` alias resolves to `Annotated[Bucket, BucketParam()]`
- `Annotated[Bucket, BucketParam("images")]` resolves to named bucket with correct marker
- `get_bucket()` with default token
- `get_bucket(bucket_token("custom"))` with custom token

**`test_bucket_helpers.py`:**
- `get_bucket()` resolves ObjectStorage from container and returns Bucket handle
- `get_bucket()` raises when token not registered
- `get_bucket()` with explicit token resolves correctly

**`test_bucket_provider.py`:**
- **get:** returns GetObjectResult with streaming body and ObjectInfo metadata
- **get:** returns None for missing key (NoSuchKey / 404 -> None)
- **get:** range read sets Range header, returns partial content
- **get:** wraps S3 errors in BucketError
- **get:** creates tracer span
- **put:** sends string body as UTF-8 bytes
- **put:** sends bytes body directly
- **put:** sets ContentType from options
- **put:** sets custom Metadata from options
- **put:** creates tracer span
- **delete:** calls S3 DeleteObject
- **delete:** no error for non-existent key
- **delete:** creates tracer span
- **info:** returns ObjectInfo from HeadObject response
- **info:** returns None for missing key (404 -> None)
- **info:** creates tracer span
- **exists:** returns True when info() is not None
- **exists:** returns False when info() returns None
- **copy:** copies within same bucket (CopySource format)
- **copy:** copies across buckets when dest_bucket specified
- **copy:** sets MetadataDirective='REPLACE' when metadata override provided
- **copy:** sets content_type override
- **copy:** creates tracer span
- **sign_url:** generates presigned GET URL (get_object)
- **sign_url:** generates presigned PUT URL (put_object)
- **sign_url:** respects custom expires_in
- **sign_url:** creates tracer span
- **error wrapping:** S3 ClientError wrapped in BucketError

**`test_bucket_listing.py`:**
- Single page: iterates all items, stops
- Multi-page: fetches second page via ContinuationToken
- Empty result: raises StopAsyncIteration immediately
- Prefix filtering: passes Prefix parameter to S3
- max_keys: passes MaxKeys parameter to S3
- Cursor resume: passes ContinuationToken to first request
- Cursor property: exposes current continuation token
- Error on fetch: wraps S3 error in BucketError
- Tracer: creates span per page fetch

**`test_bucket_layer.py`:**
- No-op when no bucket resource links
- Creates ObjectStorage and registers per-resource bucket token
- Registers default token when single bucket resource
- Does NOT register default token when multiple bucket resources
- Idempotent (second handle call does not re-init)
- Passes through to next handler
- `dispose()` calls `object_storage.close()`

### Integration Tests (LocalStack S3)

**`integration/test_bucket_s3.py`:**

**Global setup:**
1. Create `test-bucket` and `copy-dest-bucket`
2. Seed `hello.txt` with body `"Hello, World!"`, content type `text/plain`, metadata `{"greeting": "hello"}`
3. Seed 15 `list-test/item-{00..14}.txt` objects for pagination tests
4. Seed `range-test.bin` with known binary content (e.g., 256 bytes `0x00..0xFF`)

**Tests:**

- **get (data and metadata):** get `hello.txt`, verify body reads `"Hello, World!"`, content type is `text/plain`, metadata contains `greeting=hello`
- **get (missing key):** get `nonexistent.txt`, verify returns None
- **get (range read):** get `range-test.bin` with `range_start=10, range_end=19`, verify returns exactly 10 bytes matching expected slice
- **put (string body):** put `put-test.txt` with string body and `text/plain`, get it back, verify content
- **put (bytes body):** put `put-binary.bin` with bytes body and `application/octet-stream`, get it back, verify content
- **put (content type and metadata):** put with custom content type and metadata, info to verify they are set
- **delete:** put then delete an object, verify get returns None
- **info:** info on `hello.txt`, verify key, size, content_type, last_modified, etag, metadata
- **exists:** exists on `hello.txt` returns True, exists on `nonexistent.txt` returns False
- **list (full prefix):** list with prefix `list-test/`, verify yields all 15 items
- **list (pagination):** list with prefix `list-test/` and `max_keys=5`, verify yields all 15 items across 3 pages
- **list (cursor resume):** list with `max_keys=5`, consume first page, use cursor to start a new listing, verify remaining items
- **list (empty prefix):** list with prefix `nonexistent-prefix/`, verify yields 0 items
- **copy (same bucket):** copy `hello.txt` to `hello-copy.txt` within `test-bucket`, get copy, verify content matches
- **copy (cross-bucket):** copy `hello.txt` to `hello-cross.txt` in `copy-dest-bucket`, get from dest bucket, verify content matches
- **copy (metadata override):** copy `hello.txt` to `hello-meta.txt` with new metadata, info on copy, verify new metadata and original body preserved
- **sign_url (read):** sign_url for `hello.txt` with method `"get"`, HTTP GET the URL, verify body is `"Hello, World!"`
- **sign_url (write):** sign_url for `signed-upload.txt` with method `"put"`, HTTP PUT content to the URL, get the object back, verify content

**Global teardown:** Delete all objects in `test-bucket` and `copy-dest-bucket`, delete both buckets.

## Acceptance Criteria

- [ ] ObjectStorage and Bucket ABCs defined with all methods
- [ ] BucketError with resource identifier
- [ ] ObjectInfo, GetObjectResult, and all option dataclasses defined
- [ ] GetObjectResult has streaming AsyncIterator[bytes] body with read()/read_text() convenience methods
- [ ] S3 config capture with force_path_style for local environments
- [ ] S3ObjectStorage creates aioboto3 client lazily
- [ ] S3Bucket.get returns streaming body with ObjectInfo, None for missing keys, supports range reads
- [ ] S3Bucket.put handles string and bytes bodies, content type, custom metadata
- [ ] S3Bucket.delete is idempotent (no error on missing key)
- [ ] S3Bucket.info returns ObjectInfo from HeadObject, None for missing keys
- [ ] S3Bucket.exists delegates to info()
- [ ] S3Bucket.list returns S3ObjectListing async iterator with cursor-based pagination
- [ ] S3ObjectListing lazily fetches pages, exposes cursor for resumption, traced per page
- [ ] S3Bucket.copy supports same-bucket, cross-bucket, and metadata override
- [ ] S3Bucket.sign_url generates presigned URLs for both read and write
- [ ] All operations traced via tracer
- [ ] All S3 errors wrapped in BucketError
- [ ] ObjectStorageLayer reads the resource links file and registers tokens
- [ ] DEFAULT_BUCKET_TOKEN registered when single bucket resource
- [ ] DI parameter types: BucketParam marker, BucketResource `Annotated` alias, `Annotated[Bucket, BucketParam("name")]` for named resources
- [ ] DI helpers: bucket_token(), get_bucket(), DEFAULT_BUCKET_TOKEN
- [ ] Full integration test suite against LocalStack S3
