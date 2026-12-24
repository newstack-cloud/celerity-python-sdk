# Phase 1: Foundation Types, Metadata System, and Common Utilities

## Objective

Build the foundational data structures, metadata primitives, and shared utilities that every other phase depends on. This phase has zero internal dependencies and produces the building blocks for decorators, DI, handlers, and pipelines.

## Dependencies

- Phase 0 (project scaffolding) must be complete

## Node SDK Reference

- `celerity-node-sdk/packages/types/src/` -- all type definitions
- `celerity-node-sdk/packages/common/src/` -- shared utilities
- `celerity-node-sdk/packages/core/src/metadata/` -- metadata storage
- `celerity-node-sdk/packages/core/src/errors/` -- HTTP errors

## Python Architecture

### Module Layout

```
src/celerity/
├── types/
│   ├── __init__.py          # Re-exports all public types
│   ├── common.py            # InjectionToken, Type, Schema protocol
│   ├── http.py              # HttpRequest, HttpResponse, HandlerResponse
│   ├── websocket.py         # WebSocketMessage, WebSocketEventType, etc.
│   ├── consumer.py          # ConsumerEventInput, ConsumerMessage, EventResult
│   ├── schedule.py          # ScheduleEventInput
│   ├── handler.py           # HandlerType enum, ResolvedHandler types
│   ├── module.py            # ModuleMetadata, FunctionHandlerDefinition, GuardDefinition
│   ├── layer.py             # CelerityLayer ABC
│   ├── container.py         # ServiceContainer ABC, Provider types
│   └── guard.py             # GuardInput, GuardResult
├── common/
│   ├── __init__.py
│   └── path_utils.py        # join_handler_path, normalize_path
├── metadata/
│   ├── __init__.py          # Re-exports get_metadata, set_metadata, keys
│   ├── keys.py              # Metadata key constants + get/set primitives
│   └── store.py             # HandlerMetadataStore
└── errors/
    ├── __init__.py
    └── http_exception.py    # HttpError + subclasses
```

## API Surface

### `celerity/types/common.py`

```python
from typing import Any, Protocol, runtime_checkable

type InjectionToken = type | str | Any
type Type[T] = type[T]

@runtime_checkable
class Schema(Protocol):
    """Validation protocol -- any object with a parse() method.
    Compatible with Pydantic v2 models and custom validators."""
    def parse(self, data: Any) -> Any: ...
```

### `celerity/types/http.py`

```python
from dataclasses import dataclass, field
from typing import Any

@dataclass
class HttpRequest:
    method: str
    path: str
    path_params: dict[str, str] = field(default_factory=dict)
    query: dict[str, str | list[str]] = field(default_factory=dict)
    headers: dict[str, str | list[str]] = field(default_factory=dict)
    cookies: dict[str, str] = field(default_factory=dict)
    text_body: str | None = None
    binary_body: bytes | None = None
    content_type: str | None = None
    request_id: str = ""
    request_time: str = ""
    auth: Any = None
    client_ip: str | None = None
    trace_context: dict[str, str] | None = None
    user_agent: str | None = None
    matched_route: str | None = None

@dataclass
class HttpResponse:
    status: int
    headers: dict[str, str] | None = None
    body: str | None = None
    binary_body: bytes | None = None

HandlerResponse = HttpResponse  # Convenience alias
```

### `celerity/types/websocket.py`

```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

class WebSocketEventType(StrEnum):
    CONNECT = "connect"
    MESSAGE = "message"
    DISCONNECT = "disconnect"

class WebSocketMessageType(StrEnum):
    JSON = "json"
    BINARY = "binary"

@dataclass
class WebSocketRequestContext:
    request_id: str
    request_time: float
    path: str
    protocol_version: str
    headers: dict[str, str | list[str]]
    user_agent: str | None = None
    client_ip: str = ""
    query: dict[str, str | list[str]] | None = None
    cookies: dict[str, str] | None = None
    auth: Any = None
    trace_context: dict[str, str] | None = None

@dataclass
class WebSocketMessage:
    message_type: WebSocketMessageType
    event_type: WebSocketEventType
    connection_id: str
    message_id: str
    json_body: Any = None
    binary_body: bytes | None = None
    request_context: WebSocketRequestContext | None = None
    trace_context: dict[str, str] | None = None

class WebSocketSendOptions:
    message_id: str | None = None
    message_type: WebSocketMessageType | None = None

class WebSocketSender(ABC):
    @abstractmethod
    async def send_message(
        self,
        connection_id: str,
        data: Any,
        options: WebSocketSendOptions | None = None,
    ) -> None: ...

# DI token for WebSocketSender injection
WEBSOCKET_SENDER_TOKEN = "celerity:websocket-sender"
```

### `celerity/types/consumer.py`

```python
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

class SourceType(StrEnum):
    BUCKET = "bucket"
    DATASTORE = "datastore"
    QUEUE = "queue"
    TOPIC = "topic"

class BucketEventType(StrEnum):
    CREATED = "created"
    DELETED = "deleted"
    METADATA_UPDATED = "metadataUpdated"

class DatastoreEventType(StrEnum):
    INSERTED = "inserted"
    MODIFIED = "modified"
    REMOVED = "removed"

@dataclass
class ConsumerMessage:
    message_id: str
    body: str
    source: str
    source_type: str | None = None
    source_name: str | None = None
    event_type: str | None = None
    message_attributes: Any = None
    vendor: Any = None

@dataclass
class ConsumerEventInput:
    handler_tag: str
    messages: list[ConsumerMessage]
    vendor: Any = None
    trace_context: dict[str, str] | None = None

@dataclass
class MessageProcessingFailure:
    message_id: str
    error_message: str | None = None

@dataclass
class EventResult:
    success: bool
    failures: list[MessageProcessingFailure] | None = None
    error_message: str | None = None

@dataclass
class ValidatedConsumerMessage[T](ConsumerMessage):
    parsed_body: T | None = None

@dataclass
class BucketEvent:
    key: str
    size: int | None = None
    e_tag: str | None = None

@dataclass
class DatastoreEvent:
    keys: dict[str, Any]
    new_item: dict[str, Any] | None = None
    old_item: dict[str, Any] | None = None
```

### `celerity/types/schedule.py`

```python
from dataclasses import dataclass
from typing import Any

@dataclass
class ScheduleEventInput:
    handler_tag: str
    schedule_id: str
    message_id: str
    schedule: str
    input: Any = None
    vendor: Any = None
    trace_context: dict[str, str] | None = None
```

### `celerity/types/guard.py`

```python
from dataclasses import dataclass
from typing import Any

@dataclass
class GuardInput:
    token: str
    method: str
    path: str
    headers: dict[str, str | list[str]]
    query: dict[str, str | list[str]]
    cookies: dict[str, str]
    body: str | None
    request_id: str
    client_ip: str
    auth: Any
    handler_name: str | None = None

@dataclass
class GuardResult:
    allowed: bool
    auth: Any = None
    status_code: int | None = None
    message: str | None = None

    @classmethod
    def allow(cls, auth: Any = None) -> "GuardResult":
        return cls(allowed=True, auth=auth)

    @classmethod
    def forbidden(cls, message: str = "") -> "GuardResult":
        return cls(allowed=False, status_code=403, message=message)

    @classmethod
    def unauthorized(cls, message: str = "") -> "GuardResult":
        return cls(allowed=False, status_code=401, message=message)
```

### `celerity/types/handler.py`

```python
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

class HandlerType(StrEnum):
    HTTP = "http"
    WEBSOCKET = "websocket"
    CONSUMER = "consumer"
    SCHEDULE = "schedule"
    CUSTOM = "custom"

type HttpMethod = str  # "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"

@dataclass
class ParamMetadata:
    """Metadata for a single handler parameter injection."""
    index: int
    type: str           # "body", "query", "param", "headers", "auth", etc.
    key: str | None = None
    schema: Any | None = None

@dataclass
class ResolvedHandlerBase:
    """Base for all resolved handler types."""
    handler_fn: Any                    # callable
    handler_instance: object | None = None
    controller_class: type | None = None
    is_function_handler: bool = False
    inject_tokens: list[Any] | None = None
    layers: list[Any] = field(default_factory=list)
    param_metadata: list[ParamMetadata] = field(default_factory=list)
    custom_metadata: dict[str, Any] = field(default_factory=dict)
    id: str | None = None

@dataclass
class ResolvedHttpHandler(ResolvedHandlerBase):
    type: HandlerType = HandlerType.HTTP
    path: str | None = None
    method: str | None = None
    protected_by: list[str] = field(default_factory=list)
    is_public: bool = False

@dataclass
class ResolvedWebSocketHandler(ResolvedHandlerBase):
    type: HandlerType = HandlerType.WEBSOCKET
    route: str = ""
    protected_by: list[str] = field(default_factory=list)
    is_public: bool = False

@dataclass
class ResolvedConsumerHandler(ResolvedHandlerBase):
    type: HandlerType = HandlerType.CONSUMER
    handler_tag: str = ""

@dataclass
class ResolvedScheduleHandler(ResolvedHandlerBase):
    type: HandlerType = HandlerType.SCHEDULE
    handler_tag: str = ""

@dataclass
class ResolvedCustomHandler(ResolvedHandlerBase):
    type: HandlerType = HandlerType.CUSTOM
    name: str = ""

type ResolvedHandler = (
    ResolvedHttpHandler
    | ResolvedWebSocketHandler
    | ResolvedConsumerHandler
    | ResolvedScheduleHandler
    | ResolvedCustomHandler
)

@dataclass
class ResolvedGuard:
    name: str
    handler_fn: Any
    handler_instance: object | None = None
    guard_class: type | None = None
    param_metadata: list[ParamMetadata] = field(default_factory=list)
    custom_metadata: dict[str, Any] = field(default_factory=dict)
    inject_tokens: list[Any] | None = None
    is_function_guard: bool = False
```

### `celerity/types/module.py`

```python
from dataclasses import dataclass, field
from typing import Any

@dataclass
class FunctionHandlerDefinition:
    type: str  # "http", "consumer", "schedule", "websocket", "custom"
    handler: Any  # callable
    metadata: dict[str, Any] = field(default_factory=dict)
    id: str | None = None

@dataclass
class GuardDefinition:
    name: str
    handler: Any  # callable
    metadata: dict[str, Any] | None = None

@dataclass
class ModuleMetadata:
    controllers: list[type] | None = None
    function_handlers: list[FunctionHandlerDefinition] | None = None
    guards: list[type | GuardDefinition] | None = None
    providers: list[Any] | None = None  # type | Provider dict
    imports: list[type] | None = None
    exports: list[Any] | None = None    # InjectionToken
    layers: list[Any] | None = None     # CelerityLayer classes/instances
```

### `celerity/types/layer.py`

```python
from abc import ABC, abstractmethod
from typing import Any

class CelerityLayer(ABC):
    """Middleware layer that wraps handler execution."""

    def supports(self, handler_type: str) -> bool:
        """Optional: filter by handler type. Default returns True."""
        return True

    @abstractmethod
    async def handle(self, context: Any, next_handler: Any) -> Any:
        """Execute layer logic, calling next_handler to continue the chain."""
        ...

    async def dispose(self) -> None:
        """Optional: cleanup when the layer is no longer needed."""
        ...
```

### `celerity/types/container.py`

```python
from abc import ABC, abstractmethod
from typing import Any

type ClassProvider = dict  # {"use_class": type, "on_close"?: callable}
type FactoryProvider = dict  # {"use_factory": callable, "inject"?: list, "on_close"?: callable}
type ValueProvider = dict  # {"use_value": Any, "on_close"?: callable}
type Provider = ClassProvider | FactoryProvider | ValueProvider

class ServiceContainer(ABC):
    @abstractmethod
    async def resolve[T](self, token: Any) -> T: ...
    @abstractmethod
    def register[T](self, token: Any, provider: Any) -> None: ...
    @abstractmethod
    def has(self, token: Any) -> bool: ...
    @abstractmethod
    async def close_all(self) -> None: ...
```

### `celerity/types/context.py`

```python
from dataclasses import dataclass
from typing import Any

@dataclass
class BaseHandlerContext:
    metadata: Any  # HandlerMetadataStore
    container: Any  # ServiceContainer
    logger: Any | None = None

@dataclass
class HttpHandlerContext(BaseHandlerContext):
    request: Any = None  # HttpRequest

@dataclass
class WebSocketHandlerContext(BaseHandlerContext):
    message: Any = None  # WebSocketMessage

@dataclass
class ConsumerHandlerContext(BaseHandlerContext):
    event: Any = None  # ConsumerEventInput

@dataclass
class ScheduleHandlerContext(BaseHandlerContext):
    event: Any = None  # ScheduleEventInput
```

### `celerity/common/path_utils.py`

```python
def join_handler_path(prefix: str, path: str) -> str:
    """Join a controller prefix and a method path, normalizing slashes.

    Examples:
        join_handler_path("/orders", "/{id}") -> "/orders/{id}"
        join_handler_path("/orders", "/") -> "/orders"
        join_handler_path("", "/{id}") -> "/{id}"
        join_handler_path("/", "/health") -> "/health"
    """
    prefix = prefix.rstrip("/") if prefix else ""
    path = path if path.startswith("/") else f"/{path}"
    if prefix and path == "/":
        return prefix
    return f"{prefix}{path}"
```

### `celerity/metadata/keys.py`

```python
"""Metadata key constants and get/set primitives.

Node SDK uses Symbol.for("celerity:xxx") with reflect-metadata.
Python uses string keys in a __celerity_metadata__ dict attribute.
"""

# Key constants
CONTROLLER = "celerity:controller"
HTTP_METHOD = "celerity:http-method"
ROUTE_PATH = "celerity:route-path"
PARAM = "celerity:param"
GUARD_PROTECTEDBY = "celerity:guard:protectedBy"
GUARD_CUSTOM = "celerity:guard:custom"
LAYER = "celerity:layer"
MODULE = "celerity:module"
INJECTABLE = "celerity:injectable"
PUBLIC = "celerity:public"
CUSTOM_METADATA = "celerity:custom-metadata"
WEBSOCKET_CONTROLLER = "celerity:websocket-controller"
WEBSOCKET_EVENT = "celerity:websocket-event"
CONSUMER = "celerity:consumer"
CONSUMER_HANDLER = "celerity:consumer-handler"
SCHEDULE_HANDLER = "celerity:schedule-handler"
INVOKE = "celerity:invoke"
INJECT = "celerity:inject"
USE_RESOURCE = "celerity:use-resource"

# Internal attribute name
_META_ATTR = "__celerity_metadata__"


def get_metadata(target: object, key: str, prop: str | None = None) -> object | None:
    """Read metadata from a target (class or method)."""
    meta = getattr(target, _META_ATTR, None)
    if meta is None:
        return None
    if prop is not None:
        method_meta = meta.get(f"method:{prop}", {})
        return method_meta.get(key)
    return meta.get(key)


def set_metadata(target: object, key: str, value: object, prop: str | None = None) -> None:
    """Store metadata on a target (class or method)."""
    if not hasattr(target, _META_ATTR):
        target.__celerity_metadata__ = {}  # type: ignore[attr-defined]
    meta = target.__celerity_metadata__  # type: ignore[attr-defined]
    if prop is not None:
        method_key = f"method:{prop}"
        if method_key not in meta:
            meta[method_key] = {}
        meta[method_key][key] = value
    else:
        meta[key] = value
```

### `celerity/metadata/store.py`

```python
from typing import Any


class HandlerMetadataStore:
    """Runtime metadata bag passed through the handler pipeline.

    Stores validated body/query/params and custom key-value metadata.
    Equivalent to Node SDK's HandlerMetadataStore.
    """

    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        self._data: dict[str, Any] = dict(initial) if initial else {}

    def get(self, key: str) -> Any:
        return self._data.get(key)

    def set(self, key: str, value: Any) -> None:
        self._data[key] = value

    def has(self, key: str) -> bool:
        return key in self._data
```

### `celerity/errors/http_exception.py`

```python
class HttpError(Exception):
    """Base HTTP error with status code."""

    def __init__(self, message: str, status_code: int, details: Any = None) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.details = details


class BadRequestError(HttpError):
    def __init__(self, message: str = "Bad Request", details: Any = None) -> None:
        super().__init__(message, 400, details)

class UnauthorizedError(HttpError):
    def __init__(self, message: str = "Unauthorized", details: Any = None) -> None:
        super().__init__(message, 401, details)

class ForbiddenError(HttpError):
    def __init__(self, message: str = "Forbidden", details: Any = None) -> None:
        super().__init__(message, 403, details)

class NotFoundError(HttpError):
    def __init__(self, message: str = "Not Found", details: Any = None) -> None:
        super().__init__(message, 404, details)

class MethodNotAllowedError(HttpError):
    def __init__(self, message: str = "Method Not Allowed", details: Any = None) -> None:
        super().__init__(message, 405, details)

class ConflictError(HttpError):
    def __init__(self, message: str = "Conflict", details: Any = None) -> None:
        super().__init__(message, 409, details)

class UnprocessableEntityError(HttpError):
    def __init__(self, message: str = "Unprocessable Entity", details: Any = None) -> None:
        super().__init__(message, 422, details)

class TooManyRequestsError(HttpError):
    def __init__(self, message: str = "Too Many Requests", details: Any = None) -> None:
        super().__init__(message, 429, details)

class InternalServerError(HttpError):
    def __init__(self, message: str = "Internal Server Error", details: Any = None) -> None:
        super().__init__(message, 500, details)

class HttpNotImplementedError(HttpError):
    def __init__(self, message: str = "Not Implemented", details: Any = None) -> None:
        super().__init__(message, 501, details)

class BadGatewayError(HttpError):
    def __init__(self, message: str = "Bad Gateway", details: Any = None) -> None:
        super().__init__(message, 502, details)

class ServiceUnavailableError(HttpError):
    def __init__(self, message: str = "Service Unavailable", details: Any = None) -> None:
        super().__init__(message, 503, details)

class GatewayTimeoutError(HttpError):
    def __init__(self, message: str = "Gateway Timeout", details: Any = None) -> None:
        super().__init__(message, 504, details)
```

## Design Decisions

### Dataclasses vs Pydantic models

**Decision:** Use `@dataclass` for all SDK-internal types. Use Pydantic only for user-facing validation (the `Schema` protocol).

**Rationale:** Dataclasses are zero-dependency, faster to construct, and sufficient for internal data carriers. Pydantic adds overhead and is better suited for user input validation (request body parsing). The `Schema` protocol ensures compatibility with Pydantic v2 models without requiring them.

### StrEnum for enumerations

**Decision:** Use `StrEnum` for all enums that need string serialization (`HandlerType`, `WebSocketEventType`, etc.).

**Rationale:** `StrEnum` (Python 3.11+) allows direct string comparison (`handler.type == "http"`) without `.value`, matching the Node SDK's string literal type pattern.

### ABC vs Protocol for interfaces

**Decision:** Use `ABC` for behavioral contracts where we own both sides of the interface (`CelerityLayer`, `ServiceContainer`, `WebSocketSender`, and all resource interfaces in later phases). Use `typing.Protocol` with `@runtime_checkable` only for structural contracts where external types should match without inheritance (`Schema`, for Pydantic v2 compatibility).

**Rationale:** ABCs make the contract explicit -- subclasses must inherit and implement every `@abstractmethod`, giving clear errors at instantiation time if a method is missing. This is the right fit for interfaces the SDK defines and SDK users implement (layers, containers, senders, resources). Protocol is reserved for cases where we need structural subtyping so that third-party types (e.g. Pydantic models) satisfy the contract without inheriting from an SDK base class.

### Metadata on object attributes vs external registry

**Decision:** Store metadata as `__celerity_metadata__` dict attributes directly on class/function objects.

**Rationale:** Python functions and classes are first-class objects with mutable attributes. This is simpler and more Pythonic than maintaining an external WeakMap-style registry (which the Node SDK must do via `reflect-metadata`). The scanner reads `getattr(target, '__celerity_metadata__', {})` to access metadata.

### Union type for ResolvedHandler

**Decision:** Use a type union (`ResolvedHttpHandler | ResolvedWebSocketHandler | ...`) rather than a single class with optional fields.

**Rationale:** Each handler type has different routing fields (path/method for HTTP, route for WebSocket, handler_tag for consumer/schedule, name for custom). A union with specialized dataclasses gives type safety and makes handler-type-specific logic clear.

## Implementation Notes

- `get_type_hints()` with `include_extras=True` is needed to preserve `Annotated` markers (used in Phase 2 for parameter injection)
- The `type` statement (Python 3.12+) is used for type aliases: `type InjectionToken = type | str | Any`
- `HandlerMetadataStore` is instantiated per-request in the pipeline, not globally
- `HttpResponse.body` is `str | None` (JSON-serialized); `binary_body` is for raw bytes. Only one should be set.
- `GuardResult` factory methods (`allow()`, `forbidden()`, `unauthorized()`) follow the Node SDK's static factory pattern

## Testing Strategy

### Test files

- `tests/test_types.py` -- construction, defaults, optional fields for all dataclasses
- `tests/test_metadata.py` -- `get_metadata`/`set_metadata` round-trips, method-level vs class-level
- `tests/test_path_utils.py` -- `join_handler_path` edge cases
- `tests/test_errors.py` -- `HttpError` subclass construction, status codes

### Test cases

**Types:**
- Construct `HttpRequest` with minimal args (method, path)
- Construct `HttpRequest` with all optional fields
- Verify `HandlerResponse` is an alias for `HttpResponse`
- Construct `EventResult(success=True)` and `EventResult(success=False, failures=[...])`
- Verify `HandlerType.HTTP == "http"` (StrEnum string equality)
- Verify `WebSocketEventType` members

**Metadata:**
- `set_metadata(cls, KEY, value)` then `get_metadata(cls, KEY)` returns same value
- `get_metadata(cls, KEY)` returns `None` for unset keys
- Method-level: `set_metadata(cls, KEY, value, prop="method_name")` stores under `method:method_name`
- Multiple keys on same target don't interfere
- Metadata on different targets is independent

**Guard result:**
- `GuardResult.allow(auth={"sub": "user1"})` -- `allowed=True`, `auth` set
- `GuardResult.forbidden("Admin required")` -- `allowed=False`, `status_code=403`
- `GuardResult.unauthorized()` -- `allowed=False`, `status_code=401`

**Path utils:**
- `join_handler_path("/orders", "/{id}")` -> `"/orders/{id}"`
- `join_handler_path("/orders", "/")` -> `"/orders"`
- `join_handler_path("", "/{id}")` -> `"/{id}"`
- `join_handler_path("/", "/health")` -> `"/health"`
- `join_handler_path("/api", "items")` -> `"/api/items"` (auto-prepend slash)

**HTTP errors:**
- `BadRequestError()` has `status_code == 400`
- `NotFoundError("Order not found")` has correct message
- `HttpError("Custom", 418)` works with arbitrary status code

## Acceptance Criteria

- [ ] All types importable: `from celerity.types.http import HttpRequest, HttpResponse`
- [ ] All types importable from submodule `__init__.py` re-exports
- [ ] `GuardResult.allow()`, `.forbidden()`, `.unauthorized()` factory methods work
- [ ] `set_metadata` / `get_metadata` round-trip correctly for class-level and method-level
- [ ] `HandlerMetadataStore` supports `get`, `set`, `has`
- [ ] `join_handler_path` handles all edge cases (trailing slashes, empty prefix, root path)
- [ ] All HTTP error subclasses have correct status codes
- [ ] All types pass `mypy --strict`
- [ ] `StrEnum` values compare equal to strings (`HandlerType.HTTP == "http"`)
- [ ] `Schema` protocol is `@runtime_checkable` and matches Pydantic v2 models
- [ ] `CelerityLayer`, `ServiceContainer`, and `WebSocketSender` are ABCs with `@abstractmethod` enforcement
