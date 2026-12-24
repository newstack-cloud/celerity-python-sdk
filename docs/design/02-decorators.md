# Phase 2: Decorator System

## Objective

Implement all decorators that store metadata on classes and methods, forming the developer-facing API of the Celerity Python SDK. After this phase, developers can write decorated handler classes that carry all the metadata needed for scanning, extraction, and pipeline execution.

## Dependencies

- Phase 1 (types, metadata, common) must be complete

## Node SDK Reference

- `celerity-node-sdk/packages/core/src/decorators/controller.ts`
- `celerity-node-sdk/packages/core/src/decorators/http.ts`
- `celerity-node-sdk/packages/core/src/decorators/params.ts` (Body, Query, Param, Headers, etc.)
- `celerity-node-sdk/packages/core/src/decorators/guard.ts`
- `celerity-node-sdk/packages/core/src/decorators/module.ts`
- `celerity-node-sdk/packages/core/src/decorators/injectable.ts`
- `celerity-node-sdk/packages/core/src/decorators/websocket.ts`
- `celerity-node-sdk/packages/core/src/decorators/consumer.ts`
- `celerity-node-sdk/packages/core/src/decorators/schedule.ts`
- `celerity-node-sdk/packages/core/src/decorators/invoke.ts`
- `celerity-node-sdk/packages/core/src/decorators/layer.ts`
- `celerity-node-sdk/packages/core/src/decorators/metadata.ts`
- `celerity-node-sdk/packages/core/src/decorators/resource.ts`

## Python Architecture

### Module Layout

```
src/celerity/decorators/
├── __init__.py              # Re-exports all public decorators
├── controller.py            # @controller
├── http.py                  # @get, @post, @put, @patch, @delete, @head, @options
├── params.py                # Body[T], Query[T], Param[T], Headers[T], Auth, Token, Req, etc.
├── guards.py                # @guard, @protected_by, @public
├── module.py                # @module
├── injectable.py            # @injectable, @inject, _InjectMarker
├── websocket.py             # @ws_controller, @on_connect, @on_message, @on_disconnect
├── websocket_params.py      # ConnectionId, MessageBody[T], MessageId, RequestContext, EventType
├── consumer.py              # @consumer, @message_handler
├── consumer_params.py       # Messages[T], ConsumerEvent, ConsumerVendor, ConsumerTraceContext
├── schedule.py              # @schedule_handler
├── schedule_params.py       # ScheduleInput, ScheduleId, ScheduleExpression, ScheduleEventInput
├── invoke.py                # @invoke
├── invoke_params.py         # Payload[T], InvokeContext
├── layer.py                 # @use_layer
├── metadata.py              # @set_metadata, @action
└── resource.py              # @use_resource
```

## API Surface

### Class Decorators

#### `@controller(prefix?: str)`

```python
# celerity/decorators/controller.py
def controller(prefix: str | None = None):
    """Marks a class as a controller with optional route prefix.
    Also sets INJECTABLE metadata."""
    def decorator(cls: type) -> type:
        meta = {}
        if prefix is not None:
            meta["prefix"] = prefix
        set_metadata(cls, CONTROLLER, meta)
        set_metadata(cls, INJECTABLE, True)
        return cls
    return decorator
```

#### `@ws_controller()`

```python
# celerity/decorators/websocket.py
def ws_controller():
    """Marks a class as a WebSocket handler controller."""
    def decorator(cls: type) -> type:
        set_metadata(cls, WEBSOCKET_CONTROLLER, True)
        set_metadata(cls, INJECTABLE, True)
        return cls
    return decorator
```

#### `@consumer(source: str)`

```python
# celerity/decorators/consumer.py
def consumer(source: str):
    """Marks a class as a consumer handler for a message source."""
    def decorator(cls: type) -> type:
        set_metadata(cls, CONSUMER, {"source": source})
        set_metadata(cls, INJECTABLE, True)
        return cls
    return decorator
```

#### `@guard(name: str)`

```python
# celerity/decorators/guards.py
def guard(name: str):
    """Marks a class as a custom auth guard."""
    def decorator(cls: type) -> type:
        set_metadata(cls, GUARD_CUSTOM, name)
        if not get_metadata(cls, INJECTABLE):
            set_metadata(cls, INJECTABLE, True)
        return cls
    return decorator
```

#### `@module(...)`

```python
# celerity/decorators/module.py
def module(
    controllers: list[type] | None = None,
    function_handlers: list | None = None,
    guards: list | None = None,
    providers: list | None = None,
    imports: list[type] | None = None,
    exports: list | None = None,
    layers: list | None = None,
):
    """Declares a module -- the organizational unit for grouping
    controllers, providers, and sub-modules.

    Layers declared at module scope are applied to all handlers in the
    module, running after system layers but before controller/method layers.
    Each layer's supports() method is called to filter by handler type."""
    def decorator(cls: type) -> type:
        metadata = ModuleMetadata(
            controllers=controllers,
            function_handlers=function_handlers,
            guards=guards,
            providers=providers,
            imports=imports,
            exports=exports,
            layers=layers,
        )
        set_metadata(cls, MODULE, metadata)
        return cls
    return decorator
```

#### `@injectable()`

```python
# celerity/decorators/injectable.py
def injectable():
    """Marks a class as injectable into the DI container."""
    def decorator(cls: type) -> type:
        set_metadata(cls, INJECTABLE, True)
        return cls
    return decorator
```

#### `@inject(token)` (dual-mode)

```python
# celerity/decorators/injectable.py
def inject(token):
    """Overrides the DI token for constructor parameters.

    Mode 1 -- Class decorator with index map:
        @injectable()
        @inject({0: DB_TOKEN, 2: CACHE_TOKEN})
        class OrderService:
            def __init__(self, db, logger, cache): ...

    Mode 2 -- Annotated marker for per-parameter override:
        class OrderService:
            def __init__(self, db: Annotated[DatabaseClient, inject(DB_TOKEN)]): ...
    """
    if isinstance(token, dict):
        def decorator(cls: type) -> type:
            existing = get_metadata(cls, INJECT) or {}
            existing.update(token)
            set_metadata(cls, INJECT, existing)
            return cls
        return decorator
    else:
        return _InjectMarker(token)


class _InjectMarker:
    """Marker used with typing.Annotated for per-parameter injection."""
    def __init__(self, token):
        self.token = token
```

### HTTP Method Decorators

```python
# celerity/decorators/http.py
def _create_method_decorator(method: str, path: str = "/"):
    """Factory for HTTP method decorators.
    Stores metadata on the function object."""
    def decorator(fn):
        if not hasattr(fn, "__celerity_metadata__"):
            fn.__celerity_metadata__ = {}
        fn.__celerity_metadata__[HTTP_METHOD] = method
        fn.__celerity_metadata__[ROUTE_PATH] = path
        return fn
    return decorator

def get(path: str = "/"):     return _create_method_decorator("GET", path)
def post(path: str = "/"):    return _create_method_decorator("POST", path)
def put(path: str = "/"):     return _create_method_decorator("PUT", path)
def patch(path: str = "/"):   return _create_method_decorator("PATCH", path)
def delete(path: str = "/"):  return _create_method_decorator("DELETE", path)
def head(path: str = "/"):    return _create_method_decorator("HEAD", path)
def options(path: str = "/"): return _create_method_decorator("OPTIONS", path)
```

### Guard Method Decorators

```python
# celerity/decorators/guards.py
def protected_by(name: str):
    """Declares a handler is protected by a named guard.
    Multiple @protected_by stack in declaration order.
    Works at class level or method level."""
    def decorator(target):
        if isinstance(target, type):
            existing = get_metadata(target, GUARD_PROTECTEDBY) or []
            set_metadata(target, GUARD_PROTECTEDBY, [name, *existing])
        else:
            if not hasattr(target, "__celerity_metadata__"):
                target.__celerity_metadata__ = {}
            existing = target.__celerity_metadata__.get(GUARD_PROTECTEDBY, [])
            target.__celerity_metadata__[GUARD_PROTECTEDBY] = [name, *existing]
        return target
    return decorator

def public():
    """Marks a method as public, opting out of the default guard."""
    def decorator(fn):
        if not hasattr(fn, "__celerity_metadata__"):
            fn.__celerity_metadata__ = {}
        fn.__celerity_metadata__[PUBLIC] = True
        return fn
    return decorator
```

### WebSocket Method Decorators

```python
# celerity/decorators/websocket.py
def on_connect():
    def decorator(fn):
        if not hasattr(fn, "__celerity_metadata__"):
            fn.__celerity_metadata__ = {}
        fn.__celerity_metadata__[WEBSOCKET_EVENT] = {
            "route": "$connect", "event_type": "connect",
        }
        return fn
    return decorator

def on_message(route: str):
    def decorator(fn):
        if not hasattr(fn, "__celerity_metadata__"):
            fn.__celerity_metadata__ = {}
        fn.__celerity_metadata__[WEBSOCKET_EVENT] = {
            "route": route, "event_type": "message",
        }
        return fn
    return decorator

def on_disconnect():
    def decorator(fn):
        if not hasattr(fn, "__celerity_metadata__"):
            fn.__celerity_metadata__ = {}
        fn.__celerity_metadata__[WEBSOCKET_EVENT] = {
            "route": "$disconnect", "event_type": "disconnect",
        }
        return fn
    return decorator
```

### Consumer Method Decorators

```python
# celerity/decorators/consumer.py
def message_handler(route: str | None = None):
    """Marks a method as the message processing handler."""
    def decorator(fn):
        if not hasattr(fn, "__celerity_metadata__"):
            fn.__celerity_metadata__ = {}
        meta = {}
        if route is not None:
            meta["route"] = route
        fn.__celerity_metadata__[CONSUMER_HANDLER] = meta
        return fn
    return decorator
```

### Schedule Method Decorator

```python
# celerity/decorators/schedule.py
def schedule_handler(schedule_id: str, schedule: str | None = None):
    """Marks a method as a schedule handler.
    Cross-cutting: works on any controller type."""
    def decorator(fn):
        if not hasattr(fn, "__celerity_metadata__"):
            fn.__celerity_metadata__ = {}
        meta = {"schedule_id": schedule_id}
        if schedule is not None:
            meta["schedule"] = schedule
        fn.__celerity_metadata__[SCHEDULE_HANDLER] = meta
        return fn
    return decorator
```

### Invoke (Custom Handler) Decorator

```python
# celerity/decorators/invoke.py
def invoke(name: str):
    """Marks a method as programmatically invocable."""
    def decorator(fn):
        if not hasattr(fn, "__celerity_metadata__"):
            fn.__celerity_metadata__ = {}
        fn.__celerity_metadata__[INVOKE] = {"name": name}
        return fn
    return decorator
```

### Layer Decorator

```python
# celerity/decorators/layer.py
def use_layer(*layers):
    """Applies middleware layers to a controller class or handler method."""
    def decorator(target):
        if isinstance(target, type):
            existing = get_metadata(target, LAYER) or []
            set_metadata(target, LAYER, [*existing, *layers])
        else:
            if not hasattr(target, "__celerity_metadata__"):
                target.__celerity_metadata__ = {}
            existing = target.__celerity_metadata__.get(LAYER, [])
            target.__celerity_metadata__[LAYER] = [*existing, *layers]
        return target
    return decorator
```

### Metadata Decorators

```python
# celerity/decorators/metadata.py
def set_handler_metadata(key: str, value: Any):
    """Attach custom metadata to a class or method.

    Named set_handler_metadata to avoid collision with the internal
    metadata.keys.set_metadata function. Node SDK equivalent: @SetMetadata.
    """
    def decorator(target):
        if isinstance(target, type):
            existing = get_metadata(target, CUSTOM_METADATA) or {}
            set_metadata(target, CUSTOM_METADATA, {**existing, key: value})
        else:
            if not hasattr(target, "__celerity_metadata__"):
                target.__celerity_metadata__ = {}
            existing = target.__celerity_metadata__.get(CUSTOM_METADATA, {})
            target.__celerity_metadata__[CUSTOM_METADATA] = {**existing, key: value}
        return target
    return decorator

def action(value: Any):
    """Shorthand for @set_handler_metadata("action", value)."""
    return set_handler_metadata("action", value)
```

### Resource Decorator

```python
# celerity/decorators/resource.py
def use_resource(*resource_names: str):
    """Declare that a handler uses infrastructure resources."""
    def decorator(target):
        if isinstance(target, type):
            existing = get_metadata(target, USE_RESOURCE) or []
            set_metadata(target, USE_RESOURCE, [*existing, *resource_names])
        else:
            if not hasattr(target, "__celerity_metadata__"):
                target.__celerity_metadata__ = {}
            existing = target.__celerity_metadata__.get(USE_RESOURCE, [])
            target.__celerity_metadata__[USE_RESOURCE] = [*existing, *resource_names]
        return target
    return decorator
```

### Parameter Injection Types

Python doesn't have native parameter decorators. Instead, use typed annotations with sentinel markers (similar to FastAPI). Parameter types remain PascalCase since they are classes used as type annotations, following PEP 8.

```python
# celerity/decorators/params.py
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

T = TypeVar("T")

@dataclass(frozen=True)
class ParamMeta:
    """Metadata for a parameter injection."""
    type: str       # "body", "query", "param", "headers", "auth", etc.
    key: str | None = None
    schema: Any | None = None

class _AnnotatedParam(Generic[T]):
    """Base for annotated parameter types.
    Usage: def handler(self, order_id: Param[str], body: Body[CreateOrderInput])"""
    __celerity_param__: ParamMeta

    def __class_getitem__(cls, item):
        return type(
            f"{cls.__name__}[{item.__name__ if isinstance(item, type) else item}]",
            (),
            {"__celerity_param__": cls._meta, "__origin__": cls, "__args__": (item,)},
        )

# HTTP parameter types
class Body(_AnnotatedParam[T]):
    _meta = ParamMeta(type="body")

class Query(_AnnotatedParam[T]):
    _meta = ParamMeta(type="query")

class Param(_AnnotatedParam[T]):
    _meta = ParamMeta(type="param")

class Headers(_AnnotatedParam[T]):
    _meta = ParamMeta(type="headers")

class Cookies(_AnnotatedParam[T]):
    _meta = ParamMeta(type="cookies")

# Non-generic parameter types (no inner type needed)
class Auth:
    __celerity_param__ = ParamMeta(type="auth")

class Token:
    __celerity_param__ = ParamMeta(type="token")

class Req:
    __celerity_param__ = ParamMeta(type="request")

class RequestId:
    __celerity_param__ = ParamMeta(type="requestId")
```

#### WebSocket Parameter Types

```python
# celerity/decorators/websocket_params.py
class ConnectionId:
    __celerity_param__ = ParamMeta(type="connectionId")

class MessageBody(_AnnotatedParam[T]):
    _meta = ParamMeta(type="messageBody")

class MessageId:
    __celerity_param__ = ParamMeta(type="messageId")

class RequestContext:
    __celerity_param__ = ParamMeta(type="requestContext")

class EventType:
    __celerity_param__ = ParamMeta(type="eventType")
```

#### Consumer Parameter Types

```python
# celerity/decorators/consumer_params.py
class Messages(_AnnotatedParam[T]):
    _meta = ParamMeta(type="messages")

class ConsumerEvent:
    __celerity_param__ = ParamMeta(type="consumerEvent")

class ConsumerVendor:
    __celerity_param__ = ParamMeta(type="consumerVendor")

class ConsumerTraceContext:
    __celerity_param__ = ParamMeta(type="consumerTraceContext")
```

#### Schedule Parameter Types

```python
# celerity/decorators/schedule_params.py
class ScheduleInput(_AnnotatedParam[T]):
    _meta = ParamMeta(type="scheduleInput")

class ScheduleId:
    __celerity_param__ = ParamMeta(type="scheduleId")

class ScheduleExpression:
    __celerity_param__ = ParamMeta(type="scheduleExpression")

class ScheduleEventInputParam:
    __celerity_param__ = ParamMeta(type="scheduleEventInput")
```

#### Invoke Parameter Types

```python
# celerity/decorators/invoke_params.py
class Payload(_AnnotatedParam[T]):
    _meta = ParamMeta(type="payload")

class InvokeContext:
    __celerity_param__ = ParamMeta(type="invokeContext")
```

### Public Re-exports (`celerity/decorators/__init__.py`)

```python
# Decorator functions (snake_case per PEP 8)
from celerity.decorators.controller import controller
from celerity.decorators.websocket import ws_controller, on_connect, on_message, on_disconnect
from celerity.decorators.consumer import consumer, message_handler
from celerity.decorators.guards import guard, protected_by, public
from celerity.decorators.module import module
from celerity.decorators.injectable import injectable, inject
from celerity.decorators.http import get, post, put, patch, delete, head, options
from celerity.decorators.schedule import schedule_handler
from celerity.decorators.invoke import invoke
from celerity.decorators.layer import use_layer
from celerity.decorators.metadata import set_handler_metadata, action
from celerity.decorators.resource import use_resource

# Parameter types (PascalCase per PEP 8 -- these are classes used as type annotations)
from celerity.decorators.params import Body, Query, Param, Headers, Cookies, Auth, Token, Req, RequestId
from celerity.decorators.websocket_params import ConnectionId, MessageBody, MessageId, RequestContext, EventType
from celerity.decorators.consumer_params import Messages, ConsumerEvent, ConsumerVendor, ConsumerTraceContext
from celerity.decorators.schedule_params import ScheduleInput, ScheduleId, ScheduleExpression
from celerity.decorators.invoke_params import Payload, InvokeContext
```

### Top-level Re-exports (`celerity/__init__.py`)

After Phase 2, add to `celerity/__init__.py`:

```python
# Decorators (snake_case)
from celerity.decorators import (
    controller, ws_controller, consumer, guard, module, injectable, inject,
    get, post, put, patch, delete, head, options,
    on_connect, on_message, on_disconnect, message_handler, schedule_handler, invoke,
    protected_by, public, use_layer, set_handler_metadata, action, use_resource,
)

# Parameter types (PascalCase -- these are classes)
from celerity.decorators import (
    Body, Query, Param, Headers, Cookies, Auth, Token, Req, RequestId,
    ConnectionId, MessageBody, MessageId, Messages, Payload,
    ScheduleInput, ScheduleId, ScheduleExpression, InvokeContext,
)
```

## Design Decisions

### Function-attribute metadata vs class-level method-keyed metadata

**Decision:** Store method-level metadata directly on the function object (`fn.__celerity_metadata__`).

**Rationale:** Python functions are first-class objects with mutable attributes. Storing metadata directly on the function is simpler than the Node SDK's pattern of using `Reflect.defineMetadata(key, value, prototype, propertyKey)`. The scanner reads `getattr(method_fn, '__celerity_metadata__', {})` to access method-level metadata. This avoids needing to pass the class reference through method decorators.

### Sentinel types for parameter injection vs Annotated

**Decision:** Support both sentinel types (`Body[T]`, `Param[str]`) and `Annotated` markers for parameter injection.

**Rationale:** Sentinel types (`order_id: Param[str]`) are more concise and readable for common cases. `Annotated` (`order_id: Annotated[str, Param()]`) is more flexible and follows typing conventions. Supporting both gives developers choice. The scanner checks for `__celerity_param__` attribute on the resolved type hint.

### snake_case decorator names, PascalCase parameter types

**Decision:** Use snake_case for all decorator functions (`@controller`, `@get`, `@module`) and PascalCase for parameter injection types (`Body[T]`, `Param[str]`, `Auth`).

**Rationale:** PEP 8 is clear: functions use snake_case, classes use PascalCase. Decorators in the Python ecosystem are overwhelmingly snake_case (`@dataclass`, `@staticmethod`, `@app.route`, `@pytest.fixture`). Parameter types are classes used as type annotations, so PascalCase is correct. The cross-language parity doc explicitly states "idiomatic over uniform" -- each SDK should prioritize native conventions.

### `@protected_by` stacking order

**Decision:** Multiple `@protected_by` decorators stack in declaration order (topmost decorator runs first).

**Rationale:** Python decorators are applied bottom-up (`@A @B` means `A(B(cls))`), so we prepend each new guard name to preserve declaration order. `@protected_by("admin") @protected_by("rate_limit")` results in `["admin", "rate_limit"]`.

### `set_handler_metadata` naming

**Decision:** Name the custom metadata decorator `set_handler_metadata` rather than `metadata`.

**Rationale:** `metadata` would collide with the `celerity.metadata` submodule when both are re-exported from `celerity/__init__.py`. The Node SDK calls this `@SetMetadata`, so `set_handler_metadata` is the natural snake_case equivalent with enough specificity to avoid ambiguity.

## Implementation Notes

- Method decorators do NOT use `functools.wraps` because they don't replace the function -- they only add attributes. The original function object is returned unchanged.
- `_AnnotatedParam.__class_getitem__` creates a new type dynamically with the `__celerity_param__` attribute. This is a runtime construct -- mypy/pyright see it as a generic alias.
- `@module` stores a `ModuleMetadata` dataclass (from Phase 1), not a plain dict.
- `@inject` has dual behavior: dict argument = class decorator, non-dict = returns `_InjectMarker` for use with `Annotated`.
- All method decorators check `if not hasattr(fn, "__celerity_metadata__")` before creating the dict to avoid overwriting metadata from other decorators.

## Testing Strategy

### Test file

`tests/test_decorators.py`

### Test cases

**controller:**
- `@controller("/orders")` sets `CONTROLLER` metadata with `{"prefix": "/orders"}`
- `@controller()` sets `CONTROLLER` metadata with `{}`
- `@controller("/orders")` also sets `INJECTABLE` to `True`

**HTTP methods:**
- `@get("/{id}")` sets `HTTP_METHOD = "GET"` and `ROUTE_PATH = "/{id}"` on function
- `@post()` defaults path to `"/"`
- Each of `get, post, put, patch, delete, head, options` sets correct method string

**Guards:**
- `@guard("admin")` sets `GUARD_CUSTOM` metadata
- `@protected_by("admin")` on a class appends to `GUARD_PROTECTEDBY` list
- `@protected_by("admin") @protected_by("rate_limit")` stacks correctly as `["admin", "rate_limit"]`
- `@public()` sets `PUBLIC = True` on method

**module:**
- `@module(controllers=[Ctrl], providers=[Svc])` stores `ModuleMetadata` on class
- `@module()` with no args stores empty `ModuleMetadata`
- `@module(layers=[LoggingLayer, MetricsLayer])` stores layers in `ModuleMetadata`

**injectable/inject:**
- `@injectable()` sets `INJECTABLE = True`
- `@inject({0: "DB"})` class decorator sets `INJECT` override map
- `_InjectMarker("DB").token == "DB"`

**WebSocket:**
- `@ws_controller()` sets `WEBSOCKET_CONTROLLER` and `INJECTABLE`
- `@on_connect()` sets correct event metadata
- `@on_message("chat")` sets `route: "chat"`, `event_type: "message"`
- `@on_disconnect()` sets correct event metadata

**Consumer:**
- `@consumer("orders-queue")` sets `CONSUMER` metadata with `source`
- `@message_handler()` sets `CONSUMER_HANDLER` metadata
- `@message_handler(route="priority")` includes route

**Schedule:**
- `@schedule_handler("cleanup", schedule="rate(1 day)")` stores both fields

**invoke:**
- `@invoke("processOrder")` sets `INVOKE` metadata with name

**Layer:**
- `@use_layer(LoggingLayer)` on class sets `LAYER` list
- `@use_layer(A, B)` stores `[A, B]`
- Multiple `@use_layer` on same target appends

**Parameter types:**
- `Body[CreateOrderInput]` has `__celerity_param__` with `type="body"`
- `Param[str]` has `__celerity_param__` with `type="param"`
- `Auth` (non-generic) has `__celerity_param__` with `type="auth"`
- `ConnectionId` has `__celerity_param__` with `type="connectionId"`
- `Messages[OrderMessage]` has `__celerity_param__` with `type="messages"`

**Metadata:**
- `@set_handler_metadata("version", "v2")` on class stores in `CUSTOM_METADATA`
- `@action("create_order")` stores `{"action": "create_order"}`

**Resource:**
- `@use_resource("orders-db", "orders-cache")` stores both resource names

**Decorator composition:**
- A method with `@get("/") @protected_by("admin") @use_layer(LoggingLayer)` has all three metadata entries
- Decorators preserve `__name__`, `__doc__`, `__module__` of original function

## Acceptance Criteria

- [ ] All class decorators set correct metadata on the class
- [ ] All method decorators set correct metadata on the function object
- [ ] `@protected_by` stacking works correctly (declaration order)
- [ ] Parameter sentinel types have `__celerity_param__` attribute
- [ ] Generic parameter types (`Body[T]`, `Param[T]`) carry type arg in `__args__`
- [ ] `@inject` works in both class-decorator and `Annotated` modes
- [ ] Decorators preserve function identity (`__name__`, `__doc__`, `__module__`)
- [ ] Multiple decorator composition on same target works correctly
- [ ] All decorators pass mypy/pyright type checking
- [ ] All decorators importable from `celerity.decorators` and `celerity`
