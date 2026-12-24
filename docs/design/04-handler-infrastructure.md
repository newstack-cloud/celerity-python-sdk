# Phase 4: Handler Infrastructure -- Registry, Scanners, Layers, Pipelines, and Bootstrap

## Objective

Build the runtime handler execution engine: the registry that stores resolved handlers, the scanners that discover them from the module graph, the layer pipeline that wraps execution, the per-type handler pipelines, the function handler factories, and the bootstrap orchestrator that ties it all together. This is the largest and most critical phase.

## Dependencies

- Phase 1 (types, metadata, common)
- Phase 2 (decorators)
- Phase 3 (DI container, module graph)

## Node SDK Reference

- `celerity-node-sdk/packages/core/src/handlers/registry.ts` -- HandlerRegistry
- `celerity-node-sdk/packages/core/src/handlers/scanners/` -- all scanner files
- `celerity-node-sdk/packages/core/src/handlers/pipeline.ts` -- HTTP pipeline
- `celerity-node-sdk/packages/core/src/handlers/websocket-pipeline.ts`
- `celerity-node-sdk/packages/core/src/handlers/consumer-pipeline.ts`
- `celerity-node-sdk/packages/core/src/handlers/schedule-pipeline.ts`
- `celerity-node-sdk/packages/core/src/handlers/custom-pipeline.ts`
- `celerity-node-sdk/packages/core/src/handlers/guard-pipeline.ts`
- `celerity-node-sdk/packages/core/src/layers/pipeline.ts` -- Layer pipeline
- `celerity-node-sdk/packages/core/src/layers/validate.ts`
- `celerity-node-sdk/packages/core/src/layers/system.ts`
- `celerity-node-sdk/packages/core/src/functions/` -- function handler factories
- `celerity-node-sdk/packages/core/src/bootstrap/bootstrap.ts`

## Python Architecture

### Module Layout

```
src/celerity/
├── handlers/
│   ├── __init__.py
│   ├── registry.py              # HandlerRegistry
│   ├── pipeline.py              # execute_handler_pipeline (HTTP)
│   ├── websocket_pipeline.py    # execute_websocket_pipeline
│   ├── consumer_pipeline.py     # execute_consumer_pipeline
│   ├── schedule_pipeline.py     # execute_schedule_pipeline
│   ├── custom_pipeline.py       # execute_custom_pipeline
│   ├── guard_pipeline.py        # execute_guard_chain
│   ├── param_extractor.py       # extract_param_metadata, extract_params_from_request
│   ├── module_resolver.py       # resolve_handler_by_module_ref
│   └── scanners/
│       ├── __init__.py
│       ├── http.py              # scan_http_handlers, scan_http_guards
│       ├── websocket.py         # scan_websocket_handlers
│       ├── consumer.py          # scan_consumer_handlers
│       ├── schedule.py          # scan_schedule_handlers
│       └── custom.py            # scan_custom_handlers
├── layers/
│   ├── __init__.py
│   ├── pipeline.py              # run_layer_pipeline
│   ├── validate.py              # validate() layer factory
│   ├── system.py                # create_default_system_layers
│   └── dispose.py               # dispose_layers
├── functions/
│   ├── __init__.py
│   ├── context.py               # build_http_request, build_http_context
│   ├── create_handler.py        # create_http_handler, httpGet, httpPost, etc.
│   ├── create_guard.py          # create_guard
│   ├── create_websocket_handler.py
│   ├── create_consumer_handler.py
│   ├── create_schedule_handler.py
│   └── create_custom_handler.py
└── bootstrap/
    └── bootstrap.py             # bootstrap() entry point
```

## API Surface

### Handler Registry

```python
# celerity/handlers/registry.py
class HandlerRegistry:
    """Stores resolved handlers indexed by type and routing key."""

    def register(self, handler: ResolvedHandler) -> None:
        """Register a resolved handler."""

    def get_handler(self, handler_type: str, routing_key: str) -> ResolvedHandler | None:
        """Look up a handler by type and routing key.
        HTTP: routing_key = "GET /orders/{id}" (with path-pattern matching)
        Consumer: routing_key = handler_tag
        Schedule: routing_key = handler_tag
        WebSocket: routing_key = route
        Custom: routing_key = name
        """

    def get_handler_by_id(self, handler_type: str, handler_id: str) -> ResolvedHandler | None:
        """Look up a handler by its unique ID."""

    def get_handlers_by_type(self, handler_type: str) -> list[ResolvedHandler]:
        """Get all handlers of a specific type."""

    def get_all_handlers(self) -> list[ResolvedHandler]:
        """Get all registered handlers."""

    def register_guard(self, guard: ResolvedGuard) -> None:
        """Register a resolved guard."""

    def get_guard(self, name: str) -> ResolvedGuard | None:
        """Look up a guard by name."""

    def get_all_guards(self) -> list[ResolvedGuard]:
        """Get all registered guards."""
```

**HTTP path-pattern matching:** The registry must support parameterized paths. `GET /orders/{id}` should match a request to `GET /orders/123`, extracting `{"id": "123"}` as path parameters. Implementation approach: convert `{param}` patterns to regex at registration time.

### Handler Scanners

Each scanner walks the module graph, reads decorator metadata, extracts parameter metadata, and registers handlers.

```python
# celerity/handlers/scanners/http.py
async def scan_http_handlers(
    graph: ModuleGraph, container: Container, registry: HandlerRegistry
) -> None:
    """Scan all controllers in the module graph for HTTP handlers.

    For each @controller class:
    1. Resolve instance from DI container
    2. Iterate methods, check for HTTP_METHOD metadata
    3. Build full path from controller prefix + method path
    4. Extract param metadata from type hints
    5. Collect @protected_by, @use_layer, @set_handler_metadata decorators
    6. Register ResolvedHttpHandler in registry
    """

async def scan_http_guards(
    graph: ModuleGraph, container: Container, registry: HandlerRegistry
) -> None:
    """Scan all guards in the module graph.

    For each @guard class:
    1. Resolve instance from DI container
    2. Find the validate() method
    3. Register ResolvedGuard in registry
    """

# celerity/handlers/scanners/websocket.py
async def scan_websocket_handlers(
    graph: ModuleGraph, container: Container, registry: HandlerRegistry
) -> None:
    """Scan @ws_controller classes for @on_connect/@on_message/@on_disconnect handlers."""

# celerity/handlers/scanners/consumer.py
async def scan_consumer_handlers(
    graph: ModuleGraph, container: Container, registry: HandlerRegistry
) -> None:
    """Scan @consumer classes for @message_handler methods."""

# celerity/handlers/scanners/schedule.py
async def scan_schedule_handlers(
    graph: ModuleGraph, container: Container, registry: HandlerRegistry
) -> None:
    """Scan all controller classes for @schedule_handler methods (cross-cutting)."""

# celerity/handlers/scanners/custom.py
async def scan_custom_handlers(
    graph: ModuleGraph, container: Container, registry: HandlerRegistry
) -> None:
    """Scan all controller classes for @invoke methods."""
```

### Parameter Extraction

```python
# celerity/handlers/param_extractor.py
import inspect
from typing import get_type_hints

def extract_param_metadata(method) -> list[ParamMetadata]:
    """Extract parameter injection metadata from method type hints.

    Inspects each parameter's type hint for __celerity_param__ attribute.
    Returns list of ParamMetadata for the scanner to store on the handler.
    """
    hints = get_type_hints(method, include_extras=True)
    sig = inspect.signature(method)
    params = list(sig.parameters.values())
    result = []

    for i, param in enumerate(params):
        if param.name == "self":
            continue
        hint = hints.get(param.name)
        if hint and hasattr(hint, "__celerity_param__"):
            meta = hint.__celerity_param__
            result.append(ParamMetadata(
                index=i, type=meta.type, key=meta.key, schema=meta.schema,
            ))
    return result


async def extract_params_from_request(
    handler: ResolvedHandlerBase,
    context: BaseHandlerContext,
) -> list[Any]:
    """At invocation time, extract actual parameter values from the request context.

    Maps ParamMetadata entries to concrete values:
    - "body" -> context.request.text_body (parsed if schema present)
    - "query" -> context.request.query (or specific key)
    - "param" -> context.request.path_params (or specific key)
    - "headers" -> context.request.headers (or specific key)
    - "auth" -> context.request.auth
    - "token" -> extract bearer token from headers
    - "request" -> context.request
    - "requestId" -> context.request.request_id
    - "cookies" -> context.request.cookies (or specific key)
    """
```

### Layer Pipeline

```python
# celerity/layers/pipeline.py
async def run_layer_pipeline(
    layers: list[Any],  # CelerityLayer instances or classes
    context: BaseHandlerContext,
    handler: Any,  # async callable
    handler_type: str | None = None,
) -> Any:
    """Compose layers into a nested async call chain.

    Each layer receives (context, next_handler) and must call
    await next_handler(context) to continue the chain.

    Layers with supports(handler_type) returning False are skipped.
    """
    # Resolve class-based layers from container
    # Filter by supports()
    # Build nested chain: layer_n(ctx, layer_n-1(ctx, ... handler(ctx)))
    # Execute outermost layer


# celerity/layers/validate.py
def validate(schemas: dict) -> CelerityLayer:
    """Create a validation layer that validates request parts against schemas.

    schemas: {
        "body": Schema,
        "params": Schema,
        "query": Schema,
        "headers": Schema,
        "ws_message_body": Schema,
        "consumer_message": Schema,
        "schedule_input": Schema,
        "custom_payload": Schema,
    }
    """


# celerity/layers/system.py
async def create_default_system_layers() -> list[Any]:
    """Create the default system layers (error handling, tracing context propagation)."""


# celerity/layers/dispose.py
async def dispose_layers(layers: list[Any]) -> None:
    """Call dispose() on all layers that support it."""
```

### Handler Pipelines

```python
# celerity/handlers/pipeline.py
async def execute_handler_pipeline(
    handler: ResolvedHttpHandler,
    request: HttpRequest,
    options: dict,  # container, system_layers, module_layers, app_layers
) -> HttpResponse:
    """Execute the HTTP handler pipeline.

    1. Build HttpHandlerContext (request + metadata store + container)
    2. Compose layers in order:
       - system_layers (telemetry, config, resources -- auto-loaded)
       - module_layers (from @module(layers=[...]) -- applied to all handlers in module)
       - controller_layers (from @use_layer on the class)
       - method_layers (from @use_layer on the method)
    3. Run layer pipeline (each layer's supports() filters by handler type)
    4. Innermost: execute guard chain -> extract params -> invoke handler
    5. Normalize response to HttpResponse
    6. Catch HttpError -> HTTP error response
    7. Catch unhandled Exception -> 500 response
    """


# celerity/handlers/guard_pipeline.py
async def execute_guard_chain(
    handler: ResolvedHttpHandler,
    request: HttpRequest,
    registry: HandlerRegistry,
    container: Container,
) -> dict | None:
    """Execute the guard chain for an HTTP handler.

    If handler.is_public: skip all guards
    Otherwise: run each guard in handler.protected_by order
    Each guard receives GuardInput and returns GuardResult
    On deny: raise appropriate HttpError (401 or 403)
    On allow: accumulate auth objects
    Returns accumulated auth dict or None if no guards
    """


# celerity/handlers/websocket_pipeline.py
async def execute_websocket_pipeline(
    handler: ResolvedWebSocketHandler,
    message: WebSocketMessage,
    options: dict,
) -> None:
    """Execute WebSocket handler pipeline. Similar to HTTP but no response."""


# celerity/handlers/consumer_pipeline.py
async def execute_consumer_pipeline(
    handler: ResolvedConsumerHandler,
    event: ConsumerEventInput,
    options: dict,
) -> EventResult:
    """Execute consumer handler pipeline. Returns EventResult with success/failures."""


# celerity/handlers/schedule_pipeline.py
async def execute_schedule_pipeline(
    handler: ResolvedScheduleHandler,
    event: ScheduleEventInput,
    options: dict,
) -> EventResult:
    """Execute schedule handler pipeline."""


# celerity/handlers/custom_pipeline.py
async def execute_custom_pipeline(
    handler: ResolvedCustomHandler,
    payload: Any,
    options: dict,
) -> Any:
    """Execute custom/invoke handler pipeline. Returns arbitrary JSON-serializable result."""
```

### Function Handler Factories

```python
# celerity/functions/create_handler.py
def create_http_handler(config: dict, handler: Any) -> FunctionHandlerDefinition:
    """Create a function-based HTTP handler.

    config: {path, method, schema: {body, query, params, headers},
             layers, inject, metadata}
    handler: async (request, context, *deps) -> HttpResponse
    """

def http_get(path: str, handler: Any) -> FunctionHandlerDefinition: ...
def http_get(path: str, options: dict, handler: Any) -> FunctionHandlerDefinition: ...
def http_post(path: str, handler: Any) -> FunctionHandlerDefinition: ...
def http_put(path: str, handler: Any) -> FunctionHandlerDefinition: ...
def http_patch(path: str, handler: Any) -> FunctionHandlerDefinition: ...
def http_delete(path: str, handler: Any) -> FunctionHandlerDefinition: ...


# celerity/functions/create_guard.py
def create_guard(config: dict, handler: Any) -> GuardDefinition:
    """Create a function-based guard.

    config: {name, inject, metadata}
    handler: async (guard_request, guard_context, *deps) -> GuardResult
    """


# celerity/functions/create_websocket_handler.py
def create_websocket_handler(config: dict, handler: Any) -> FunctionHandlerDefinition: ...

# celerity/functions/create_consumer_handler.py
def create_consumer_handler(config: dict, handler: Any) -> FunctionHandlerDefinition: ...

# celerity/functions/create_schedule_handler.py
def create_schedule_handler(config: dict, handler: Any) -> FunctionHandlerDefinition: ...

# celerity/functions/create_custom_handler.py
def create_custom_handler(config: dict, handler: Any) -> FunctionHandlerDefinition: ...
```

### Bootstrap

```python
# celerity/bootstrap/bootstrap.py
async def bootstrap(root_module: type) -> tuple[Container, HandlerRegistry]:
    """Bootstrap DI container + handler registry from a root module class.

    1. Create Container and HandlerRegistry
    2. Walk module graph (build + register providers)
    3. Scan HTTP handlers and guards
    4. Scan WebSocket handlers
    5. Scan consumer handlers
    6. Scan schedule handlers
    7. Scan custom handlers
    8. Return (container, registry)
    """
    container = Container()
    registry = HandlerRegistry()

    graph = walk_module_graph(root_module, container)
    await scan_http_handlers(graph, container, registry)
    await scan_http_guards(graph, container, registry)
    await scan_websocket_handlers(graph, container, registry)
    await scan_consumer_handlers(graph, container, registry)
    await scan_schedule_handlers(graph, container, registry)
    await scan_custom_handlers(graph, container, registry)

    return container, registry
```

### Application Classes

```python
# celerity/application.py
class CelerityApplication:
    """Standard application with handler registry and DI container."""

    def __init__(self, registry, container, system_layers=None, app_layers=None):
        self.registry = registry
        self.container = container
        self.system_layers = system_layers or []
        self.app_layers = app_layers or []

    async def close(self) -> None:
        await dispose_layers(self.system_layers + self.app_layers)
        await self.container.close_all()

    def get_container(self) -> Container: ...
    def get_registry(self) -> HandlerRegistry: ...


class CelerityFactory:
    """Factory for creating application instances."""

    @staticmethod
    async def create(root_module: type, options: dict | None = None) -> CelerityApplication:
        container, registry = await bootstrap(root_module)
        system_layers = await create_default_system_layers()
        app_layers = (options or {}).get("layers", [])
        return CelerityApplication(registry, container, system_layers, app_layers)

    @staticmethod
    async def create_testing_app(root_module: type, options: dict | None = None):
        """Create a TestingApplication (see Phase 7)."""
        ...
```

## Design Decisions

### HTTP path-pattern matching

**Decision:** Convert `{param}` patterns to regex at registration time, matching against request paths at dispatch time. Store compiled regex alongside the handler.

**Rationale:** The Node SDK uses path-to-regexp for this. Python has no direct equivalent in stdlib, but a simple regex conversion (`{id}` -> `(?P<id>[^/]+)`) is sufficient for the Celerity path pattern language. This avoids an external dependency.

### Scanner architecture

**Decision:** One scanner function per handler type, each walking the full module graph.

**Rationale:** Matches the Node SDK's scanner pattern. Each scanner only reads the metadata keys relevant to its handler type, so there's no overlap. This keeps each scanner focused and testable in isolation.

### Layer resolution from container

**Decision:** Class-based layers (passed as types, not instances) are resolved from the DI container at pipeline execution time.

**Rationale:** Layers may have dependencies (e.g., a logging layer needs a logger instance). Resolving from the container allows layers to participate in DI like any other injectable.

### Pipeline error handling

**Decision:** `HttpError` subclasses are caught and converted to error responses. Unhandled exceptions produce 500 responses. Consumer/schedule pipelines propagate exceptions as `EventResult(success=False)`.

**Rationale:** Matches the Node SDK behavior. HTTP handlers should never leak exceptions to the caller -- they're always converted to HTTP responses.

### Function handlers vs class handlers

**Decision:** Support both class-based handlers (via `@controller`) and function-based handlers (via `create_http_handler()`).

**Rationale:** Class handlers provide structure, DI, and grouping. Function handlers are simpler for one-off routes. The Node SDK supports both patterns, and both are registered in the same registry.

## Implementation Notes

- Scanners are `async` because they call `container.resolve()` to get controller instances
- The HTTP scanner must iterate methods on the *class* (not the instance) to read function-level metadata, then bind them to the instance for invocation
- `_get_method_names(cls)` should inspect `dir(cls)` filtering for methods that aren't dunder or inherited from `object`
- The guard pipeline accumulates `auth` from each guard's `GuardResult.auth` -- later guards see auth from earlier guards
- Layer pipeline uses a recursive pattern: `layer.handle(context, lambda: next_layer.handle(...))`
- `extract_params_from_request` needs access to both `ParamMetadata` and the actual request object to map metadata types to values
- Consumer pipeline handles partial failures: if some messages fail, the `EventResult.failures` list contains the failed message IDs

## Testing Strategy

### Test files

- `tests/test_registry.py` -- HandlerRegistry
- `tests/test_scanners.py` -- All scanners (using decorated test classes)
- `tests/test_layer_pipeline.py` -- Layer pipeline composition
- `tests/test_pipeline.py` -- Full handler pipelines
- `tests/test_guard_pipeline.py` -- Guard chain execution
- `tests/test_param_extractor.py` -- Parameter extraction
- `tests/test_bootstrap.py` -- Full bootstrap integration
- `tests/test_function_handlers.py` -- Function handler factories
- `tests/fixtures/sample_app/` -- Sample decorated modules for integration tests

### Key test scenarios

**Registry:**
- Register HTTP handler, look up by `"GET /orders/{id}"`
- Path-pattern matching: `GET /orders/123` matches `GET /orders/{id}`
- Register multiple handlers, `get_all_handlers()` returns all
- `get_handler()` for unregistered path returns `None`
- Guard registration and lookup by name

**Scanners:**
- Define `@controller("/orders")` with `@get("/{id}")` -> scanner produces `ResolvedHttpHandler` with `path="/orders/{id}"`, `method="GET"`
- Controller with `@protected_by("admin")` on class + method-level guards are merged
- `@ws_controller` with `@on_connect()` -> produces WebSocket handler
- `@consumer("queue")` with `@message_handler()` -> produces consumer handler
- `@schedule_handler("cleanup")` on a method in any controller type -> produces schedule handler
- Function handlers passed via `@module(function_handlers=[...])` are scanned

**Layer pipeline:**
- Layer A calls `next_handler`, Layer B calls `next_handler`, core handler runs -> correct order
- Layer that doesn't call `next_handler` short-circuits
- Layer with `supports("http")` returning `False` is skipped for HTTP handlers
- Layer can modify context before and after `next_handler`
- Module-level layers from `@module(layers=[...])` are composed between system layers and controller/method layers
- Module-level layers with `supports()` filtering only run for matching handler types

**HTTP pipeline:**
- Full pipeline: request -> layers -> guard chain -> param extraction -> handler -> response
- Handler returns `HttpResponse` -> passed through
- Handler raises `NotFoundError` -> 404 response
- Handler raises unhandled exception -> 500 response
- `@public()` handler skips guard chain

**Guard pipeline:**
- Guard returns `allow()` -> handler executes
- Guard returns `forbidden()` -> 403 response, handler NOT called
- Multiple guards: all must pass, auth accumulates

**Bootstrap integration:**
- Define complete `@module` with controllers, guards, providers
- Call `bootstrap(AppModule)` -> get container + registry
- Verify all handlers are registered and callable
- Verify DI resolution works for controllers with dependencies

## Acceptance Criteria

- [ ] `HandlerRegistry` supports register, path-pattern lookup, get-by-type, get-by-id
- [ ] HTTP path-pattern matching works: `{id}` matches concrete values
- [ ] All scanners (HTTP, WebSocket, consumer, schedule, custom) produce correct `ResolvedHandler` types
- [ ] Guard scanner produces `ResolvedGuard` with correct validate method binding
- [ ] `extract_param_metadata()` extracts `ParamMetadata` from type hints with `__celerity_param__`
- [ ] `run_layer_pipeline()` composes layers in correct order with short-circuit support
- [ ] HTTP pipeline handles success, `HttpError`, and unhandled errors
- [ ] Guard chain executes in order, accumulates auth, short-circuits on deny
- [ ] Consumer pipeline produces `EventResult` with partial failure semantics
- [ ] Function handler factories produce valid `FunctionHandlerDefinition` objects
- [ ] `bootstrap()` orchestrates module graph + DI + all scanners end-to-end
- [ ] Full integration: `@module` -> `bootstrap()` -> `execute_handler_pipeline()` works
- [ ] `CelerityFactory.create()` returns a working `CelerityApplication`
