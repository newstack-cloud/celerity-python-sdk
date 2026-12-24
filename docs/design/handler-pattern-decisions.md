# Design Decision: Handler Pattern — Controllers vs Standalone Functions

## Problem

Python idiom favors standalone decorated functions (FastAPI/Flask style) where individual functions can be decorated with route handlers and receive injected dependencies directly. However, the Celerity CLI generates a merged blueprint by extracting decorator metadata through a structured module graph. This creates tension between Pythonic ergonomics and the language-agnostic extraction contract.

## Decision

**HTTP handlers use controllers exclusively.** Standalone functions are supported only for non-HTTP handler types (schedule, consumer, invoke) via `FunctionHandlerDefinition`.

### What this means

- HTTP decorators (`@get`, `@post`, `@put`, `@patch`, `@delete`, `@head`, `@options`) are **method-only** — they must be used inside `@controller` classes
- Standalone functions are registered via `FunctionHandlerDefinition` in `@module(function_handlers=[...])` for schedule, consumer, and invoke handler types
- The Go CLI manifest schema supports both `handlers` (class-based) and `functionHandlers` (standalone), so non-HTTP standalone handlers work without CLI changes

### Usage examples

**HTTP handlers — always use controllers:**

```python
@controller("/orders")
@protected_by("api-key")
class OrderController:
    @get("/")
    async def list_orders(self) -> HandlerResponse: ...

    @post("/")
    async def create_order(self, body: Body[CreateOrderInput]) -> HandlerResponse: ...
```

**Non-HTTP handlers — standalone functions via module registration:**

```python
@module(
    controllers=[OrderController],
    function_handlers=[
        FunctionHandlerDefinition(
            type="schedule",
            handler=daily_cleanup,
            metadata={"schedule_id": "daily-cleanup", "expression": "rate(1 day)"},
        ),
        FunctionHandlerDefinition(
            type="consumer",
            handler=process_order_event,
            metadata={"source": "orders-queue", "source_type": "queue"},
        ),
    ],
)
class AppModule: ...
```

## Rationale

### Controllers provide real value for HTTP handlers

1. **Route prefix composition** — `@controller("/orders")` + `@get("/{id}")` composes to `GET /orders/{id}`. Without controllers, every standalone function must specify the full path, leading to repetition and drift.

2. **Shared guards and layers** — Class-level `@protected_by` and `@use_layer` apply to all methods. Standalone functions would need these repeated on every function individually.

3. **Grouping and ownership** — Controllers create natural boundaries for related endpoints. This maps cleanly to the blueprint's resource model where a controller produces multiple handler resources linked to a single API.

### CLI extraction simplicity

The extraction CLI walks the module graph: `@module(controllers=[...])` → scan class methods for HTTP metadata. This is deterministic and explicit. Supporting standalone HTTP functions would require either:

- Scanning all exported symbols in arbitrary modules for `__celerity_metadata__` (auto-discovery — fragile, non-deterministic)
- Adding HTTP functions to `function_handlers` with duplicated type/path metadata (verbose, error-prone)

Neither is worth the complexity for HTTP handlers that naturally group.

### Standalone functions have their place

Schedule handlers, consumer handlers, and invoke handlers don't benefit from class grouping — they're typically single-function, single-purpose handlers. `FunctionHandlerDefinition` already provides the registration mechanism for these, and the Go CLI manifest's `functionHandlers` array handles their extraction.

## Alternatives considered

### Allow HTTP decorators on standalone functions

Make `@get("/health")` work on bare functions, registered via `function_handlers`:

```python
@get("/health")
async def health_check() -> HandlerResponse: ...

@module(function_handlers=[
    FunctionHandlerDefinition(type="http", handler=health_check),
])
class AppModule: ...
```

**Rejected:** The extraction CLI would need to read HTTP metadata from function handlers (currently only from controller methods). The registration is verbose and the metadata is split between the decorator and the `FunctionHandlerDefinition`. For the common case of a simple health check, a `HealthController` with one method is clearer and consistent.

### Auto-discovery via module-level scanning

Scan all exported symbols in registered modules for `__celerity_metadata__`, eliminating explicit registration:

```python
# handlers.py
@get("/health")
async def health_check() -> HandlerResponse: ...

# app_module.py
@module(scan_modules=["handlers"])
class AppModule: ...
```

**Rejected:** Breaks the explicit module graph. Makes extraction dependent on import side effects and symbol enumeration. Non-deterministic ordering. Conflicts with the principle that the module decorator is the single source of truth for the application's handler topology.
