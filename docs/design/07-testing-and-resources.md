# Phase 7: Testing Utilities

## Objective

Implement the `TestApp` testing harness and mock factories that enable developers to write integration tests for their Celerity applications without requiring the Rust runtime or cloud infrastructure. Resource client abstractions and implementations are deferred to Phase 8.

## Dependencies

- Phase 4 (handler infrastructure, bootstrap) must be complete
- Phase 3 (DI container) for provider overrides

## Node SDK Reference

- `celerity-node-sdk/packages/core/src/testing/test-app.ts` -- TestingApplication

## Python Architecture

### Module Layout

```
src/celerity/
└── testing/
    ├── __init__.py              # Re-exports TestApp, mock factories
    ├── test_app.py              # TestApp class
    └── mocks.py                 # mock_request, mock_ws_message, mock_consumer_event, etc.
```

## API Surface

### TestApp

```python
# celerity/testing/test_app.py
class TestApp:
    """Test harness for Celerity applications.

    Bootstraps the module, resolves DI, and provides injection methods
    for all handler types. Supports provider overrides for mocking.

    Usage:
        app = await TestApp.create(AppModule, overrides={OrderService: MockOrderService()})
        response = await app.http_get("/orders/123", auth={"sub": "user1"})
        assert response.status == 200
        await app.close()
    """

    def __init__(self, container, registry, system_layers):
        self.container = container
        self.registry = registry
        self.system_layers = system_layers

    @classmethod
    async def create(
        cls,
        root_module: type,
        overrides: dict[Any, Any] | None = None,
    ) -> "TestApp":
        """Bootstrap and create a test app with optional provider overrides.

        overrides: {token: mock_value} -- replaces providers in the DI container.
        """
        container, registry, _graph = await bootstrap(root_module)
        system_layers = await create_default_system_layers()
        if overrides:
            for token, value in overrides.items():
                container.register(token, ValueProvider(use_value=value))
        return cls(container, registry, system_layers)

    # -- HTTP injection --

    async def http_get(self, path: str, **kwargs) -> HttpResponse:
        return await self._inject_http("GET", path, **kwargs)

    async def http_post(self, path: str, body: Any = None, **kwargs) -> HttpResponse:
        return await self._inject_http("POST", path, body=body, **kwargs)

    async def http_put(self, path: str, body: Any = None, **kwargs) -> HttpResponse:
        return await self._inject_http("PUT", path, body=body, **kwargs)

    async def http_patch(self, path: str, body: Any = None, **kwargs) -> HttpResponse:
        return await self._inject_http("PATCH", path, body=body, **kwargs)

    async def http_delete(self, path: str, **kwargs) -> HttpResponse:
        return await self._inject_http("DELETE", path, **kwargs)

    # -- WebSocket injection --

    async def inject_websocket(
        self, route: str, message: WebSocketMessage
    ) -> None:
        """Inject a WebSocket message into the handler pipeline."""

    # -- Consumer injection --

    async def inject_consumer(
        self, handler_tag: str, event: ConsumerEventInput
    ) -> EventResult:
        """Inject a consumer event into the handler pipeline."""

    # -- Schedule injection --

    async def inject_schedule(
        self, handler_tag: str, event: ScheduleEventInput
    ) -> EventResult:
        """Inject a schedule event into the handler pipeline."""

    # -- Custom handler injection --

    async def inject_custom(self, name: str, payload: Any = None) -> Any:
        """Invoke a custom handler by name."""

    # -- Lifecycle --

    async def close(self) -> None:
        """Shut down the test app and release resources."""
        await self.container.close_all()

    def get_container(self) -> Container:
        return self.container

    def get_registry(self) -> HandlerRegistry:
        return self.registry

    # -- Private --

    async def _inject_http(
        self,
        method: str,
        path: str,
        body: Any = None,
        auth: Any = None,
        headers: dict | None = None,
        query: dict | None = None,
        cookies: dict | None = None,
        path_params: dict | None = None,
    ) -> HttpResponse:
        """Build an HttpRequest and dispatch through the HTTP pipeline."""
```

### Mock Factories

```python
# celerity/testing/mocks.py
def mock_request(
    method: str = "GET",
    path: str = "/",
    path_params: dict[str, str] | None = None,
    query: dict | None = None,
    headers: dict | None = None,
    cookies: dict | None = None,
    body: Any = None,
    auth: Any = None,
    request_id: str = "test-request-id",
    client_ip: str = "127.0.0.1",
) -> HttpRequest:
    """Create a mock HttpRequest for testing."""

def mock_websocket_message(
    event_type: str = "message",
    route: str = "$default",
    connection_id: str = "test-conn-id",
    message_id: str = "test-msg-id",
    json_body: Any = None,
    binary_body: bytes | None = None,
) -> WebSocketMessage:
    """Create a mock WebSocketMessage for testing."""

def mock_consumer_event(
    handler_tag: str,
    messages: list[dict],
    vendor: Any = None,
) -> ConsumerEventInput:
    """Create a mock ConsumerEventInput for testing.

    messages: [{"message_id": "1", "body": '{"key": "value"}', "source": "queue"}]
    """

def mock_schedule_event(
    handler_tag: str,
    schedule_id: str = "test-schedule",
    schedule: str = "rate(1 hour)",
    input: Any = None,
) -> ScheduleEventInput:
    """Create a mock ScheduleEventInput for testing."""
```

### Pytest Fixture Patterns

Suggested `conftest.py` patterns for user projects:

```python
# Example conftest.py for user projects
import pytest
from celerity.testing import TestApp

@pytest.fixture
async def test_app():
    """Create a test app, yield it, then close."""
    app = await TestApp.create(AppModule, overrides={
        OrderService: MockOrderService(),
    })
    yield app
    await app.close()
```

## Design Decisions

### TestApp injection methods vs direct pipeline calls

**Decision:** `TestApp` provides high-level methods (`http_get`, `http_post`, `inject_consumer`, etc.) that build the request and call the pipeline internally.

**Rationale:** Matches the Node SDK's `TestingApplication.injectHttp()` pattern. Developers shouldn't need to construct `HttpRequest` objects manually in tests. The high-level methods accept common parameters (path, body, auth, headers) and construct the request internally.

### Provider overrides in TestApp

**Decision:** `TestApp.create(module, overrides={Token: mock})` replaces providers by calling `container.register(token, ValueProvider(use_value=mock))` after bootstrap.

**Rationale:** Simple and effective for test isolation. The override replaces the real service with a mock for the entire test lifecycle. This matches the Node SDK pattern and is familiar from frameworks like NestJS.

### No SDK-provided resource mocks

**Decision:** The SDK does not ship mock implementations of resource abstractions (Datastore, Queue, etc.). Developers use standard Python testing tools (`unittest.mock`, test doubles) to mock resource dependencies.

**Rationale:** Resource interfaces (ABCs) provide sufficient surface for developers to create their own mocks. Shipping in-memory implementations adds maintenance burden and may not match the semantics developers need in their tests. Standard mocking is idiomatic Python and more flexible.

### Resource ABCs and implementations deferred to Phase 8

**Decision:** All resource client abstractions (Datastore, Queue, Topic, Bucket, Cache, SqlDatabase) and their cloud-specific implementations are deferred to Phase 8.

**Rationale:** Phase 7 focuses solely on the testing utilities that developers need to validate their handler logic. Resource interfaces are independent of the testing harness and have their own design considerations (cloud provider SDKs, connection management, integration testing infrastructure).

## Implementation Notes

- `TestApp._inject_http()` auto-serializes `body` as JSON and sets `content_type`
- `TestApp` returns `HttpResponse(status=404)` for unknown HTTP paths (doesn't raise)
- `inject_consumer`, `inject_schedule`, `inject_custom` raise `ValueError` for unknown handlers (unlike HTTP which returns 404)
- `TestApp` creates system layers via `create_default_system_layers()` and passes them to pipelines
- All pipeline calls pass `system_layers` from the TestApp for layer pipeline consistency

## Testing Strategy

### Test files

- `tests/test_test_app.py` -- TestApp integration tests
- `tests/test_mocks.py` -- Mock factory functions

### Key test scenarios

**TestApp:**
- `create(AppModule)` bootstraps successfully
- `create(AppModule, overrides={Svc: mock})` replaces provider
- `http_get("/orders/123")` returns correct response from handler
- `http_post("/orders", body={"name": "test"})` with JSON body
- `http_get("/unknown")` returns 404
- `inject_consumer("queue", event)` dispatches to consumer handler
- `inject_schedule("cleanup", event)` dispatches to schedule handler
- `inject_custom("processOrder", payload)` invokes custom handler
- `close()` calls `container.close_all()`

**Mock factories:**
- `mock_request()` creates valid HttpRequest with defaults
- `mock_request(method="POST", path="/orders", body={"name": "test"})` with overrides
- `mock_websocket_message(json_body={"action": "send"})` creates WebSocketMessage
- `mock_consumer_event("queue", [{"message_id": "1", "body": "..."}])` creates ConsumerEventInput
- `mock_schedule_event("cleanup")` creates ScheduleEventInput

**Integration:**
- Full TestApp test with a sample `@module`:
  1. Define `@controller` with `@get`, `@post`
  2. Define `@injectable` service
  3. Create TestApp with mock service override
  4. Call `http_get`, `http_post`
  5. Verify responses
  6. Close app

## Acceptance Criteria

- [ ] `TestApp.create(module, overrides={...})` bootstraps and applies overrides
- [ ] `test_app.http_get("/path")` returns correct HttpResponse
- [ ] `test_app.http_post("/path", body={...})` handles JSON body correctly
- [ ] `test_app.inject_consumer(tag, event)` dispatches to consumer handler
- [ ] `test_app.inject_schedule(tag, event)` dispatches to schedule handler
- [ ] `test_app.inject_custom(name, payload)` invokes custom handler
- [ ] Mock factories create valid typed objects with sensible defaults
- [ ] pytest-asyncio compatibility: TestApp works with `async def test_*` functions
