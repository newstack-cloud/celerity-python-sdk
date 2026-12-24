# Phase 6: Runtime Orchestrator and Serverless Adapters

## Objective

Implement the two execution modes for the Celerity Python SDK: runtime mode (PyO3 FFI integration with the Rust runtime) and serverless mode (direct AWS Lambda, GCP Cloud Functions, and Azure Functions adapters). These are the entry points that connect the handler pipeline to actual cloud infrastructure.

## Dependencies

- Phase 4 (handler infrastructure, bootstrap) must be complete
- Phase 1-3 (types, decorators, DI) transitively required

## Node SDK Reference

- `celerity-node-sdk/packages/core/src/bootstrap/runtime-orchestrator.ts`
- `celerity-node-sdk/packages/core/src/bootstrap/runtime-mapper.ts`
- `celerity-node-sdk/packages/core/src/bootstrap/runtime-entry.ts`
- `celerity-node-sdk/packages/serverless-aws/src/adapter.ts`
- `celerity-node-sdk/packages/serverless-aws/src/event-mapper.ts`
- `celerity-node-sdk/packages/serverless-aws/src/websocket-sender.ts`
- `celerity/libs/runtime/sdk/python/python/celerity_runtime_sdk/__init__.py` -- PyO3 FFI surface
- `celerity/libs/runtime/sdk/python/src/lib.rs` -- Rust FFI bindings

## Python Architecture

### Module Layout

```
src/celerity/
├── bootstrap/
│   ├── runtime_entry.py         # bootstrap_for_runtime()
│   ├── runtime_mapper.py        # Bidirectional PyO3 <-> SDK type mapping
│   ├── runtime_orchestrator.py  # start_runtime()
│   └── discovery.py             # discover_module()
└── serverless/
    ├── __init__.py
    ├── aws/
    │   ├── __init__.py          # create_lambda_handler()
    │   ├── adapter.py           # AwsLambdaAdapter, _handle(), _ensure_bootstrapped()
    │   ├── event_mapper.py      # map_api_gateway_v2_event, map_sqs_event, etc.
    │   └── websocket_sender.py  # ApiGatewayWebSocketSender
    ├── gcp/
    │   ├── __init__.py          # create_function_handler()
    │   ├── adapter.py           # GcpCloudFunctionAdapter
    │   └── event_mapper.py      # HTTP, Pub/Sub, Cloud Scheduler mappers
    └── azure/
        ├── __init__.py          # create_azure_handler()
        ├── adapter.py           # AzureFunctionsAdapter
        └── event_mapper.py      # HTTP, Queue, Timer trigger mappers
```

## API Surface

### Runtime Mode

#### Runtime Orchestrator

```python
# celerity/bootstrap/runtime_orchestrator.py
async def start_runtime(block: bool = True) -> None:
    """Start the Celerity runtime in FFI mode.

    1. Import celerity_runtime_sdk (PyO3 module)
    2. Create CoreRuntimeApplication from env config
    3. Call setup() to get handler definitions from the blueprint
    4. Bootstrap the user's @module -> DI + registry
    5. Map blueprint handler definitions to registered handlers
    6. Register callbacks with the runtime
    7. Call run()

    This is the main entry point for runtime mode (local dev, container deployments).
    """
    from celerity_runtime_sdk import CoreRuntimeApplication, CoreRuntimeConfig

    config = CoreRuntimeConfig.from_env()
    app = CoreRuntimeApplication(config)
    app_config = app.setup()

    result = await bootstrap_for_runtime()

    # Register HTTP handlers
    for handler_def in _get_http_handlers(app_config):
        callback = result.create_route_callback(handler_def.method, handler_def.path)
        if callback:
            app.register_http_handler(handler_def.path, handler_def.method, callback, handler_def.timeout)

    # Register guards
    for guard_def in _get_guard_handlers(app_config):
        callback = result.create_guard_callback(guard_def.name)
        if callback:
            app.register_guard_handler(guard_def.name, callback)

    # Register WebSocket handlers
    for ws_def in _get_websocket_handlers(app_config):
        callback = result.create_websocket_callback(ws_def.route)
        if callback:
            app.register_websocket_handler(ws_def.route, callback)

    # Register consumer handlers
    for consumer_def in _get_consumer_handlers(app_config):
        callback = result.create_consumer_callback(consumer_def.handler_tag)
        if callback:
            app.register_consumer_handler(consumer_def.handler_tag, callback)

    # Register schedule handlers
    for schedule_def in _get_schedule_handlers(app_config):
        callback = result.create_schedule_callback(schedule_def.handler_tag)
        if callback:
            app.register_schedule_handler(schedule_def.handler_tag, callback)

    app.run(block)
```

#### Runtime Entry

```python
# celerity/bootstrap/runtime_entry.py
class RuntimeBootstrapResult:
    """Result of bootstrapping for runtime mode.
    Provides callback factories that create async closures matching the
    PyO3 handler signature expectations."""

    def __init__(self, container, registry, system_layers, app_layers):
        self.container = container
        self.registry = registry
        self.system_layers = system_layers
        self.app_layers = app_layers

    def create_route_callback(self, method: str, path: str):
        """Create an async callback for an HTTP route.

        The callback receives PyO3 types (Request, RequestContext) and returns
        a PyO3 Response, bridging through the SDK's handler pipeline.
        """
        handler = self.registry.get_handler("http", f"{method} {path}")
        if handler is None:
            return None

        async def callback(py_request, py_request_context):
            sdk_request = map_runtime_request(py_request, py_request_context)
            sdk_response = await execute_handler_pipeline(handler, sdk_request, {
                "container": self.container,
                "system_layers": self.system_layers,
                "app_layers": self.app_layers,
            })
            return map_to_runtime_response(sdk_response)

        return callback

    def create_guard_callback(self, name: str): ...
    def create_websocket_callback(self, route: str): ...
    def create_consumer_callback(self, handler_tag: str): ...
    def create_schedule_callback(self, handler_tag: str): ...


async def bootstrap_for_runtime() -> RuntimeBootstrapResult:
    """Bootstrap the SDK for runtime mode.

    1. Discover the root module from CELERITY_MODULE_PATH env var
    2. Bootstrap DI + handler registry
    3. Create system layers
    4. Return RuntimeBootstrapResult with callback factories
    """
```

#### Runtime Mapper

```python
# celerity/bootstrap/runtime_mapper.py
"""Bidirectional mapping between PyO3 runtime types and SDK types.

PyO3 types (from celerity_runtime_sdk):
- Request (PyRequest) -> SDK HttpRequest
- RequestContext -> merged into SDK HttpRequest
- Response (PyResponse) <- SDK HttpResponse (via PyResponseBuilder)
- WebSocketMessageInfo -> SDK WebSocketMessage
- ConsumerEventInput -> SDK ConsumerEventInput
- ScheduleEventInput -> SDK ScheduleEventInput
- GuardInput -> SDK GuardInput
- EventResult <- SDK EventResult
- GuardResult <- SDK GuardResult
"""

def map_runtime_request(py_request, py_request_context) -> HttpRequest:
    """Map PyO3 Request + RequestContext -> SDK HttpRequest."""

def map_to_runtime_response(sdk_response: HttpResponse):
    """Map SDK HttpResponse -> PyO3 Response (via PyResponseBuilder)."""

def map_runtime_websocket_message(py_ws_message) -> WebSocketMessage:
    """Map PyO3 WebSocketMessageInfo -> SDK WebSocketMessage."""

def map_runtime_consumer_event(py_consumer_event) -> ConsumerEventInput:
    """Map PyO3 ConsumerEventInput -> SDK ConsumerEventInput."""

def map_runtime_schedule_event(py_schedule_event) -> ScheduleEventInput:
    """Map PyO3 ScheduleEventInput -> SDK ScheduleEventInput."""

def map_runtime_guard_input(py_guard_input) -> GuardInput:
    """Map PyO3 GuardInput -> SDK GuardInput."""

def map_to_runtime_event_result(sdk_result: EventResult):
    """Map SDK EventResult -> PyO3 EventResult."""

def map_to_runtime_guard_result(sdk_result: GuardResult):
    """Map SDK GuardResult -> PyO3 GuardResult."""

def flatten_multi_value_record(record: dict) -> dict[str, str]:
    """Flatten multi-value headers/query to single-value for runtime."""
```

#### Module Discovery

```python
# celerity/bootstrap/discovery.py
async def discover_module(start_path: str | None = None) -> type:
    """Discover the root module class.

    1. Check CELERITY_MODULE_PATH env var
    2. Import the module
    3. Find the @module class
    4. Return it

    Raises RuntimeError if module not found.
    """
```

### Serverless Mode -- AWS Lambda

```python
# celerity/serverless/aws/__init__.py
from celerity.serverless.aws.adapter import create_lambda_handler
__all__ = ["create_lambda_handler"]


# celerity/serverless/aws/adapter.py
_cached_state: dict | None = None

async def _ensure_bootstrapped() -> dict:
    """Bootstrap on first invocation, cache for warm invocations."""
    global _cached_state
    if _cached_state is not None:
        return _cached_state
    root_module = await discover_module()
    container, registry = await bootstrap(root_module)
    _cached_state = {"container": container, "registry": registry}
    return _cached_state


def create_lambda_handler():
    """Create a Lambda handler function.

    Usage in handler.py:
        from celerity.serverless.aws import create_lambda_handler
        handler = create_lambda_handler()

    The handler dispatches based on event type and CELERITY_HANDLER_TYPE env var.
    """
    handler_id = os.environ.get("CELERITY_HANDLER_ID")
    handler_type = os.environ.get("CELERITY_HANDLER_TYPE", "http")

    def handler(event: dict, context: Any) -> Any:
        loop = asyncio.get_event_loop()
        return loop.run_until_complete(_handle(event, context, handler_id, handler_type))

    return handler


async def _handle(event, context, handler_id, handler_type) -> Any:
    state = await _ensure_bootstrapped()
    registry = state["registry"]
    container = state["container"]
    pipeline_options = {"container": container, "system_layers": [], "app_layers": []}

    if handler_type == "http":
        return await _handle_http(event, registry, pipeline_options, handler_id)
    elif handler_type == "consumer":
        return await _handle_consumer(event, registry, pipeline_options, handler_id)
    elif handler_type == "schedule":
        return await _handle_schedule(event, registry, pipeline_options, handler_id)
    elif handler_type == "websocket":
        return await _handle_websocket(event, registry, pipeline_options, handler_id)
    elif handler_type == "custom":
        return await _handle_custom(event, registry, pipeline_options, handler_id)


# celerity/serverless/aws/event_mapper.py
def map_api_gateway_v2_event(event: dict) -> HttpRequest:
    """Map APIGatewayProxyEventV2 -> HttpRequest.

    Extracts: method, path, pathParams, query, headers, cookies,
    body, contentType, requestId, requestTime, auth, clientIp.
    """

def map_http_response_to_result(response: HttpResponse) -> dict:
    """Map HttpResponse -> APIGatewayProxyResultV2.

    Handles: statusCode, headers, body, isBase64Encoded for binary.
    """

def map_api_gateway_websocket_event(event: dict) -> tuple[WebSocketMessage, str, str]:
    """Map APIGatewayProxyWebsocketEventV2 -> (WebSocketMessage, routeKey, endpoint)."""

def map_sqs_event(event: dict, handler_tag: str) -> ConsumerEventInput:
    """Map SQSEvent -> ConsumerEventInput."""

def map_eventbridge_event(event: dict, handler_tag: str) -> ScheduleEventInput:
    """Map EventBridge ScheduledEvent -> ScheduleEventInput."""

def map_consumer_result_to_sqs_batch_response(failures) -> dict:
    """Map failure list -> SQSBatchResponse with batchItemFailures."""

def detect_event_type(event: dict) -> str | None:
    """Detect Lambda event type from event shape.

    Checks for API Gateway V2, SQS, EventBridge, WebSocket markers.
    """


# celerity/serverless/aws/websocket_sender.py
class ApiGatewayWebSocketSender:
    """WebSocketSender implementation using API Gateway Management API."""

    def __init__(self, endpoint: str): ...

    async def send_message(self, connection_id: str, data: Any, options=None) -> None:
        """Send a message to a connected WebSocket client via API Gateway."""
```

### Serverless Mode -- GCP Cloud Functions

```python
# celerity/serverless/gcp/__init__.py
from celerity.serverless.gcp.adapter import create_function_handler
__all__ = ["create_function_handler"]


# celerity/serverless/gcp/adapter.py
def create_function_handler():
    """Create a GCP Cloud Functions handler.

    Usage:
        from celerity.serverless.gcp import create_function_handler
        handler = create_function_handler()
    """


# celerity/serverless/gcp/event_mapper.py
def map_http_trigger(request) -> HttpRequest:
    """Map Flask Request -> HttpRequest."""

def map_pubsub_trigger(event: dict, context) -> ConsumerEventInput:
    """Map Pub/Sub CloudEvent -> ConsumerEventInput."""

def map_scheduler_trigger(event: dict, context) -> ScheduleEventInput:
    """Map Cloud Scheduler CloudEvent -> ScheduleEventInput."""

def map_http_response_to_flask(response: HttpResponse):
    """Map HttpResponse -> Flask Response tuple."""
```

### Serverless Mode -- Azure Functions

```python
# celerity/serverless/azure/__init__.py
from celerity.serverless.azure.adapter import create_azure_handler
__all__ = ["create_azure_handler"]


# celerity/serverless/azure/adapter.py
def create_azure_handler():
    """Create an Azure Functions handler.

    Usage:
        from celerity.serverless.azure import create_azure_handler
        handler = create_azure_handler()
    """


# celerity/serverless/azure/event_mapper.py
def map_http_trigger(req) -> HttpRequest:
    """Map azure.functions.HttpRequest -> HttpRequest."""

def map_queue_trigger(msg) -> ConsumerEventInput:
    """Map azure.functions.QueueMessage -> ConsumerEventInput."""

def map_timer_trigger(timer) -> ScheduleEventInput:
    """Map azure.functions.TimerRequest -> ScheduleEventInput."""

def map_http_response_to_azure(response: HttpResponse):
    """Map HttpResponse -> azure.functions.HttpResponse."""
```

## Design Decisions

### Warm invocation caching for serverless

**Decision:** Cache the bootstrapped state (`container`, `registry`) in a module-level global variable. Only bootstrap on the first (cold) invocation.

**Rationale:** Lambda/Cloud Functions/Azure Functions reuse the same process for warm invocations. Re-bootstrapping on every invocation would be wasteful. The Node SDK follows the same pattern.

### Event type detection

**Decision:** Detect Lambda event type from event shape markers (e.g., `requestContext.http` for API Gateway V2, `Records[0].eventSource == "aws:sqs"` for SQS).

**Rationale:** A single Lambda function may need to handle different event types, or the `CELERITY_HANDLER_TYPE` env var may not be set. Shape-based detection provides a fallback. The Node SDK also implements this.

### PyO3 async bridging

**Decision:** The PyO3 callbacks registered with the runtime are `async def` functions that are called from the Rust async runtime via `pyo3-async-runtimes`.

**Rationale:** The Rust runtime dispatches to Python handlers via mpsc channels. The Python side runs an asyncio event loop that receives calls and invokes the handler pipeline. The bridge is already implemented in the existing PyO3 bindings -- we just need to provide the right callback signatures.

### Separate adapters per cloud provider

**Decision:** Each cloud provider (AWS, GCP, Azure) gets its own adapter module with provider-specific event mappers.

**Rationale:** Event shapes are completely different across providers. Sharing code between them would add complexity without benefit. Each adapter is small and self-contained.

## Implementation Notes

- `create_lambda_handler()` returns a sync function (Lambda expects sync). Internally it runs the async pipeline via `asyncio.get_event_loop().run_until_complete()`.
- `CELERITY_MODULE_PATH` env var tells the runtime orchestrator where to find the user's app module.
- `CELERITY_HANDLER_ID` and `CELERITY_HANDLER_TYPE` env vars are set by the Celerity deploy engine per-function.
- The runtime mapper must handle the difference between PyO3 types (which are Rust objects) and SDK types (which are Python dataclasses). The mapping is a field-by-field copy.
- `ApiGatewayWebSocketSender` uses `boto3` to call the API Gateway Management API for sending WebSocket messages.
- GCP adapter uses `functions-framework` types for request/response.
- Azure adapter uses `azure-functions` types for request/response.
- Graceful shutdown: register a `SIGTERM` handler in the Lambda adapter to call `container.close_all()`.
- SDK debug logging: add loggers for each adapter and the runtime orchestrator:
  - `celerity.runtime` -- runtime orchestrator lifecycle (setup, handler registration, run)
  - `celerity.runtime.mapper` -- type mapping between PyO3 and SDK types
  - `celerity.serverless.aws` -- Lambda handler dispatch, event type detection, bootstrap caching
  - `celerity.serverless.gcp` -- GCP Cloud Functions dispatch
  - `celerity.serverless.azure` -- Azure Functions dispatch
  - Controlled via `CELERITY_DEBUG=celerity.runtime.*` or `CELERITY_DEBUG=celerity.serverless.*`

## Testing Strategy

### Test files

- `tests/test_runtime_mapper.py` -- PyO3 type mapping (with mocked PyO3 types)
- `tests/test_serverless_aws.py` -- AWS Lambda adapter and event mappers
- `tests/test_serverless_gcp.py` -- GCP adapter and event mappers
- `tests/test_serverless_azure.py` -- Azure adapter and event mappers
- `tests/test_runtime_orchestrator.py` -- Runtime orchestrator (integration, slow)

### Key test scenarios

**Event mappers (AWS):**
- `map_api_gateway_v2_event` with full API Gateway V2 event fixture -> correct HttpRequest
- `map_http_response_to_result` with body -> `{"statusCode": 200, "body": "..."}`
- `map_http_response_to_result` with binary_body -> base64 encoded, `isBase64Encoded: true`
- `map_sqs_event` with multi-record event -> `ConsumerEventInput` with correct messages
- `map_eventbridge_event` -> correct `ScheduleEventInput`
- `map_consumer_result_to_sqs_batch_response` with failures -> `batchItemFailures` list
- `detect_event_type` correctly identifies API GW, SQS, EventBridge events

**Event mappers (GCP):**
- HTTP trigger -> correct HttpRequest
- Pub/Sub trigger -> correct ConsumerEventInput
- Scheduler trigger -> correct ScheduleEventInput

**Event mappers (Azure):**
- HTTP trigger -> correct HttpRequest
- Queue trigger -> correct ConsumerEventInput
- Timer trigger -> correct ScheduleEventInput

**Serverless adapter:**
- `create_lambda_handler()` returns a callable
- Cold invocation: handler bootstraps and dispatches
- Warm invocation: handler reuses cached state
- HTTP handler: API GW event -> handler pipeline -> API GW response
- Consumer handler: SQS event -> handler pipeline -> batch response

**Runtime mapper:**
- HttpRequest round-trip: SDK -> PyO3 -> SDK (lossless)
- Headers, body, path params, query params all mapped correctly
- WebSocket message mapping
- Consumer/schedule event mapping
- Guard input/result mapping

## Acceptance Criteria

- [ ] `start_runtime()` successfully registers handlers with the Rust runtime (requires PyO3 bindings)
- [ ] Runtime mapper: bidirectional type mapping is lossless for all handler types
- [ ] `create_lambda_handler()` returns a working Lambda handler function
- [ ] API Gateway V2 event -> HttpRequest -> HttpResponse -> API GW result round-trip works
- [ ] SQS event -> ConsumerEventInput -> EventResult -> SQS batch response works
- [ ] EventBridge event -> ScheduleEventInput -> EventResult works
- [ ] WebSocket event mapping and ApiGatewayWebSocketSender work
- [ ] Warm invocation caching: bootstrap runs once, subsequent invocations reuse state
- [ ] GCP adapter: HTTP and Pub/Sub triggers map correctly
- [ ] Azure adapter: HTTP and Queue triggers map correctly
- [ ] Graceful shutdown on SIGTERM calls `container.close_all()`
- [ ] `detect_event_type()` correctly identifies event shapes
