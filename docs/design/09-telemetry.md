# Phase 9: Telemetry -- Logging and Tracing

## Objective

Implement structured logging and distributed tracing for the Celerity Python SDK, providing request-scoped loggers with trace context correlation, OpenTelemetry-based tracing, auto-instrumentation of common libraries, and a `TelemetryLayer` that integrates into the handler pipeline. Telemetry should work out of the box with zero configuration in local development and be production-ready with standard OpenTelemetry exporters.

## Dependencies

- Phase 1 (types) -- `CelerityLogger`, `CelerityTracer`, `CeleritySpan` ABCs, `BaseHandlerContext.logger`
- Phase 4 (handler infrastructure) -- `TelemetryLayer` integrates as a system layer
- Phase 3 (DI container) -- logger and tracer registered as DI tokens

## Node SDK Reference

- `celerity-node-sdk/packages/telemetry/src/logger.ts` -- Pino-based logger
- `celerity-node-sdk/packages/telemetry/src/tracer.ts` -- OTel tracer wrapper
- `celerity-node-sdk/packages/telemetry/src/telemetry-layer.ts` -- Pipeline integration
- `celerity-node-sdk/packages/telemetry/src/request-context.ts` -- AsyncLocalStorage request loggers
- `celerity-node-sdk/packages/telemetry/src/init.ts` -- OTel SDK initialization
- `celerity-node-sdk/packages/telemetry/src/env.ts` -- Configuration from env vars
- `celerity-node-sdk/packages/telemetry/src/instrumentations.ts` -- Auto-instrumentation
- `celerity-node-sdk/packages/telemetry/src/otel-transport.ts` -- Log-to-OTel bridge
- `celerity-node-sdk/packages/telemetry/src/noop.ts` -- NoopTracer fallback
- `celerity-node-sdk/packages/telemetry/src/context.ts` -- Trace context extraction
- `celerity-node-sdk/packages/types/src/telemetry.ts` -- Logger/Tracer/Span interfaces

## Python Architecture

### Module Layout

```
src/celerity/telemetry/
├── __init__.py              # Re-exports: TelemetryLayer, get_logger, get_tracer, etc.
├── types.py                 # CelerityLogger, CelerityTracer, CeleritySpan ABCs (also in types/)
├── logger.py                # structlog-based CelerityLoggerImpl, create_logger()
├── tracer.py                # OTelTracer, OTelSpan implementations
├── noop.py                  # NoopTracer, NoopSpan fallbacks
├── telemetry_layer.py       # TelemetryLayer (system layer)
├── request_context.py       # contextvars-based request-scoped logger
├── init.py                  # init_telemetry(), shutdown_telemetry()
├── env.py                   # read_telemetry_env() -> TelemetryConfig
├── instrumentations.py      # Auto-instrumentation setup
├── context.py               # extract_trace_context() helper
└── helpers.py               # get_logger(), get_tracer() DI helpers
```

## API Surface

### Type Definitions (added to `celerity/types/telemetry.py`)

```python
from abc import ABC, abstractmethod
from enum import StrEnum
from typing import Any

class LogLevel(StrEnum):
    DEBUG = "debug"
    INFO = "info"
    WARN = "warn"
    ERROR = "error"

class CelerityLogger(ABC):
    """Structured logger with context enrichment.

    Always available regardless of whether tracing is enabled.
    Request-scoped: each handler invocation gets a logger enriched
    with request metadata (request ID, method, path, trace context).
    """

    @abstractmethod
    def debug(self, message: str, **attributes: Any) -> None: ...

    @abstractmethod
    def info(self, message: str, **attributes: Any) -> None: ...

    @abstractmethod
    def warn(self, message: str, **attributes: Any) -> None: ...

    @abstractmethod
    def error(self, message: str, **attributes: Any) -> None: ...

    @abstractmethod
    def child(self, name: str, **attributes: Any) -> "CelerityLogger": ...

    @abstractmethod
    def with_context(self, **attributes: Any) -> "CelerityLogger": ...


class CelerityTracer(ABC):
    """Distributed tracer for custom span capture.

    Wraps OpenTelemetry tracing. When tracing is disabled,
    a NoopTracer is used that has zero overhead.
    """

    @abstractmethod
    def start_span(self, name: str, attributes: dict[str, Any] | None = None) -> "CeleritySpan": ...

    @abstractmethod
    async def with_span(
        self,
        name: str,
        fn: Any,  # async callable(CeleritySpan) -> T
        attributes: dict[str, Any] | None = None,
    ) -> Any: ...


class CeleritySpan(ABC):
    """A single trace span."""

    @abstractmethod
    def set_attribute(self, key: str, value: str | int | float | bool) -> None: ...

    @abstractmethod
    def set_attributes(self, attributes: dict[str, str | int | float | bool]) -> None: ...

    @abstractmethod
    def record_error(self, error: Exception) -> None: ...

    @abstractmethod
    def set_ok(self) -> None: ...

    @abstractmethod
    def end(self) -> None: ...
```

### DI Tokens

```python
# celerity/telemetry/tokens.py (also re-exported from celerity/common/)
LOGGER_TOKEN = "CelerityLogger"
TRACER_TOKEN = "CelerityTracer"
```

### Configuration

```python
# celerity/telemetry/env.py
from dataclasses import dataclass

@dataclass
class TelemetryConfig:
    tracing_enabled: bool = False
    otlp_endpoint: str = "http://otelcollector:4317"
    service_name: str = "celerity-app"
    service_version: str = "0.0.0"
    log_level: str = "info"
    log_format: str = "auto"           # "json", "human", or "auto"
    log_file_path: str | None = None
    log_redact_keys: list[str] | None = None


def read_telemetry_env() -> TelemetryConfig:
    """Read telemetry configuration from environment variables.

    | Config Field       | Environment Variables                                         | Default                    |
    |--------------------|---------------------------------------------------------------|----------------------------|
    | tracing_enabled    | CELERITY_TELEMETRY_ENABLED (must be "true")                   | False                      |
    | otlp_endpoint      | OTEL_EXPORTER_OTLP_ENDPOINT, CELERITY_TRACE_OTLP_COLLECTOR_ENDPOINT | http://otelcollector:4317 |
    | service_name       | OTEL_SERVICE_NAME                                             | "celerity-app"             |
    | service_version    | OTEL_SERVICE_VERSION                                          | "0.0.0"                    |
    | log_level          | CELERITY_LOG_LEVEL                                            | "info"                     |
    | log_format         | CELERITY_LOG_FORMAT (json/human/auto)                         | "auto"                     |
    | log_file_path      | CELERITY_LOG_FILE_PATH                                        | None                       |
    | log_redact_keys    | CELERITY_LOG_REDACT_KEYS (comma-separated)                    | None                       |

    Log format auto-detection:
    - "auto" -> "human" only if CELERITY_PLATFORM is "local" AND NOT running
      under the CLI (the CLI forces CELERITY_LOG_FORMAT=json so it can parse
      and pretty-print the structured output itself)
    - In practice, "auto" almost always resolves to "json" because:
      1. `celerity dev run` forces json so the CLI can pretty-print
      2. Serverless/container deployments use json for log aggregation
      3. "human" is only for running the app directly outside the CLI
    """
```

### Logger Implementation

```python
# celerity/telemetry/logger.py
"""structlog-based logger implementation.

Python equivalent of Node SDK's Pino wrapper. Uses structlog for:
- Structured JSON output (default -- consumed by CLI and log aggregators)
- Human-readable colored output (only when running directly outside CLI)
- Context binding (child loggers, request-scoped attributes)
- Processor pipeline for redaction and formatting

Log format pipeline:
- SDK always outputs structured JSON to stdout by default
- `celerity dev run` (CLI) forces CELERITY_LOG_FORMAT=json, parses the JSON,
  and pretty-prints to the terminal with ANSI colors and context formatting
- Human format is only used when running the app directly (outside CLI/container)

The CLI's log parser expects JSON with these fields:
- level (int or string), msg (message), time (timestamp)
- Plus optional: handlerName, requestId, and extra attributes
"""
import structlog

class CelerityLoggerImpl(CelerityLogger):
    """Production logger backed by structlog."""

    def __init__(self, logger: structlog.BoundLogger) -> None:
        self._logger = logger

    def debug(self, message: str, **attributes: Any) -> None:
        self._logger.debug(message, **attributes)

    def info(self, message: str, **attributes: Any) -> None:
        self._logger.info(message, **attributes)

    def warn(self, message: str, **attributes: Any) -> None:
        self._logger.warning(message, **attributes)

    def error(self, message: str, **attributes: Any) -> None:
        self._logger.error(message, **attributes)

    def child(self, name: str, **attributes: Any) -> CelerityLogger:
        return CelerityLoggerImpl(self._logger.bind(logger_name=name, **attributes))

    def with_context(self, **attributes: Any) -> CelerityLogger:
        return CelerityLoggerImpl(self._logger.bind(**attributes))

    def set_level(self, level: str) -> None:
        """Dynamically change log level at runtime."""
        ...


def create_logger(config: TelemetryConfig) -> CelerityLoggerImpl:
    """Create and configure the root logger.

    Output streams (multiplexed):
    1. stdout -- always active (human or JSON based on config.log_format)
    2. File -- if config.log_file_path is set
    3. OTel log bridge -- if config.tracing_enabled (sends to OTLP collector)

    Processors:
    - Timestamp (ISO 8601)
    - Log level
    - structlog's built-in context binding
    - Redaction (if config.log_redact_keys set)
    - JSON serialization (production) or console rendering (local)
    """
```

### Tracer Implementation

```python
# celerity/telemetry/tracer.py
"""OpenTelemetry tracer wrapper."""
from opentelemetry import trace

class OTelTracer(CelerityTracer):
    """Production tracer backed by OpenTelemetry."""

    def __init__(self) -> None:
        self._tracer = trace.get_tracer("celerity")

    def start_span(self, name: str, attributes: dict[str, Any] | None = None) -> CeleritySpan:
        span = self._tracer.start_span(name, attributes=attributes)
        return OTelSpan(span)

    async def with_span(self, name: str, fn: Any, attributes: dict[str, Any] | None = None) -> Any:
        with self._tracer.start_as_current_span(name, attributes=attributes) as span:
            otel_span = OTelSpan(span)
            try:
                result = await fn(otel_span)
                otel_span.set_ok()
                return result
            except Exception as e:
                otel_span.record_error(e)
                raise


class OTelSpan(CeleritySpan):
    """Wrapper around OpenTelemetry Span."""

    def __init__(self, span: trace.Span) -> None:
        self._span = span

    def set_attribute(self, key: str, value: str | int | float | bool) -> None:
        self._span.set_attribute(key, value)

    def set_attributes(self, attributes: dict[str, str | int | float | bool]) -> None:
        self._span.set_attributes(attributes)

    def record_error(self, error: Exception) -> None:
        self._span.set_status(trace.StatusCode.ERROR, str(error))
        self._span.record_exception(error)

    def set_ok(self) -> None:
        self._span.set_status(trace.StatusCode.OK)

    def end(self) -> None:
        self._span.end()


# celerity/telemetry/noop.py
class NoopTracer(CelerityTracer):
    """Zero-overhead tracer used when CELERITY_TELEMETRY_ENABLED != true."""

    def start_span(self, name: str, attributes: dict[str, Any] | None = None) -> CeleritySpan:
        return NOOP_SPAN

    async def with_span(self, name: str, fn: Any, attributes: dict[str, Any] | None = None) -> Any:
        return await fn(NOOP_SPAN)


class NoopSpan(CeleritySpan):
    def set_attribute(self, key, value): pass
    def set_attributes(self, attributes): pass
    def record_error(self, error): pass
    def set_ok(self): pass
    def end(self): pass

NOOP_SPAN = NoopSpan()
```

### Request-Scoped Logger

```python
# celerity/telemetry/request_context.py
"""Request-scoped logger via contextvars.

Python equivalent of Node SDK's AsyncLocalStorage-based request context.
Uses Python's contextvars (PEP 567) which is natively supported by asyncio.
"""
import contextvars

_request_logger: contextvars.ContextVar[CelerityLogger | None] = contextvars.ContextVar(
    "celerity_request_logger", default=None
)

def get_request_logger() -> CelerityLogger | None:
    """Get the request-scoped logger for the current async context.
    Returns None outside of a request handler."""
    return _request_logger.get()

def set_request_logger(logger: CelerityLogger) -> contextvars.Token:
    """Set the request-scoped logger. Called by TelemetryLayer."""
    return _request_logger.set(logger)


class ContextAwareLogger(CelerityLogger):
    """Logger that delegates to the request-scoped logger if available,
    falling back to the root logger.

    Registered under LOGGER_TOKEN in the DI container so that services
    injected with the logger automatically get request-scoped logging
    during handler execution and root-level logging during startup.
    """

    def __init__(self, root_logger: CelerityLogger) -> None:
        self._root = root_logger

    def _active(self) -> CelerityLogger:
        return get_request_logger() or self._root

    def debug(self, message: str, **attributes: Any) -> None:
        self._active().debug(message, **attributes)

    def info(self, message: str, **attributes: Any) -> None:
        self._active().info(message, **attributes)

    def warn(self, message: str, **attributes: Any) -> None:
        self._active().warn(message, **attributes)

    def error(self, message: str, **attributes: Any) -> None:
        self._active().error(message, **attributes)

    def child(self, name: str, **attributes: Any) -> CelerityLogger:
        return self._active().child(name, **attributes)

    def with_context(self, **attributes: Any) -> CelerityLogger:
        return self._active().with_context(**attributes)
```

### TelemetryLayer

```python
# celerity/telemetry/telemetry_layer.py
class TelemetryLayer:
    """System layer that initializes logging and tracing for each request.

    Loaded as the FIRST system layer in the handler pipeline. Lifecycle:

    1. Constructor: reads telemetry config from env, starts async OTel init
    2. First request: awaits OTel init, creates logger, registers in DI
    3. Per-request:
       a. Check ConfigService for dynamic log level changes
       b. Create request-scoped logger with handler-specific context:
          - HTTP: request_id, method, path, route, client_ip, user_agent, user_id
          - Consumer: source, message_count, source_message_id
          - Schedule/Custom: handler_name
       c. Extract trace context from request/event (W3C + AWS X-Ray propagation)
       d. Set request logger in contextvars
       e. Set active OTel context for trace correlation
       f. Call next(context) with logger attached to context
    4. Dispose: graceful OTel SDK shutdown
    """

    def __init__(self) -> None:
        self._config = read_telemetry_env()
        self._init_task: asyncio.Task | None = None
        self._root_logger: CelerityLoggerImpl | None = None
        self._tracer: CelerityTracer | None = None
        self._initialized = False

        if self._config.tracing_enabled:
            self._init_task = asyncio.create_task(init_telemetry(self._config))

    async def handle(self, context: BaseHandlerContext, next_handler) -> Any:
        # First request: finish initialization
        if not self._initialized:
            await self._first_request_init(context.container)

        # Dynamic log level refresh from ConfigService
        await self._refresh_log_level(context.container)

        # Build request-scoped logger with handler context
        request_logger = self._build_request_logger(context)

        # Extract trace context for propagation
        otel_context = self._extract_trace_context(context)

        # Set request logger in contextvars and attach to context
        token = set_request_logger(request_logger)
        context.logger = request_logger
        try:
            # Run handler within OTel context for trace correlation
            if otel_context:
                from opentelemetry import context as otel_ctx
                otel_token = otel_ctx.attach(otel_context)
                try:
                    return await next_handler(context)
                finally:
                    otel_ctx.detach(otel_token)
            else:
                return await next_handler(context)
        finally:
            _request_logger.set(None)

    async def dispose(self) -> None:
        if self._config.tracing_enabled:
            await shutdown_telemetry()
```

### OTel SDK Initialization

```python
# celerity/telemetry/init.py
"""OpenTelemetry SDK initialization."""

async def init_telemetry(config: TelemetryConfig) -> None:
    """Initialize the OpenTelemetry SDK.

    Configures:
    - OTLP trace exporter (gRPC to config.otlp_endpoint)
    - OTLP log exporter (gRPC to config.otlp_endpoint)
    - Composite propagator: W3C TraceContext + AWS X-Ray
    - AWS X-Ray ID generator (if CELERITY_PLATFORM starts with "aws")
    - Auto-instrumentations (HTTP, database clients, Redis, etc.)
    - Service resource attributes (name, version)
    """

def is_initialized() -> bool:
    """Check if OTel SDK has been initialized."""

async def shutdown_telemetry() -> None:
    """Gracefully shut down the OTel SDK, flushing pending spans/logs."""
```

### Auto-Instrumentation

```python
# celerity/telemetry/instrumentations.py
"""Auto-instrumentation for common Python libraries.

Core (always loaded):
- opentelemetry-instrumentation-aiohttp-client -- async HTTP calls
- opentelemetry-instrumentation-urllib3 -- sync HTTP calls (boto3 uses this)

Optional (loaded if installed):
- opentelemetry-instrumentation-aiobotocore -- AWS SDK (S3, DynamoDB, SQS, SNS)
- opentelemetry-instrumentation-redis -- Redis/Valkey
- opentelemetry-instrumentation-asyncpg -- PostgreSQL
- opentelemetry-instrumentation-sqlalchemy -- SQLAlchemy Core/ORM
- opentelemetry-instrumentation-logging -- stdlib logging bridge
"""

def load_instrumentations() -> list:
    """Discover and load available OTel instrumentations.
    Optional instrumentations are silently skipped if not installed.
    """
```

### Trace Context Extraction

```python
# celerity/telemetry/context.py
from opentelemetry import propagation

def extract_trace_context(trace_context: dict[str, str] | None) -> Any:
    """Extract OTel context from a trace context carrier map.

    The carrier map comes from:
    - HTTP: request.trace_context
    - Consumer: event.trace_context
    - Schedule: event.trace_context

    Uses composite propagator (W3C + AWS X-Ray) to extract parent context.
    Returns an OTel Context object or None if no trace context present.
    """
    if not trace_context:
        return None
    return propagation.extract(carrier=trace_context)
```

### Helper Functions

```python
# celerity/telemetry/helpers.py
async def get_logger(container: ServiceContainer) -> CelerityLogger:
    """Resolve the CelerityLogger from the DI container."""
    return await container.resolve(LOGGER_TOKEN)

async def get_tracer(container: ServiceContainer) -> CelerityTracer:
    """Resolve the CelerityTracer from the DI container."""
    return await container.resolve(TRACER_TOKEN)
```

### Resource Package Integration

Resource factories accept an optional `tracer` parameter. Resource layers resolve the tracer from the DI container if available:

```python
# Pattern used in all resource layers (e.g., DatastoreLayer)
async def handle(self, context, next_handler):
    if not self._initialized:
        tracer = None
        if context.container.has(TRACER_TOKEN):
            tracer = await context.container.resolve(TRACER_TOKEN)

        client = await create_datastore_client(
            tracer=tracer,
            deploy_target=self._config.deploy_target,
        )
        # ... register in container
        self._initialized = True

    return await next_handler(context)


# Pattern used in provider implementations (e.g., DynamoDBDatastore)
class DynamoDBDatastore(Datastore):
    def __init__(self, client, table_name, tracer=None):
        self._tracer = tracer

    async def get_item(self, key, options=None):
        if self._tracer:
            return await self._tracer.with_span(
                "celerity.datastore.get_item",
                lambda span: self._do_get_item(key, options),
                attributes={"table": self._table_name},
            )
        return await self._do_get_item(key, options)
```

### Public Re-exports

```python
# celerity/telemetry/__init__.py
from celerity.telemetry.telemetry_layer import TelemetryLayer
from celerity.telemetry.logger import CelerityLoggerImpl, create_logger
from celerity.telemetry.request_context import ContextAwareLogger, get_request_logger
from celerity.telemetry.tracer import OTelTracer, OTelSpan
from celerity.telemetry.noop import NoopTracer, NoopSpan, NOOP_SPAN
from celerity.telemetry.helpers import get_logger, get_tracer
from celerity.telemetry.context import extract_trace_context
from celerity.telemetry.env import read_telemetry_env, TelemetryConfig

LOGGER_TOKEN = "CelerityLogger"
TRACER_TOKEN = "CelerityTracer"
```

## Design Decisions

### structlog for logging (Python equivalent of Pino)

**Decision:** Use `structlog` as the logging backend.

**Rationale:** structlog is the Python equivalent of Pino -- structured, high-performance, with JSON and human-readable output. It supports context binding (equivalent to Pino's `child()`), processor pipelines (for redaction, formatting), and integrates naturally with Python's stdlib `logging`. Unlike stdlib logging alone, structlog provides first-class structured output and context propagation.

### contextvars for request-scoped loggers (Python equivalent of AsyncLocalStorage)

**Decision:** Use `contextvars.ContextVar` (PEP 567) for request-scoped logger storage.

**Rationale:** `contextvars` is Python's native equivalent of Node.js `AsyncLocalStorage`. It's built into the language (since 3.7), natively understood by `asyncio`, and zero-overhead when not accessed. Each handler invocation gets its own context automatically -- no manual propagation needed.

### ContextAwareLogger for transparent request scoping

**Decision:** Register a `ContextAwareLogger` under `LOGGER_TOKEN` in the DI container. It delegates to the request-scoped logger during handler execution and falls back to the root logger elsewhere.

**Rationale:** Services injected with the logger via DI don't need to know whether they're running inside a request handler or during startup. The `ContextAwareLogger` transparently routes to the right logger. This matches the Node SDK pattern exactly.

### NoopTracer when tracing is disabled

**Decision:** When `CELERITY_TELEMETRY_ENABLED` is not `"true"`, use `NoopTracer` with `NOOP_SPAN` that have zero overhead.

**Rationale:** Resource providers and user code can always call `tracer.with_span()` without checking if tracing is enabled. The noop implementation ensures zero performance impact when tracing is off.

### OTel log bridge via structlog processor

**Decision:** Bridge structlog output to OpenTelemetry Logs API via a custom processor when tracing is enabled.

**Rationale:** This correlates logs with traces -- each log record gets the active span's `traceId` and `spanId`. The bridge is implemented as a structlog processor that emits to the OTel Logs API, matching the Node SDK's Pino-to-OTel stream bridge.

### Composite propagator: W3C + AWS X-Ray

**Decision:** Use `CompositePropagator` with both `W3CTraceContextPropagator` and `AWSXRayPropagator`.

**Rationale:** Celerity runs on AWS (primarily) and supports other clouds. W3C is the standard, X-Ray is required for AWS. The composite propagator tries both formats, matching the Node SDK.

### Optional telemetry dependency

**Decision:** The telemetry module is optional -- if `opentelemetry-api` and `opentelemetry-sdk` are not installed, the SDK works without telemetry. `TelemetryLayer` is dynamically loaded in `create_default_system_layers()`.

**Rationale:** Matches the Node SDK where `@celerity-sdk/telemetry` is an optional peer dependency. Applications that don't need tracing shouldn't pay the dependency cost.

## Implementation Notes

- `TelemetryLayer` is loaded FIRST in the system layer pipeline (before `ConfigLayer`, before resource layers) so that all subsequent layers and handlers have logging and tracing available
- The `_init_task` pattern in `TelemetryLayer.__init__` starts OTel initialization eagerly but doesn't block -- the first request `await`s it
- Dynamic log level refresh checks `ConfigService` for `CELERITY_LOG_LEVEL` on each request, allowing runtime level changes without restart
- `structlog` configuration uses `structlog.configure()` at logger creation time, not at import time
- The OTel log bridge should use `structlog.processors` to add `traceId`/`spanId` from the active span context
- Auto-instrumentations are loaded before any client libraries are imported to ensure monkey-patching works correctly
- For AWS X-Ray compatibility, use `opentelemetry-sdk-extension-aws` for `AwsXRayIdGenerator`
- **CLI compatibility:** The CLI (`celerity dev run`) forces `CELERITY_LOG_FORMAT=json` and parses JSON log lines from the SDK process. The CLI's parser (`apps/cli/internal/devlogs/parser.go`) expects JSON with `level`, `msg`, and `time` fields (Pino format). The Python SDK's JSON output must match this schema so the CLI can pretty-print Python SDK logs in the same unified pipeline as Rust runtime logs and Node SDK logs
- The CLI detects Python SDK JSON logs the same way it detects Pino JSON: by checking for `level` and `msg` fields. The structlog JSON renderer must use these field names (not `event` which is structlog's default -- configure via `structlog.dev.EventRenamer("msg")`)
- SDK debug logging (distinct from application-level telemetry): add `celerity.telemetry` logger namespace for OTel SDK init, layer lifecycle, logger creation, and auto-instrumentation loading. Controlled via `CELERITY_DEBUG=celerity.telemetry`. This uses Python's stdlib `logging` and is independent of the `structlog`-based application logger -- SDK debug logs are for troubleshooting the SDK itself, application logs are for developer use in handlers.

### Python-specific dependencies

| Dependency | Purpose |
|-----------|---------|
| `structlog` | Structured logging (Pino equivalent) |
| `opentelemetry-api` | OTel API (tracing, logging, context) |
| `opentelemetry-sdk` | OTel SDK (span processors, exporters) |
| `opentelemetry-exporter-otlp-proto-grpc` | OTLP gRPC exporter |
| `opentelemetry-sdk-extension-aws` | AWS X-Ray ID generator + propagator |
| `opentelemetry-propagator-aws-xray` | AWS X-Ray trace context propagation |
| `opentelemetry-instrumentation-aiohttp-client` | Auto-instrument aiohttp |
| `opentelemetry-instrumentation-urllib3` | Auto-instrument urllib3 (boto3) |
| `opentelemetry-instrumentation-aiobotocore` | Auto-instrument AWS SDK (optional) |
| `opentelemetry-instrumentation-redis` | Auto-instrument Redis (optional) |
| `opentelemetry-instrumentation-asyncpg` | Auto-instrument asyncpg (optional) |
| `opentelemetry-instrumentation-sqlalchemy` | Auto-instrument SQLAlchemy (optional) |

These should be included in a `[telemetry]` extra in `pyproject.toml`.

## Testing Strategy

### Test files

- `tests/test_logger.py` -- CelerityLoggerImpl, create_logger, output format
- `tests/test_tracer.py` -- OTelTracer, OTelSpan, NoopTracer
- `tests/test_request_context.py` -- contextvars scoping, ContextAwareLogger
- `tests/test_telemetry_layer.py` -- TelemetryLayer pipeline integration
- `tests/test_telemetry_env.py` -- read_telemetry_env, auto-detection
- `tests/test_instrumentations.py` -- auto-instrumentation loading

### Key test scenarios

**Logger:**
- `create_logger()` with JSON format outputs valid JSON to stdout (default)
- `create_logger()` with human format outputs readable colored output (opt-in)
- JSON output includes `level`, `msg`, `time`, `handlerName`, `requestId` fields compatible with CLI log parser
- `logger.child("orders")` adds `logger_name: "orders"` to all records
- `logger.with_context(request_id="abc")` binds context to all records
- Log level filtering: debug messages suppressed at info level
- Redaction: keys in `log_redact_keys` are replaced with `[REDACTED]`

**Tracer:**
- `OTelTracer.with_span()` creates span, calls fn, ends span on success
- `OTelTracer.with_span()` records error and re-raises on exception
- `NoopTracer.with_span()` calls fn without creating real span
- `NOOP_SPAN` methods are all no-ops

**Request context:**
- `set_request_logger()` then `get_request_logger()` returns same logger
- `get_request_logger()` returns `None` outside request context
- `ContextAwareLogger` delegates to request logger during handler, root logger outside
- Concurrent requests get independent loggers (contextvars isolation)

**TelemetryLayer:**
- Layer creates request-scoped logger with HTTP context (request_id, method, path)
- Layer creates request-scoped logger with consumer context (source, message_count)
- Layer extracts trace context from request and sets active OTel context
- Layer registers `LOGGER_TOKEN` and `TRACER_TOKEN` in DI container on first request
- Layer refreshes log level from ConfigService per request
- `dispose()` calls `shutdown_telemetry()`

**Configuration:**
- `read_telemetry_env()` reads all env vars with correct defaults
- Auto-detection: `CELERITY_PLATFORM=local` -> human format
- Auto-detection: `CELERITY_PLATFORM=aws` -> JSON format
- `CELERITY_TELEMETRY_ENABLED=true` enables tracing
- Missing env vars use sensible defaults

## Acceptance Criteria

- [ ] `CelerityLogger` ABC defined with `debug`, `info`, `warn`, `error`, `child`, `with_context`
- [ ] `CelerityTracer` ABC defined with `start_span`, `with_span`
- [ ] `CeleritySpan` ABC defined with `set_attribute`, `set_attributes`, `record_error`, `set_ok`, `end`
- [ ] `structlog`-based logger outputs JSON (production) and human-readable (local)
- [ ] Request-scoped loggers via `contextvars` with handler context (request_id, method, path, etc.)
- [ ] `ContextAwareLogger` transparently delegates to request-scoped or root logger
- [ ] `OTelTracer.with_span()` creates spans with error handling and lifecycle management
- [ ] `NoopTracer` has zero overhead when tracing is disabled
- [ ] `TelemetryLayer` integrates as first system layer in handler pipeline
- [ ] Trace context extracted from requests/events using W3C + AWS X-Ray propagation
- [ ] Log-to-OTel bridge correlates logs with traces (traceId/spanId)
- [ ] Auto-instrumentation loads available OTel instrumentations
- [ ] Dynamic log level refresh from ConfigService per request
- [ ] Resource layers pass tracer to factory functions for operation-level tracing
- [ ] `[telemetry]` extra in `pyproject.toml` includes all OTel dependencies
- [ ] Telemetry is fully optional -- SDK works without `[telemetry]` installed
