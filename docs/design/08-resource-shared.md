# Phase 8 (Shared): Resource Infrastructure

## Objective

Implement the shared infrastructure that all resource packages depend on: resource link resolution, config service integration, provider detection, deploy target resolution, and the common layer/token/decorator patterns.

## Dependencies

- Phase 4 (handler infrastructure, bootstrap)
- Phase 3 (DI container)

## Node SDK Reference

- `celerity-node-sdk/packages/common/src/tokens.ts` -- DI service tokens, resource token detection
- `celerity-node-sdk/packages/config/src/resource-links.ts` -- the Celerity CLI-generated resource links file parsing
- `celerity-node-sdk/packages/config/src/config-service.ts` -- ConfigService, ConfigNamespace
- `celerity-node-sdk/packages/config/src/config-layer.ts` -- ConfigLayer (system layer)
- `celerity-node-sdk/packages/config/src/env.ts` -- Platform, DeployTarget
- `celerity-node-sdk/packages/config/src/resolver.ts` -- Provider resolution

## Module Layout

```
src/celerity/
├── resources/
│   ├── __init__.py
│   ├── _common.py           # Resource links, provider detection, deploy target
│   └── _tokens.py           # Token factory, default token constants, isResourceLayerToken
└── config/
    ├── __init__.py
    ├── service.py            # ConfigService, ConfigNamespace
    ├── layer.py              # ConfigLayer (system layer)
    ├── backends/
    │   ├── __init__.py
    │   ├── types.py          # ConfigBackend ABC
    │   ├── empty.py          # EmptyConfigBackend
    │   ├── local.py          # LocalConfigBackend (reads from Valkey)
    │   └── aws/
    │       ├── __init__.py
    │       ├── parameter_store.py  # AwsParameterStoreBackend
    │       ├── secrets_manager.py  # AwsSecretsManagerBackend
    │       └── lambda_extension.py # AwsLambdaExtensionBackend
    └── decorators.py         # @Config parameter decorator, config_namespace_token()
```

## API Surface

### Resource Links

```python
# celerity/resources/_common.py

@dataclass
class ResourceLink:
    """A single resource link from the blueprint."""
    type: str           # "bucket", "queue", "cache", "datastore", "topic", "sqlDatabase"
    config_key: str     # Key for ConfigService lookup

def capture_resource_links() -> dict[str, ResourceLink]:
    """Parse the resource links file env var.

    The env var contains JSON mapping resource names to their type and config key:
    {
        "orders-db": {"type": "datastore", "configKey": "ordersDb"},
        "app-cache": {"type": "cache", "configKey": "appCache"}
    }

    Returns:
        Dict mapping resource name to ResourceLink.
    """

def get_links_of_type(
    links: dict[str, ResourceLink], resource_type: str,
) -> dict[str, str]:
    """Filter links to a specific type, returning {resourceName: configKey}."""

def get_resource_types(links: dict[str, ResourceLink]) -> set[str]:
    """Get the set of distinct resource types present in links."""
```

### Provider Detection & Deploy Target

```python
# celerity/resources/_common.py

type Platform = str
"""One of "aws", "gcp", "azure", "local", "other"."""

type DeployTarget = str
"""One of "functions" or "runtime"."""

def detect_platform() -> Platform:
    """Read CELERITY_PLATFORM env var. Defaults to "other"."""

def detect_deploy_target() -> DeployTarget:
    """Detect deploy target.
    CELERITY_RUNTIME present -> "runtime", absent -> "functions".
    """
```

### Token Conventions

```python
# celerity/resources/_tokens.py

def resource_token(resource_type: str, resource_name: str) -> str:
    """Create a per-resource DI token.
    e.g., resource_token("cache", "app-cache") -> "celerity:cache:app-cache"
    """
    return f"celerity:{resource_type}:{resource_name}"

def default_token(resource_type: str) -> str:
    """Create a default DI token for a resource type.
    e.g., default_token("cache") -> "celerity:cache:default"
    """
    return f"celerity:{resource_type}:default"

RESOURCE_TOKEN_PREFIXES = [
    "celerity:config:",
    "celerity:datastore:",
    "celerity:bucket:",
    "celerity:cache:",
    "celerity:queue:",
    "celerity:topic:",
    "celerity:sqlDatabase:",
]

def is_resource_layer_token(token: Any) -> bool:
    """Check if a token is a resource layer token.
    Used by the CLI validator and runtime to skip tokens
    that will be lazily registered by system layers.
    """
```

### ConfigService

```python
# celerity/config/service.py

class ConfigNamespace(ABC):
    """A namespace within the config store."""
    @abstractmethod
    async def get(self, key: str) -> str | None: ...
    @abstractmethod
    async def get_or_throw(self, key: str) -> str: ...
    @abstractmethod
    async def get_all(self) -> dict[str, str]: ...

class ConfigService(ABC):
    """Provides access to named configuration namespaces.

    The "resources" namespace contains deploy-time infrastructure
    identifiers (host, port, etc.) for all resources.
    """
    @abstractmethod
    def namespace(self, name: str) -> ConfigNamespace: ...

RESOURCE_CONFIG_NAMESPACE = "resources"
CONFIG_SERVICE_TOKEN = "ConfigService"
```

### ConfigLayer

```python
# celerity/config/layer.py

class ConfigLayer(CelerityLayer):
    """System layer that initialises ConfigService.

    Reads config store settings from environment:
    - CELERITY_CONFIG_STORE_ID -- single namespace store ID
    - CELERITY_CONFIG_STORE_KIND -- "parameter-store" or "secrets-manager"
    - CELERITY_RUNTIME -- present = runtime, absent = functions

    Registers ConfigService in the DI container under CONFIG_SERVICE_TOKEN.
    Runs once (idempotent init).
    """
```

### Common Resource Layer Pattern

Every resource layer follows this template:

```python
class FooLayer(CelerityLayer):
    """System layer for Foo resources."""

    def __init__(self) -> None:
        self._initialized = False
        self._client: FooClient | None = None

    async def handle(self, context: Any, next_handler: Any) -> Any:
        if not self._initialized:
            await self._init(context.container)
            self._initialized = True
        return await next_handler()

    async def _init(self, container: ServiceContainer) -> None:
        # 1. Create the underlying client
        self._client = await create_foo_client(...)
        container.register_value("FooClient", self._client)

        # 2. Discover resource links
        links = capture_resource_links()
        foo_links = get_links_of_type(links, "foo")
        if not foo_links:
            return

        # 3. Resolve config and register per-resource tokens
        config_service = await container.resolve(CONFIG_SERVICE_TOKEN)
        resource_config = config_service.namespace(RESOURCE_CONFIG_NAMESPACE)

        for resource_name, config_key in foo_links.items():
            actual_name = await resource_config.get_or_throw(config_key)
            handle = self._client.foo(actual_name)
            container.register_value(
                resource_token("foo", resource_name), handle,
            )

        # 4. Default token if exactly one resource
        if len(foo_links) == 1:
            only_name = next(iter(foo_links))
            only_token = resource_token("foo", only_name)
            default = await container.resolve(only_token)
            container.register_value(default_token("foo"), default)

    async def dispose(self) -> None:
        if self._client:
            await self._client.close()

    def supports(self, handler_type: str) -> bool:
        return True  # runs for all handler types
```

### System Layer Orchestration

The existing `create_default_system_layers()` in `celerity/layers/system.py` must be extended to dynamically load resource layers based on the Celerity CLI-generated resource links file. This matches the Node SDK's `createDefaultSystemLayers()` pattern.

```python
# celerity/layers/system.py

RESOURCE_LAYER_MAP: dict[str, tuple[str, str]] = {
    "datastore": ("celerity.resources.datastore.layer", "DatastoreLayer"),
    "bucket": ("celerity.resources.bucket.layer", "ObjectStorageLayer"),
    "queue": ("celerity.resources.queue.layer", "QueueLayer"),
    "topic": ("celerity.resources.topic.layer", "TopicLayer"),
    "cache": ("celerity.resources.cache.layer", "CacheLayer"),
    "sqlDatabase": ("celerity.resources.sql_database.layer", "SqlDatabaseLayer"),
}


async def create_default_system_layers() -> list[Any]:
    """Create the default system layers.

    Layer order:

    1. TelemetryLayer (optional -- if celerity-sdk[telemetry] installed)
    2. ConfigLayer (always -- resource layers depend on it)
    3. Resource layers (driven by the resource links file)

    Resource layers are loaded dynamically: only packages for resource
    types present in the links are imported. If a resource package is
    not installed (e.g., celerity-sdk[resources] not in dependencies),
    the layer is silently skipped.
    """
    layers: list[Any] = []

    # 1. Telemetry (optional)
    try:
        from celerity.telemetry.telemetry_layer import TelemetryLayer
        layers.append(TelemetryLayer())
    except ImportError:
        pass

    # 2. Config (always -- resource layers read config from it)
    from celerity.config.layer import ConfigLayer
    layers.append(ConfigLayer())

    # 3. Resource layers (driven by the resource links file)
    from celerity.resources._common import capture_resource_links, get_resource_types
    links = capture_resource_links()
    resource_types = get_resource_types(links)

    for resource_type in resource_types:
        entry = RESOURCE_LAYER_MAP.get(resource_type)
        if entry is None:
            continue

        module_path, class_name = entry
        try:
            import importlib
            mod = importlib.import_module(module_path)
            layer_class = getattr(mod, class_name)
            layers.append(layer_class())
        except (ImportError, AttributeError):
            logger.debug(
                "Resource layer %s not available (install the resource package)",
                class_name,
            )

    return layers
```

**Key points:**
- ConfigLayer runs BEFORE resource layers because resource layers resolve config keys from ConfigService
- Resource layers are only loaded for types present in the Celerity CLI-generated resource links file — if your app only uses cache and datastore, only CacheLayer and DatastoreLayer are loaded
- Missing packages are silently skipped — `celerity-sdk[resources]` is an optional dependency
- The layer order ensures TelemetryLayer wraps everything, ConfigLayer initializes config, then resource layers register their DI tokens

### Common Parameter Type / Helper Pattern

Every resource package provides three access methods in a `params.py` file. Resource parameter types use `Annotated[ConcreteType, Marker]` (PEP 593) to provide both **type safety** (autocomplete for the concrete type) and **DI metadata** (the marker carries the resource type and optional name).

```python
# Per resource package: params.py

from typing import Annotated
from celerity.resources._tokens import default_token, resource_token

# --- Marker class (carries DI metadata) ---

class CacheParam:
    """DI marker for cache injection. Used inside Annotated[...]."""
    resource_type: str = "cache"

    def __init__(self, name: str | None = None) -> None:
        self.resource_name = name

# --- Token factories ---

def cache_token(resource_name: str) -> str:
    return resource_token("cache", resource_name)

DEFAULT_CACHE_TOKEN = default_token("cache")

# --- Default alias (what developers import for the common case) ---

CacheResource = Annotated[Cache, CacheParam()]
"""Default cache — type checker sees Cache, DI resolves via celerity:cache:default."""

# --- Programmatic helper (non-DI) ---

async def get_cache(
    container: ServiceContainer, resource_name: str | None = None,
) -> Cache:
    """Resolve a Cache handle from the container without DI."""
    token = cache_token(resource_name) if resource_name else DEFAULT_CACHE_TOKEN
    result: Cache = await container.resolve(token)
    return result
```

**Named resources:** Developers create their own aliases using ``Annotated`` directly:

```python
from typing import Annotated
from celerity.resources.cache import Cache, CacheParam

SessionCache = Annotated[Cache, CacheParam("session")]
```

### How `Annotated` Resource Types Work

The `Annotated[Cache, CacheParam()]` type carries two pieces of information:

1. **`Cache`** — the concrete type, visible to type checkers for autocomplete and type safety
2. **`CacheParam()`** — a marker with `resource_type` and optional `resource_name`, used by the DI resolver

The DI dependency resolver (`di/dependency_tokens.py`) extracts markers from `Annotated` types:

```python
# di/dependency_tokens.py (within get_class_dependency_tokens)

if get_origin(hint) is Annotated:
    args = get_args(hint)
    # Check for @inject marker first
    inject_marker = next((a for a in args[1:] if isinstance(a, _InjectMarker)), None)
    if inject_marker is not None:
        tokens.append(inject_marker.token)
    else:
        # Check for resource param marker (CacheParam, ConfigParam, etc.)
        resource_marker = next(
            (a for a in args[1:] if hasattr(a, "resource_type")), None,
        )
        if resource_marker is not None:
            tokens.append(resolve_marker_token(resource_marker))
        else:
            tokens.append(args[0])
    continue
```

```python
# resources/_tokens.py

def resolve_marker_token(marker: Any) -> str:
    """Resolve a DI token from a resource marker instance.

    CacheParam()            -> "celerity:cache:default"
    CacheParam("session")   -> "celerity:cache:session"
    ConfigParam("appConfig") -> "celerity:config:appConfig"
    """
    resource_type = marker.resource_type
    resource_name = getattr(marker, "resource_name", None)
    if resource_name:
        return resource_token(resource_type, resource_name)
    return default_token(resource_type)
```

### Three Access Patterns (Cache Example)

Every resource follows the same three patterns:

```python
from typing import Annotated
from celerity.resources.cache import Cache, CacheParam, CacheResource, get_cache

# 1. Handler parameter injection — type checker knows this is Cache
@get("/data")
async def get_data(self, cache: CacheResource) -> HttpResponse:
    value = await cache.get("key")  # ✓ autocomplete for Cache methods

# 2. Constructor injection (DI) — type-safe, same syntax
@injectable()
class DataService:
    def __init__(self, cache: CacheResource) -> None:
        self.cache = cache  # type checker: Cache ✓

# Named resource (when multiple caches exist):
SessionCache = Annotated[Cache, CacheParam("session")]

@injectable()
class SessionService:
    def __init__(self, cache: SessionCache) -> None:
        self.cache = cache  # type checker: Cache ✓

# 3. Programmatic helper (non-DI)
cache = await get_cache(container)
named = await get_cache(container, "session")
```

### Handler-Only Parameter Types

The existing handler parameter types (`Body[T]`, `Query[T]`, `Param[T]`, `Auth`, `Token`, etc.) are **not** affected by this change. They serve a different purpose — extracting values from the request context, not DI resolution. They continue to use the `__celerity_param__` / `_AnnotatedParam` mechanism which is appropriate for their use case (schema validation, not type-safe DI injection).

## Design Decisions

### `Annotated[Type, Marker]` for resource injection (PEP 593)

**Decision:** Resource parameter types use `Annotated[ConcreteType, Marker]` to carry both the concrete type (for type checkers) and DI metadata (for the resolver).

**Rationale:** This is the established Python pattern for type-level metadata (used by FastAPI's `Annotated[str, Query()]`, `dataclasses.field`, etc.). The concrete type gives full autocomplete and type safety — `cache: CacheResource` tells the type checker the value is `Cache`, not an opaque marker. The marker tells the DI resolver which token to use.

### Pre-built default aliases, raw `Annotated` for named resources

**Decision:** Each resource package exports a pre-built `Annotated` alias for the common single-resource case (e.g. `CacheResource = Annotated[Cache, CacheParam()]`). For named resources, developers write `Annotated[Cache, CacheParam("session")]` directly.

**Rationale:** Most applications have one cache, one database, etc. The default alias is a single import. For the less common multi-resource case, the raw `Annotated` form is more informative than a helper function — you can see both the concrete type and the marker. No `named_*()` wrapper needed.

### Parameter types, not decorators

**Decision:** Resource injection types live in `params.py`, not `decorators.py`. They are called "parameter types" not "decorators".

**Rationale:** In the Node SDK, `@Cache()`, `@Datastore()` etc. are TypeScript parameter decorators that use `reflect-metadata`. In Python, these are type annotations using `Annotated` (PEP 593). The naming reflects the Python idiom.

### Idempotent layer init

**Decision:** Every resource layer initializes once on first request, guarded by an `_initialized` flag.

**Rationale:** Layers run on every request but resource setup (connection pools, credential resolution) should happen once. The flag makes init idempotent — safe even if called concurrently from multiple handlers.

### Default token for single-resource convenience

**Decision:** When exactly one resource of a type exists, register it under both its named token and the default token.

**Rationale:** Most applications have one cache, one database, etc. The default alias (e.g. `CacheResource`) resolves to the default token. Applications with multiple resources use `Annotated[Cache, CacheParam("name")]` directly.

### ConfigService as system layer dependency

**Decision:** Resource layers depend on ConfigService (registered by ConfigLayer). ConfigLayer runs first in the system layer pipeline.

**Rationale:** Resource configuration (host, port, credentials) is stored in the config store (AWS Parameter Store, Secrets Manager, etc.). The ConfigLayer makes it available before resource layers run.

### Programmatic helpers for non-DI access

**Decision:** Every resource package provides `get_<resource>()` async helper functions that resolve from the container without DI injection.

**Rationale:** Not all code runs in a DI-injected context. Middleware, utility functions, and setup code need programmatic access to resources. The helpers provide a typed, convenient API: `cache = await get_cache(container, "my-cache")`.

## Testing Strategy

### Test files

- `tests/test_resource_common.py` -- `capture_resource_links`, `get_links_of_type`, `get_resource_types`, tokens, platform detection
- `tests/test_config_service.py` -- ConfigService, ConfigNamespace
- `tests/test_config_layer.py` -- ConfigLayer init, namespace registration, DI token registration
- `tests/integration/test_config_local_backend.py` -- LocalConfigBackend against Valkey
- `tests/integration/test_config_aws_backends.py` -- ParameterStore + SecretsManager against LocalStack
- `tests/integration/test_config_layer_integration.py` -- Full ConfigLayer against real backends

### Key test scenarios

**Resource links:**
- Parse valid JSON with multiple resource types
- Empty/missing env var returns empty dict
- `get_links_of_type` filters correctly
- `get_resource_types` returns distinct set

**Tokens and markers:**
- `resource_token("cache", "app")` -> `"celerity:cache:app"`
- `resolve_marker_token(CacheParam())` -> `"celerity:cache:default"`
- `resolve_marker_token(CacheParam("session"))` -> `"celerity:cache:session"`
- `is_resource_layer_token` matches known prefixes, rejects user tokens

**Constructor injection (Annotated):**
- `get_class_dependency_tokens(ServiceWithCacheResource)` extracts `CacheParam()` from `Annotated[Cache, CacheParam()]` -> `"celerity:cache:default"`
- `get_class_dependency_tokens(ServiceWithNamedCache)` extracts `CacheParam("session")` from `Annotated[Cache, CacheParam("session")]` -> `"celerity:cache:session"`
- `get_class_dependency_tokens(ServiceWithConfig)` extracts `ConfigParam("appConfig")` -> `"celerity:config:appConfig"`

**Config layer:**
- Registers ConfigService on first request
- Registers each namespace under its own DI token (`celerity:config:<name>`)
- Idempotent (second request doesn't re-register)
- Single namespace from `CELERITY_CONFIG_STORE_ID`
- Multiple namespaces from `CELERITY_CONFIG_<NS>_STORE_ID` pattern

**Integration (Docker):**
- LocalConfigBackend fetches JSON from Valkey
- AwsParameterStoreBackend fetches params from LocalStack SSM
- AwsSecretsManagerBackend fetches secrets from LocalStack
- Full ConfigLayer loads config from real backends

## Acceptance Criteria

- [x] `capture_resource_links()` parses the Celerity CLI-generated resource links file JSON
- [x] `get_links_of_type()` and `get_resource_types()` filter correctly
- [x] `detect_platform()` reads `CELERITY_PLATFORM` with default
- [x] `detect_deploy_target()` detects functions vs runtime
- [x] Token factories produce correct string tokens
- [ ] `resolve_marker_token()` converts `Annotated` resource markers to DI tokens
- [x] `is_resource_layer_token()` identifies resource tokens
- [ ] `Annotated[Cache, CacheParam()]` works in constructor injection via `get_class_dependency_tokens()`
- [ ] `Annotated[Cache, CacheParam("name")]` resolves to named token
- [ ] `CacheResource` alias provides type-safe `Cache` autocomplete
- [ ] `Annotated[Cache, CacheParam("name")]` creates type-safe named alias
- [x] ConfigService provides namespaced config access
- [x] ConfigLayer runs once, registers ConfigService + namespace tokens in DI
- [ ] Config param type uses `Annotated[ConfigNamespace, ConfigParam("name")]`
- [x] `get_config_service()` and `get_config_namespace()` programmatic helpers
- [x] `create_default_system_layers()` loads ConfigLayer + dynamic resource layers
- [x] Integration tests pass against Valkey and LocalStack
