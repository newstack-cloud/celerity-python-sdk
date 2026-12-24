# Phase 3: DI Container and Module Graph

## Objective

Implement the dependency injection container and module graph system that resolves class dependencies via type hints, manages provider lifecycle, and builds the module dependency tree from `@module` metadata. This is the runtime backbone that connects decorated classes to live instances.

## Dependencies

- Phase 1 (types, metadata) must be complete
- Phase 2 (decorators) must be complete -- `@injectable`, `@inject`, `@module` metadata is consumed here

## Node SDK Reference

- `celerity-node-sdk/packages/core/src/di/container.ts` -- Container class, provider types, circular detection
- `celerity-node-sdk/packages/core/src/di/tokens.ts` -- DI token constants
- `celerity-node-sdk/packages/core/src/bootstrap/module-graph.ts` -- Module graph building and registration

## Python Architecture

### Module Layout

```
src/celerity/
├── di/
│   ├── __init__.py              # Re-exports Container, get_class_dependency_tokens
│   ├── container.py             # Container class
│   ├── tokens.py                # APP_CONFIG, RUNTIME_APP DI token constants
│   └── dependency_tokens.py     # get_class_dependency_tokens()
└── bootstrap/
    ├── __init__.py
    └── module_graph.py          # build_module_graph, register_module_graph, walk_module_graph
```

## API Surface

### `celerity/di/container.py`

```python
import inspect
import logging
from typing import Any, get_type_hints, Annotated, get_origin, get_args

logger = logging.getLogger("celerity.di")

CLOSE_METHODS = ("close", "end", "quit", "disconnect", "destroy", "aclose")


class Container:
    """Async DI container with singleton scope and lifecycle management.

    Resolves dependencies via:
    - Class providers: ClassProvider(use_class=Type)
    - Factory providers: FactoryProvider(use_factory=callable, inject=[tokens])
    - Value providers: ValueProvider(use_value=value)
    - Auto-resolution: @injectable() classes resolved via type hints
    """

    def __init__(self) -> None:
        self._providers: dict[Any, Any] = {}      # token -> Provider
        self._instances: dict[Any, Any] = {}       # token -> singleton instance
        self._resolving: set[Any] = set()          # circular detection
        self._close_stack: list[tuple[Any, Any]] = []  # [(token, close_fn)]
        self._tracked: set[Any] = set()

    def register(self, token: Any, provider: Any) -> None:
        """Register a provider (class, factory, or value)."""
        self._providers[token] = provider

    def register_class(self, target: type) -> None:
        """Register a class as its own provider."""
        self._providers[target] = ClassProvider(use_class=target)

    def register_value(self, token: Any, value: Any) -> None:
        """Register a pre-built value."""
        self._instances[token] = value
        self._track_closeable(token, value)

    async def resolve(self, token: Any) -> Any:
        """Resolve a dependency by token. Returns cached singleton if available."""
        if token in self._instances:
            return self._instances[token]

        if token in self._resolving:
            path = " -> ".join(
                t.__name__ if isinstance(t, type) else str(t)
                for t in [*self._resolving, token]
            )
            raise RuntimeError(f"Circular dependency detected: {path}")

        self._resolving.add(token)
        try:
            provider = self._providers.get(token)
            if provider is None:
                if isinstance(token, type):
                    return await self._construct_class(token)
                raise RuntimeError(f"No provider registered for {_token_str(token)}.")

            instance = await self._create_from_provider(provider)
            self._instances[token] = instance
            if not isinstance(provider, ValueProvider):
                self._track_closeable(token, instance)
            return instance
        finally:
            self._resolving.discard(token)

    async def resolve_class(self, target: type) -> Any:
        """Convenience: resolve a class token."""
        return await self.resolve(target)

    def has(self, token: Any) -> bool:
        """Check if a token has a provider or cached instance."""
        return token in self._instances or token in self._providers

    def get_dependencies(self, token: Any) -> set[Any]:
        """Get direct dependency tokens for a provider."""
        provider = self._providers.get(token)
        if provider is None:
            if isinstance(token, type):
                return set(get_class_dependency_tokens(token))
            return set()
        if isinstance(provider, ClassProvider):
            return set(get_class_dependency_tokens(provider.use_class))
        if isinstance(provider, FactoryProvider):
            return set(provider.inject or [])
        return set()

    async def close_all(self) -> None:
        """Close all tracked resources in reverse registration order."""
        for token, close_fn in reversed(self._close_stack):
            try:
                result = close_fn()
                if inspect.isawaitable(result):
                    await result
            except Exception:
                logger.exception(f"Error closing {_token_str(token)}")
        self._close_stack.clear()
        self._tracked.clear()

    def validate_dependencies(self) -> None:
        """Validate all registered providers can be resolved (no missing deps)."""
        visited: set[Any] = set()
        path: list[Any] = []

        def check(token: Any) -> None:
            if token in visited:
                return
            if token in path:
                cycle = " -> ".join(_token_str(t) for t in [*path, token])
                raise RuntimeError(f"Circular dependency: {cycle}")
            path.append(token)
            for dep in self.get_dependencies(token):
                if not self.has(dep) and not isinstance(dep, type):
                    raise RuntimeError(
                        f"Missing provider for {_token_str(dep)}, "
                        f"required by {_token_str(token)}"
                    )
                check(dep)
            path.pop()
            visited.add(token)

        for token in self._providers:
            check(token)

    # -- Private --

    async def _construct_class(self, target: type) -> Any:
        if target in self._instances:
            return self._instances[target]

        is_injectable = get_metadata(target, INJECTABLE) is True
        init = target.__init__
        sig = inspect.signature(init)
        params = [p for p in sig.parameters.values() if p.name != "self"]

        if not is_injectable and len(params) > 0:
            raise RuntimeError(
                f"Class {target.__name__} has constructor parameters but is not "
                f"decorated with @injectable(). Add @injectable() to enable DI."
            )

        dep_tokens = get_class_dependency_tokens(target)
        deps = [await self.resolve(t) for t in dep_tokens]

        instance = target(*deps)
        self._instances[target] = instance
        self._track_closeable(target, instance)
        return instance

    async def _create_from_provider(self, provider: Any) -> Any:
        if isinstance(provider, ValueProvider):
            return provider.use_value
        if isinstance(provider, ClassProvider):
            return await self._construct_class(provider.use_class)
        if isinstance(provider, FactoryProvider):
            inject = provider.inject or []
            deps = [await self.resolve(t) for t in inject]
            result = provider.use_factory(*deps)
            if inspect.isawaitable(result):
                result = await result
            return result
        raise RuntimeError("Invalid provider configuration")

    def _track_closeable(self, token: Any, value: Any, on_close=None) -> None:
        if token in self._tracked:
            return
        if on_close:
            self._close_stack.append((token, lambda: on_close(value)))
            self._tracked.add(token)
            return
        close_fn = _detect_close_method(value)
        if close_fn:
            self._close_stack.append((token, close_fn))
            self._tracked.add(token)


# -- Module-level helpers --

def get_class_dependency_tokens(target: type) -> list[Any]:
    """Extract constructor dependency tokens from type hints.

    Handles:
    - Plain type hints: def __init__(self, db: DatabaseClient) -> token = DatabaseClient
    - Annotated with Inject: Annotated[DatabaseClient, Inject(DB_TOKEN)] -> token = DB_TOKEN
    - Class-level @inject override: {0: DB_TOKEN} -> token = DB_TOKEN for index 0
    """
    init = target.__init__
    if init is object.__init__:
        return []

    try:
        hints = get_type_hints(init, include_extras=True)
    except Exception:
        return []

    sig = inspect.signature(init)
    params = [p for p in sig.parameters.values() if p.name != "self"]

    inject_overrides: dict[int, Any] = get_metadata(target, INJECT) or {}

    tokens = []
    for i, param in enumerate(params):
        # Class-level @inject override takes priority
        if i in inject_overrides:
            tokens.append(inject_overrides[i])
            continue

        hint = hints.get(param.name)
        if hint is None:
            continue

        # Check for Annotated[Type, Inject(token)]
        if get_origin(hint) is Annotated:
            args = get_args(hint)
            for arg in args[1:]:
                if isinstance(arg, _InjectMarker):
                    tokens.append(arg.token)
                    break
            else:
                tokens.append(args[0])
            continue

        tokens.append(hint)

    return tokens


def _token_str(token: Any) -> str:
    if isinstance(token, type):
        return token.__name__
    return str(token)

def _detect_close_method(value: Any):
    if not isinstance(value, object):
        return None
    for method_name in CLOSE_METHODS:
        method = getattr(value, method_name, None)
        if callable(method):
            return method
    return None
```

### `celerity/di/tokens.py`

```python
"""Well-known DI token constants."""

APP_CONFIG = "celerity:app-config"
RUNTIME_APP = "celerity:runtime-app"
```

### `celerity/bootstrap/module_graph.py`

```python
import logging
from celerity.metadata.keys import MODULE, get_metadata
from celerity.types.module import ModuleMetadata
from celerity.di.container import Container

logger = logging.getLogger("celerity.bootstrap")

type ModuleNode = dict  # See structure below
type ModuleGraph = dict[type, ModuleNode]


def build_module_graph(root_module: type) -> ModuleGraph:
    """Walk the module tree depth-first, collecting metadata.

    Detects circular imports and raises RuntimeError.

    Returns a dict mapping each module class to its ModuleNode:
    {
        "module_class": type,
        "own_tokens": set[Any],
        "exports": set[Any],
        "imports": list[type],
        "controllers": list[type],
        "function_handlers": list[FunctionHandlerDefinition],
        "guards": list[type | GuardDefinition],
        "providers": list[Any],
        "layers": list[Any],
    }
    """
    graph: ModuleGraph = {}
    resolving: set[type] = set()

    def walk(module_class: type, import_chain: list[type]) -> None:
        if module_class in graph:
            return

        if module_class in resolving:
            cycle = " -> ".join(m.__name__ for m in [*import_chain, module_class])
            raise RuntimeError(f"Circular module import detected: {cycle}")

        resolving.add(module_class)
        metadata: ModuleMetadata | None = get_metadata(module_class, MODULE)

        if metadata is None:
            resolving.discard(module_class)
            graph[module_class] = _empty_node(module_class)
            return

        # Recurse into imports first (depth-first)
        for imported in metadata.imports or []:
            walk(imported, [*import_chain, module_class])

        # Collect own tokens
        own_tokens: set = set()
        for provider in metadata.providers or []:
            if isinstance(provider, type):
                own_tokens.add(provider)
            else:
                own_tokens.add(provider.provide)

        for controller in metadata.controllers or []:
            own_tokens.add(controller)

        for guard in metadata.guards or []:
            if isinstance(guard, type):
                own_tokens.add(guard)

        resolving.discard(module_class)
        graph[module_class] = {
            "module_class": module_class,
            "own_tokens": own_tokens,
            "exports": set(metadata.exports or []),
            "imports": metadata.imports or [],
            "controllers": metadata.controllers or [],
            "function_handlers": metadata.function_handlers or [],
            "guards": metadata.guards or [],
            "providers": metadata.providers or [],
        }

    walk(root_module, [])
    return graph


def register_module_graph(graph: ModuleGraph, container: Container) -> None:
    """Register all providers from the module graph into the DI container."""
    for node in graph.values():
        for provider in node["providers"]:
            if isinstance(provider, type):
                container.register_class(provider)
            else:
                container.register(provider.provide, provider)

        for controller in node["controllers"]:
            if not container.has(controller):
                container.register_class(controller)

        for guard in node["guards"]:
            if isinstance(guard, type) and not container.has(guard):
                container.register_class(guard)


def walk_module_graph(root_module: type, container: Container) -> ModuleGraph:
    """Build module graph + register providers in one call."""
    graph = build_module_graph(root_module)
    register_module_graph(graph, container)
    return graph


def _empty_node(module_class: type) -> ModuleNode:
    return {
        "module_class": module_class,
        "own_tokens": set(),
        "exports": set(),
        "imports": [],
        "controllers": [],
        "function_handlers": [],
        "guards": [],
        "providers": [],
    }
```

## Design Decisions

### Singleton scope by default

**Decision:** All resolved dependencies are singletons (cached after first resolution).

**Rationale:** Matches the Node SDK behavior. Most services (database clients, HTTP clients, caches) should be shared across requests. Request-scoped data is handled through the `HandlerMetadataStore` context, not through DI scope.

### Type hints for DI resolution

**Decision:** Use `typing.get_type_hints(target.__init__, include_extras=True)` to extract constructor parameter types as DI tokens.

**Rationale:** This is Python's idiomatic equivalent of TypeScript's `emitDecoratorMetadata` + `Reflect.getMetadata("design:paramtypes")`. Type hints are already used for type checking and documentation, so reusing them for DI is natural. The `include_extras=True` flag preserves `Annotated` wrappers for `@inject` markers.

### `from __future__ import annotations` handling

**Decision:** Use `get_type_hints()` which evaluates string annotations into actual types, rather than inspecting `__annotations__` directly.

**Rationale:** When `from __future__ import annotations` is used (or in Python 3.14+), all annotations are strings. `get_type_hints()` resolves them against the module's namespace, giving us actual type objects for DI resolution. This is a critical difference from reading `__annotations__` directly.

### Auto-close lifecycle

**Decision:** Detect `close`, `aclose`, `end`, `quit`, `disconnect`, `destroy` methods on resolved instances and call them in reverse order during `close_all()`.

**Rationale:** Matches the Node SDK pattern. Resources like database connections, HTTP clients, and cache clients typically have cleanup methods. Auto-detection avoids requiring explicit `on_close` callbacks for every provider.

### Module graph as dict, not a class

**Decision:** `ModuleGraph` is a `dict[type, ModuleNode]` where `ModuleNode` is a plain dict.

**Rationale:** Keeps the implementation simple and directly portable from the Node SDK. A class wrapper could be added later if needed, but the dict is sufficient for the module graph's lifecycle (build once, iterate, register).

## Implementation Notes

- `Container.resolve()` is `async` because factory providers may return awaitables
- `_resolving` set tracks in-flight resolutions for circular detection -- it's NOT the same as `_instances`
- `close_all()` swallows exceptions per-resource to ensure all resources get cleanup attempts
- `validate_dependencies()` can be called after registration to fail-fast on missing providers
- `register_value()` stores directly in `_instances` (not `_providers`) since the value is already resolved
- The module graph `walk()` function uses a `resolving` set separate from the `graph` dict to handle the case where a module is imported by multiple paths (only visited once, but circular detection works)

## Testing Strategy

### Test files

- `tests/test_container.py` -- Container class
- `tests/test_dependency_tokens.py` -- `get_class_dependency_tokens`
- `tests/test_module_graph.py` -- Module graph building and registration

### Test cases

**Container - basic resolution:**
- Register class provider, resolve returns instance
- Register value provider, resolve returns value
- Register factory provider, resolve calls factory with injected deps
- Resolve same token twice returns same singleton instance
- `has()` returns `True` for registered tokens, `False` for unknown

**Container - constructor injection:**
- `@injectable()` class with type-hint deps resolves all deps
- Class without `@injectable()` and no constructor params resolves fine
- Class without `@injectable()` with constructor params raises `RuntimeError`

**Container - circular detection:**
- A depends on B, B depends on A -> `RuntimeError` with readable path
- A depends on B, B depends on C, C depends on A -> three-step cycle detected

**Container - Inject overrides:**
- `@inject({0: "custom_token"})` overrides first parameter
- `Annotated[Type, Inject("custom_token")]` resolves via custom token

**Container - lifecycle:**
- Instance with `close()` method is auto-tracked
- Instance with `aclose()` async method is auto-tracked
- `close_all()` calls close methods in reverse registration order
- `close_all()` doesn't fail if one close throws

**Container - factory providers:**
- Sync factory returns value
- Async factory is awaited
- Factory with `inject` parameter gets dependencies
- Factory with `on_close` callback is registered for cleanup

**Container - validate_dependencies:**
- Valid graph passes
- Missing provider raises `RuntimeError`
- Circular dependency raises `RuntimeError`

**Module graph - building:**
- Single module with controllers and providers -> correct node
- Nested imports: A imports B imports C -> all three in graph
- Module without `@module` decorator -> empty node
- Circular import A <-> B raises `RuntimeError`

**Module graph - registration:**
- Class providers registered via `register_class`
- Dict providers registered via `register(token, provider)`
- Controllers auto-registered if not already present
- Guards auto-registered if not already present

**Module graph - walk_module_graph:**
- Combined build + register works end-to-end
- Container has all expected tokens after walk

**get_class_dependency_tokens:**
- Class with `def __init__(self, a: TypeA, b: TypeB)` -> `[TypeA, TypeB]`
- Class with `Annotated[TypeA, Inject("token")]` -> `["token"]`
- Class with `@inject({0: "token"})` -> `["token"]` for index 0
- Class with no `__init__` -> `[]`
- Class with `object.__init__` -> `[]`

## Acceptance Criteria

- [ ] `Container.resolve(token)` constructs and caches singleton instances
- [ ] Circular dependency raises `RuntimeError` with human-readable cycle path
- [ ] Factory providers with injected dependencies work
- [ ] Async factory providers are properly awaited
- [ ] `close_all()` disposes resources in reverse registration order
- [ ] `close_all()` handles exceptions gracefully (doesn't abort on first error)
- [ ] `get_class_dependency_tokens()` resolves plain type hints, `Annotated`, and `@inject` overrides
- [ ] `build_module_graph()` correctly walks nested imports depth-first
- [ ] Circular module imports are detected with readable error
- [ ] `register_module_graph()` registers all providers, controllers, and guards
- [ ] `validate_dependencies()` fails fast on missing providers
- [ ] All code passes `mypy --strict`
