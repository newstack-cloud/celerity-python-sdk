# Phase 5: Handler Manifest Extraction CLI

## Objective

Implement the `celerity-extract` CLI command that the Go CLI invokes to produce a Handler Manifest JSON. This command imports the user's app module, reads decorator metadata without instantiating anything, and serializes the manifest to stdout. This phase can begin after Phase 2 (decorators) since it only needs metadata reading, not DI or pipeline execution.

## Dependencies

- Phase 1 (types, metadata) must be complete
- Phase 2 (decorators) must be complete
- Does NOT depend on Phase 3 (DI) or Phase 4 (handler infrastructure)

## Node SDK Reference

- `celerity-node-sdk/packages/cli/src/extract/cli.ts` -- CLI entry point
- `celerity-node-sdk/packages/cli/src/extract/metadata-app.ts` -- Module graph walker
- `celerity-node-sdk/packages/cli/src/extract/serializer.ts` -- Manifest serializer
- `celerity-node-sdk/packages/cli/src/extract/types.ts` -- Manifest types
- `celerity/apps/cli/internal/preprocess/manifest.go` -- Go CLI manifest schema (the canonical definition)
- `celerity/apps/cli/internal/preprocess/extractor.go` -- Go CLI Python integration (lines ~93-107)

## Python Architecture

### Module Layout

```
src/celerity/cli/
├── __init__.py
├── extract.py           # CLI entry point: main()
├── metadata_app.py      # build_scanned_module(): walk module graph, collect metadata
├── serializer.py        # serialize_manifest(): produce canonical annotation keys
└── types.py             # HandlerManifest, ClassHandlerEntry, FunctionHandlerEntry, GuardHandlerEntry
```

## API Surface

### CLI Entry Point

```python
# celerity/cli/extract.py
"""CLI entry point: celerity-extract

Usage: celerity-extract --module src/app_module.py --project-root /path/to/project

Invoked by the Go CLI at:
  apps/cli/internal/preprocess/extractor.go:buildPythonArgs()

Outputs Handler Manifest JSON to stdout.
Errors are written to stderr as JSON.
"""
import argparse
import importlib
import json
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description="Extract handler manifest")
    parser.add_argument("--module", required=True, help="Path to the app module file")
    parser.add_argument("--project-root", required=True, help="Project root directory")
    args = parser.parse_args()

    project_root = Path(args.project_root).resolve()
    sys.path.insert(0, str(project_root))

    module_path = Path(args.module)
    module_name = _path_to_module_name(module_path)
    imported = importlib.import_module(module_name)

    root_module = _find_module_class(imported)
    if root_module is None:
        print(json.dumps({"error": f"No @module class found in {args.module}"}), file=sys.stderr)
        sys.exit(1)

    scanned = build_scanned_module(root_module)
    manifest = serialize_manifest(scanned, str(module_path), project_root=str(project_root))
    json.dump(manifest, sys.stdout, indent=2)


def _path_to_module_name(path: Path) -> str:
    """Convert a file path to a Python module name.
    e.g., src/app_module.py -> src.app_module
    """
    parts = list(path.with_suffix("").parts)
    return ".".join(parts)


def _find_module_class(module) -> type | None:
    """Find the class with @module metadata in the imported module."""
    for name in dir(module):
        obj = getattr(module, name)
        if isinstance(obj, type) and get_metadata(obj, MODULE) is not None:
            return obj
    return None
```

### Metadata Scanner (No Instantiation)

```python
# celerity/cli/metadata_app.py
"""Walk the module graph collecting decorator metadata WITHOUT constructing instances.

This mirrors the Node SDK's MetadataApp -- it reads @module, @controller,
@guard, @consumer, @ws_controller metadata to produce handler entries
for the manifest.
"""

@dataclass
class ScannedModule:
    """Result of scanning a module graph for metadata."""
    class_handlers: list[ScannedClassHandler]
    function_handlers: list[ScannedFunctionHandler]
    guard_handlers: list[ScannedGuardHandler]

@dataclass
class ScannedClassHandler:
    class_name: str
    module_path: str
    methods: list[ScannedMethod]
    controller_metadata: dict  # CONTROLLER, CONSUMER, WEBSOCKET_CONTROLLER metadata
    class_level_guards: list[str]
    class_level_layers: list
    class_level_resources: list[str]
    custom_metadata: dict

@dataclass
class ScannedMethod:
    method_name: str
    metadata: dict  # All __celerity_metadata__ from the function object
    handler_type: str  # "http", "websocket", "consumer", "schedule", "custom"

@dataclass
class ScannedFunctionHandler:
    type: str
    metadata: dict
    id: str | None

@dataclass
class ScannedGuardHandler:
    guard_name: str
    guard_class: str
    module_path: str
    metadata: dict


def build_scanned_module(root_module: type) -> ScannedModule:
    """Walk the module graph and collect all handler metadata.

    Does NOT:
    - Construct any class instances
    - Resolve DI dependencies
    - Execute any handler or guard logic

    DOES:
    - Import all referenced modules (decorators execute at import time)
    - Read @module metadata to walk the graph
    - Read @controller, @guard, @consumer, @ws_controller class metadata
    - Read @get, @post, @on_connect, @message_handler, etc. method metadata
    - Read @protected_by, @use_layer, @set_handler_metadata, @use_resource metadata
    """
    class_handlers: list[ScannedClassHandler] = []
    function_handlers: list[ScannedFunctionHandler] = []
    guard_handlers: list[ScannedGuardHandler] = []
    visited: set[type] = set()

    def scan_module(module_class: type) -> None:
        if module_class in visited:
            return
        visited.add(module_class)

        metadata = get_metadata(module_class, MODULE)
        if metadata is None:
            return

        # Recurse into imports
        for imported in (metadata.imports or []):
            scan_module(imported)

        # Scan controllers
        for controller in (metadata.controllers or []):
            scanned = _scan_controller_class(controller)
            if scanned:
                class_handlers.append(scanned)

        # Scan function handlers
        for fn_handler in (metadata.function_handlers or []):
            function_handlers.append(ScannedFunctionHandler(
                type=fn_handler.type,
                metadata=fn_handler.metadata,
                id=fn_handler.id,
            ))

        # Scan guards
        for guard in (metadata.guards or []):
            if isinstance(guard, type):
                scanned = _scan_guard_class(guard)
                if scanned:
                    guard_handlers.append(scanned)

    scan_module(root_module)
    return ScannedModule(class_handlers, function_handlers, guard_handlers)
```

### Manifest Serializer

```python
# celerity/cli/serializer.py
"""Serialize scanned module metadata to Handler Manifest JSON v1.0.0.

Produces canonical annotation keys that match the Go CLI's manifest.go schema:
- celerity.handler.http / .method / .path
- celerity.handler.websocket / .route / .routeKey
- celerity.handler.consumer / .sourceType / .route
- celerity.handler.schedule / .scheduleId / .expression
- celerity.handler.guard.custom / .protectedBy
- celerity.handler.custom / .name
- celerity.handler.metadata.<key>
- celerity.handler.resource.ref
"""

def serialize_manifest(
    scanned: ScannedModule,
    module_path: str,
    project_root: str,
) -> dict:
    """Convert ScannedModule to Handler Manifest JSON dict.

    Returns:
    {
        "version": "1.0.0",
        "handlers": [...],          # ClassHandler entries
        "functionHandlers": [...],  # FunctionHandler entries
        "guardHandlers": [...]      # GuardHandler entries
    }
    """

def _serialize_class_handler(handler: ScannedClassHandler) -> list[dict]:
    """Convert a scanned class handler to one or more manifest handler entries.

    Each method becomes a separate entry with:
    - className
    - methodName
    - annotations: dict of canonical annotation keys -> values
    - spec: handler-type-specific metadata
    """

def _build_http_annotations(method: ScannedMethod, controller_meta: dict) -> dict:
    """Build canonical HTTP annotation keys.

    {
        "celerity.handler.http": "true",
        "celerity.handler.http.method": "GET",
        "celerity.handler.http.path": "/orders/{id}",
    }
    """

def _build_websocket_annotations(method: ScannedMethod) -> dict:
    """Build canonical WebSocket annotation keys."""

def _build_consumer_annotations(method: ScannedMethod, controller_meta: dict) -> dict:
    """Build canonical consumer annotation keys."""

def _build_schedule_annotations(method: ScannedMethod) -> dict:
    """Build canonical schedule annotation keys."""

def _build_guard_annotations(method: ScannedMethod) -> dict:
    """Build guard protection annotation keys."""

def _build_resource_annotations(resources: list[str]) -> dict:
    """Build resource reference annotation keys."""

def _build_custom_metadata_annotations(custom: dict) -> dict:
    """Build celerity.handler.metadata.<key> annotations."""
```

### Manifest Types

```python
# celerity/cli/types.py
"""Handler Manifest types matching the Go CLI's manifest.go schema."""

from dataclasses import dataclass, field

@dataclass
class HandlerManifest:
    version: str = "1.0.0"
    handlers: list[dict] = field(default_factory=list)           # ClassHandler entries
    function_handlers: list[dict] = field(default_factory=list)  # FunctionHandler entries
    guard_handlers: list[dict] = field(default_factory=list)     # GuardHandler entries

    def to_dict(self) -> dict:
        return {
            "version": self.version,
            "handlers": self.handlers,
            "functionHandlers": self.function_handlers,
            "guardHandlers": self.guard_handlers,
        }
```

### pyproject.toml Entry Point

```toml
[project.scripts]
celerity-extract = "celerity.cli.extract:main"
```

This creates `.venv/bin/celerity-extract` which the Go CLI invokes:

```go
// apps/cli/internal/preprocess/extractor.go (lines ~93-107)
func buildPythonArgs(config ExtractorConfig) []string {
    return []string{
        filepath.Join(config.ProjectRoot, ".venv", "bin", "celerity-extract"),
        "--module", config.ModulePath,
        "--project-root", config.ProjectRoot,
    }
}
```

## Design Decisions

### No DI or instantiation during extraction

**Decision:** The extraction CLI only imports modules and reads metadata attributes. It never constructs class instances, resolves DI, or calls any handler/guard logic.

**Rationale:** Extraction must work at build time, potentially in CI environments without cloud credentials or service dependencies. The Node SDK follows this same pattern -- decorators execute at import time, and the metadata is readable without instantiation.

### Import-time metadata collection

**Decision:** Python decorators execute at import time. The CLI just needs to `importlib.import_module(module_name)` and all metadata is automatically populated on the classes.

**Rationale:** This is a natural consequence of Python's import semantics. No special AST parsing or compile-time processing is needed (unlike Go and Java/C# SDKs which require AST analysis or annotation processors).

### Canonical annotation keys in serializer

**Decision:** The serializer produces exact annotation key strings (e.g., `"celerity.handler.http.method"`) rather than using constants from the metadata module.

**Rationale:** The annotation keys in the manifest are a cross-language contract defined by the Go CLI. They're different from the internal metadata keys used by Python decorators. The serializer is the translation layer between internal metadata and external contract.

### JSON output to stdout

**Decision:** Output manifest JSON to stdout, errors to stderr.

**Rationale:** The Go CLI captures stdout as the manifest and stderr for error reporting. This matches the Node SDK's extraction CLI behavior.

## Implementation Notes

- `_path_to_module_name()` must handle `src/` prefix correctly. If `src/` is in `sys.path`, the module name for `src/celerity_app/app_module.py` is `celerity_app.app_module`, not `src.celerity_app.app_module`. The `--project-root` is added to `sys.path` to handle this.
- `_find_module_class()` iterates `dir(module)` looking for any class with `MODULE` metadata. If multiple `@module` classes exist, the first one found is used (edge case -- document that only one root module per file is supported).
- The scanner must handle the case where a controller class is referenced in `@module(controllers=[...])` but is defined in a different file -- it's already imported because the module file imports it.
- Guard classes referenced as bare types (not `GuardDefinition`) are scanned for `GUARD_CUSTOM` metadata.
- Function handler definitions already carry their metadata in the `FunctionHandlerDefinition.metadata` dict, so they pass through directly.
- SDK debug logging: add `logger = logging.getLogger("celerity.cli")` and log module import, root module discovery, handler/guard counts, and serialisation output. Controlled via `CELERITY_DEBUG=celerity.cli`.

## Testing Strategy

### Test file

`tests/test_extraction.py`

### Test cases

**CLI integration:**
- Create a sample module file, run `celerity-extract --module <path> --project-root <path>`
- Verify JSON output is valid and matches manifest schema
- Verify error case: no `@module` class found -> stderr error, exit code 1

**Metadata scanning:**
- Module with `@controller("/orders")` + `@get("/{id}")` -> scanned class handler with correct metadata
- Module with `@consumer("queue")` + `@message_handler()` -> scanned consumer handler
- Module with `@guard("admin")` -> scanned guard handler
- Module with function handlers -> scanned function handlers
- Nested module imports are followed
- No DI instantiation occurs (verify by making DI deps unavailable)

**Serialization:**
- HTTP handler -> `{"celerity.handler.http": "true", "celerity.handler.http.method": "GET", "celerity.handler.http.path": "/orders/{id}"}`
- WebSocket handler -> `{"celerity.handler.websocket": "true", "celerity.handler.websocket.route": "chat"}`
- Consumer handler -> `{"celerity.handler.consumer": "true", "celerity.handler.consumer.sourceType": "queue"}`
- Schedule handler -> `{"celerity.handler.schedule": "true", "celerity.handler.schedule.scheduleId": "cleanup"}`
- Guard protection -> `{"celerity.handler.guard.custom": "admin"}`
- Custom metadata -> `{"celerity.handler.metadata.version": "v2"}`
- Resource refs -> `{"celerity.handler.resource.ref": "orders-db"}`
- Manifest `version` field is `"1.0.0"`

**Snapshot tests:**
- Create a representative sample app with all handler types
- Serialize to manifest JSON
- Compare against a known-good snapshot file
- This catches regressions in the annotation key format

## Acceptance Criteria

- [ ] `celerity-extract --module <path> --project-root <path>` outputs valid Handler Manifest JSON to stdout
- [ ] Manifest includes HTTP class handlers with correct annotation keys
- [ ] Manifest includes function handlers
- [ ] Manifest includes guard handlers
- [ ] Manifest includes consumer, WebSocket, schedule, and custom handlers
- [ ] Annotation keys match the canonical format expected by the Go CLI
- [ ] Manifest `version` field is `"1.0.0"`
- [ ] No DI instantiation or handler execution occurs during extraction
- [ ] Error cases produce JSON error output to stderr with non-zero exit code
- [ ] `pyproject.toml` script entry point creates working `celerity-extract` command
- [ ] Nested module imports are correctly followed
