# Phase 0: Project Scaffolding

## Objective

Establish the development environment, build system, CI pipeline, and directory skeleton for the Celerity Python SDK. This phase creates the foundation that all subsequent phases build on -- after completion, `uv sync`, `uv run pytest`, `uv run ruff check`, and `uv run mypy src/` all pass on an empty codebase.

## Dependencies

None. This is the first phase.

## Node SDK Reference

- `celerity-node-sdk/package.json` -- project metadata, scripts, dependency groups
- `celerity-node-sdk/tsconfig.base.json` -- compiler configuration (analogous to mypy/pyright config)
- `celerity-node-sdk/pnpm-workspace.yaml` -- workspace layout (Python uses single package with extras instead)
- `celerity-node-sdk/vitest.config.ts` -- test configuration
- `celerity-node-sdk/.github/workflows/` -- CI pipeline
- `celerity-node-sdk/CLAUDE.md` -- development conventions

## Python Architecture

### Package Identity

- **PyPI name:** `celerity-sdk`
- **Import name:** `celerity`
- **Layout:** `src/celerity/` (PEP 621 src layout)
- **Python version:** `>= 3.12` (for `type` statement, modern typing, `StrEnum`)
- **Build backend:** `hatchling`
- **Package manager:** `uv`

### Extras

| Extra | Purpose | Dependencies |
|-------|---------|-------------|
| (core) | Decorators, DI, types, handler pipeline | `pydantic >= 2.0` |
| `[cli]` | Handler manifest extraction CLI | (core only) |
| `[test]` | Test app, mocks, pytest fixtures | `pytest`, `pytest-asyncio` |
| `[aws]` | AWS Lambda adapter | `boto3` |
| `[gcp]` | GCP Cloud Functions adapter | `functions-framework` |
| `[azure]` | Azure Functions adapter | `azure-functions` |
| `[resources]` | Cloud-agnostic resource clients | `aioboto3`, `sqlalchemy[asyncio]`, `asyncpg`, `aiomysql`, `redis[hiredis]` |
| `[telemetry]` | Logging + tracing | `structlog`, `opentelemetry-api`, `opentelemetry-sdk`, `opentelemetry-exporter-otlp-proto-grpc` |
| `[dev]` | Development tooling | `ruff`, `mypy`, `pytest`, `pytest-asyncio`, `pytest-cov` |

## API Surface

### `pyproject.toml`

```toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "celerity-sdk"
version = "0.1.0"
description = "Celerity Python SDK -- decorator-driven serverless framework"
readme = "README.md"
license = "Apache-2.0"
requires-python = ">=3.12"
authors = [
    { name = "Celerity Contributors" },
]
classifiers = [
    "Development Status :: 3 - Alpha",
    "Intended Audience :: Developers",
    "Programming Language :: Python :: 3",
    "Programming Language :: Python :: 3.12",
    "Programming Language :: Python :: 3.13",
    "Typing :: Typed",
    "Framework :: AsyncIO",
]
dependencies = [
    "pydantic>=2.0",
]

[project.optional-dependencies]
cli = []
test = [
    "pytest>=8.0",
    "pytest-asyncio>=0.24",
]
aws = [
    "boto3>=1.34",
]
gcp = [
    "functions-framework>=3.0",
]
azure = [
    "azure-functions>=1.17",
]
resources = [
    "aioboto3>=13.0",
    "sqlalchemy[asyncio]>=2.0",
    "asyncpg>=0.30",
    "aiomysql>=0.2",
    "redis[hiredis]>=5.0",
]
telemetry = [
    "structlog>=24.0",
    "opentelemetry-api>=1.27",
    "opentelemetry-sdk>=0.48",
    "opentelemetry-exporter-otlp-proto-grpc>=1.27",
    "opentelemetry-sdk-extension-aws>=2.0",
    "opentelemetry-propagator-aws-xray>=1.0",
]
dev = [
    "celerity-sdk[test]",
    "ruff>=0.8",
    "mypy>=1.13",
    "pytest-cov>=6.0",
]

[project.scripts]
celerity-extract = "celerity.cli.extract:main"

[tool.hatch.build.targets.wheel]
packages = ["src/celerity"]

[tool.pytest.ini_options]
testpaths = ["tests"]
asyncio_mode = "auto"

[tool.mypy]
python_version = "3.12"
strict = true
warn_return_any = true
warn_unused_configs = true
disallow_untyped_defs = true

[tool.ruff]
target-version = "py312"
line-length = 100
src = ["src", "tests"]

[tool.ruff.lint]
select = [
    "E",      # pycodestyle errors
    "W",      # pycodestyle warnings
    "F",      # pyflakes
    "I",      # isort
    "N",      # pep8-naming
    "UP",     # pyupgrade
    "B",      # flake8-bugbear
    "SIM",    # flake8-simplify
    "TCH",    # flake8-type-checking
    "RUF",    # ruff-specific rules
]

[tool.ruff.lint.isort]
known-first-party = ["celerity"]
```

### Directory Skeleton

```
celerity-python-sdk/
├── pyproject.toml
├── README.md
├── CLAUDE.md
├── .gitignore
├── .python-version            # "3.12"
├── src/
│   └── celerity/
│       ├── __init__.py        # version + public re-exports
│       ├── py.typed           # PEP 561 marker (empty file)
│       ├── types/
│       │   └── __init__.py
│       ├── common/
│       │   └── __init__.py
│       ├── metadata/
│       │   └── __init__.py
│       ├── decorators/
│       │   └── __init__.py
│       ├── di/
│       │   └── __init__.py
│       ├── bootstrap/
│       │   └── __init__.py
│       ├── handlers/
│       │   ├── __init__.py
│       │   └── scanners/
│       │       └── __init__.py
│       ├── layers/
│       │   └── __init__.py
│       ├── errors/
│       │   └── __init__.py
│       ├── functions/
│       │   └── __init__.py
│       ├── testing/
│       │   └── __init__.py
│       ├── cli/
│       │   └── __init__.py
│       ├── serverless/
│       │   ├── __init__.py
│       │   ├── aws/
│       │   │   └── __init__.py
│       │   ├── gcp/
│       │   │   └── __init__.py
│       │   └── azure/
│       │       └── __init__.py
│       └── resources/
│           └── __init__.py
└── tests/
    ├── __init__.py
    ├── conftest.py
    └── fixtures/
        └── sample_app/
            └── __init__.py
```

### `src/celerity/__init__.py`

```python
"""Celerity Python SDK -- decorator-driven serverless framework."""

__version__ = "0.1.0"

# Public API re-exports will be added as each phase is implemented.
# Phase 1: types
# Phase 2: decorators (controller, get, post, module, etc.)
# Phase 3: DI (Container)
# Phase 4: bootstrap
```

### `CLAUDE.md`

Project conventions for AI-assisted development:

```markdown
# Celerity Python SDK

## Project Structure
- `src/celerity/` -- SDK source (src layout)
- `tests/` -- pytest test suite
- `docs/design/` -- phase-by-phase design documents

## Commands
- `uv sync` -- install dependencies
- `uv run pytest` -- run tests
- `uv run pytest --cov=celerity` -- run tests with coverage
- `uv run ruff check src/ tests/` -- lint
- `uv run ruff format src/ tests/` -- format
- `uv run mypy src/` -- type check

## Conventions
- Python >= 3.12 with modern typing (type statement, StrEnum, dict[] not Dict[])
- Async-first: all handlers and DI resolution are async
- Dataclasses for internal types, Pydantic for user-facing validation
- Protocol for interfaces (CelerityLayer, ServiceContainer, Schema)
- Decorators store metadata on __celerity_metadata__ dict attribute
- snake_case for everything including decorator names (PEP 8 idiomatic)
- PascalCase only for classes: parameter types (Body, Query, Param), dataclasses, Protocols
- Test files: tests/test_<module>.py
- No wildcard imports
```

### `.gitignore`

Standard Python gitignore:
- `__pycache__/`, `*.pyc`, `*.pyo`
- `.venv/`, `venv/`
- `dist/`, `build/`, `*.egg-info/`
- `.mypy_cache/`, `.ruff_cache/`, `.pytest_cache/`
- `.env`, `.env.local`
- `*.so`, `*.dylib`

## Design Decisions

### Single package with extras vs monorepo

**Decision:** Single PyPI package (`celerity-sdk`) with optional extras.

**Rationale:** Python's ecosystem favors single packages with optional dependencies over monorepos. Unlike Node.js where separate packages are cheap (npm workspaces), Python monorepos add significant tooling complexity (namespace packages, editable installs, cross-package imports). A single package with extras gives the same "install only what you need" benefit with far less maintenance burden.

### hatchling vs setuptools vs flit

**Decision:** hatchling.

**Rationale:** Modern, PEP 621 compliant, supports src layout natively, good defaults. setuptools works but requires more configuration. flit is too minimal for a project with extras and scripts.

### Python 3.12+ minimum

**Decision:** Require Python >= 3.12.

**Rationale:** Enables `type` statement for type aliases, `StrEnum` without backport, `typing.override`, improved error messages. Python 3.11 reached end of support in October 2027 -- by the time this SDK is production-ready, 3.12 will be the oldest supported version.

### uv for package management

**Decision:** Use `uv` as the primary package manager and task runner.

**Rationale:** Fast, Rust-based, supports lockfiles, compatible with standard `pyproject.toml`. The team already uses `uv` for other projects.

## Implementation Notes

- The `py.typed` marker file must be empty (PEP 561)
- `src/celerity/__init__.py` re-exports grow with each phase -- start minimal
- All `__init__.py` files in submodules start empty; populate as modules are implemented
- The `celerity-extract` script entry point is declared now but won't work until Phase 5

## Testing Strategy

- Verify `uv sync` creates a working virtualenv
- Verify `uv run pytest` runs with zero tests collected (exit code 5 is OK)
- Verify `uv run ruff check src/ tests/` passes
- Verify `uv run mypy src/` passes
- Verify `from celerity import __version__` returns `"0.1.0"`
- Verify all extras are installable: `uv sync --extra dev`

## Acceptance Criteria

- [ ] `pyproject.toml` is valid and `uv sync` succeeds
- [ ] `uv run pytest` runs (infrastructure works, no tests yet)
- [ ] `uv run ruff check src/ tests/` passes on empty codebase
- [ ] `uv run mypy src/` passes on empty codebase
- [ ] `from celerity import __version__` returns `"0.1.0"`
- [ ] All extras are installable (`uv sync --extra dev`, `uv sync --extra aws`, etc.)
- [ ] Directory skeleton matches the package structure from the implementation doc
- [ ] `py.typed` marker file exists
- [ ] `.gitignore` covers Python artifacts
- [ ] `CLAUDE.md` documents project conventions and commands
