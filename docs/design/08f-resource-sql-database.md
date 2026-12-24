# Phase 8f: SQL Database Resource (PostgreSQL/MySQL)

## Objective

Implement the SQL database resource abstraction with writer/reader separation using SQLAlchemy Core `AsyncEngine`. Supports PostgreSQL (via `asyncpg`) and MySQL (via `aiomysql`), password and IAM authentication, SSL, connection pooling with deploy-target presets, and read replica routing. This is the Python equivalent of Knex in the Node SDK -- query building without ORM. Users who want an ORM can create `AsyncSession` from the same engine.

## Dependencies

- Phase 8 (Shared) -- resource links, config, tokens, layer patterns
- `sqlalchemy[asyncio]` -- async SQLAlchemy Core engine and query building
- `asyncpg` -- async PostgreSQL driver
- `aiomysql` -- async MySQL driver

## Node SDK Reference

- `celerity-node-sdk/packages/sql-database/src/types.ts` -- SqlDatabaseInstance, SqlDatabaseCredentials ABCs
- `celerity-node-sdk/packages/sql-database/src/config.ts` -- Pool presets
- `celerity-node-sdk/packages/sql-database/src/credentials.ts` -- Password/IAM resolution, URL building
- `celerity-node-sdk/packages/sql-database/src/factory.ts` -- Engine creation
- `celerity-node-sdk/packages/sql-database/src/layer.ts` -- SqlDatabaseLayer

## Module Layout

```
src/celerity/resources/sql_database/
├── __init__.py          # Re-exports SqlDatabaseInstance, SqlDatabase, SqlWriter, SqlReader, SqlIamTokenProvider, get_sql_database, etc.
├── types.py             # SqlDatabaseInstance ABC, SqlDatabaseCredentials ABC, connection/auth types, PoolConfig
├── errors.py            # SqlDatabaseError
├── factory.py           # create_sql_database()
├── params.py            # SqlWriterParam/SqlReaderParam/SqlDatabaseParam/SqlCredentialsMarker markers, aliases, token factories
├── layer.py             # SqlDatabaseLayer
├── config.py            # PoolConfig, FUNCTIONS_POOL, RUNTIME_POOL, resolve_pool_config, build_connection_url
├── credentials.py       # SqlIamTokenProvider protocol, resolve_database_credentials, _resolve_iam_token_provider
└── providers/
    └── rds/
        └── iam.py       # RdsIamTokenProvider (AWS-specific, lazy boto3 import)
```

## API Surface

### SqlDatabaseInstance ABC

```python
class SqlDatabaseInstance(ABC):
    """Top-level SQL database instance managing writer and reader engines."""

    @abstractmethod
    def writer(self) -> AsyncEngine:
        """Get the writer engine (primary database)."""

    @abstractmethod
    def reader(self) -> AsyncEngine:
        """Get the reader engine (read replica).

        Falls back to the writer engine when no read replica is configured.
        """

    @abstractmethod
    async def close(self) -> None:
        """Dispose of all engine connection pools."""
```

### SqlDatabaseCredentials ABC

```python
class SqlDatabaseCredentials(ABC):
    """Credential accessor for SQL database connections."""

    @abstractmethod
    def get_connection_info(self) -> SqlConnectionInfo:
        """Get the resolved connection info (host, port, database, etc.)."""

    @abstractmethod
    def get_password_auth(self) -> SqlPasswordAuth:
        """Get password auth details including connection URLs.

        Raises SqlDatabaseError if auth mode is not 'password'.
        """

    @abstractmethod
    def get_iam_auth(self) -> SqlIamAuth:
        """Get IAM auth details including token and connection URLs.

        Raises SqlDatabaseError if auth mode is not 'iam'.
        """
```

### Connection and Auth Types

```python
# celerity/resources/sql_database/types.py

@dataclass(frozen=True)
class SqlConnectionInfo:
    host: str
    port: int
    database: str
    user: str
    engine: str              # "postgres" or "mysql"
    ssl: bool
    auth_mode: str           # "password" or "iam"
    read_host: str | None    # None when no read replica configured

@dataclass(frozen=True)
class SqlPasswordAuth:
    password: str
    url: str                 # Writer connection URL
    read_url: str | None     # Reader connection URL (None when no read replica)

@dataclass(frozen=True)
class SqlIamAuth:
    token_provider: SqlIamTokenProvider  # Platform-specific token provider
    url: str                 # Writer connection URL (token as password)
    read_url: str | None     # Reader connection URL (None when no read replica)
```

### Pool Configuration

```python
# celerity/resources/sql_database/config.py

@dataclass(frozen=True)
class PoolConfig:
    pool_min_size: int
    pool_max_size: int
    idle_timeout_seconds: float
    acquire_timeout_seconds: float

FUNCTIONS_POOL = PoolConfig(
    pool_min_size=0,
    pool_max_size=2,
    idle_timeout_seconds=1,
    acquire_timeout_seconds=10,
)

RUNTIME_POOL = PoolConfig(
    pool_min_size=2,
    pool_max_size=10,
    idle_timeout_seconds=30,
    acquire_timeout_seconds=10,
)

def resolve_pool_overrides(
    config_key: str,
    overrides: dict[str, str],
) -> dict[str, int | float]:
    """Extract pool overrides from config keys.

    Config keys:
        {configKey}_poolMinSize
        {configKey}_poolMaxSize
        {configKey}_poolIdleTimeout
        {configKey}_poolAcquireTimeout

    Returns a dict of override fields (only those present in config).
    """

def resolve_pool_config(
    deploy_target: DeployTarget,
    config_key: str | None = None,
    overrides: dict[str, str] | None = None,
    explicit: PoolConfig | None = None,
) -> PoolConfig:
    """Resolve pool config with 3-level precedence:

    1. Explicit PoolConfig (highest priority)
    2. Per-resource config key overrides
    3. Deploy-target preset (FUNCTIONS_POOL or RUNTIME_POOL)
    """

def build_connection_url(
    engine: str,
    user: str,
    password: str,
    host: str,
    port: int,
    database: str,
    ssl: bool,
) -> str:
    """Build a SQLAlchemy async connection URL.

    PostgreSQL: postgresql+asyncpg://user:pass@host:port/db?ssl=require
    MySQL:      mysql+aiomysql://user:pass@host:port/db?ssl=true

    Password is URL-encoded to handle special characters.
    """
```

### Credential Resolution

```python
# celerity/resources/sql_database/credentials.py

async def resolve_database_credentials(
    config_namespace: ConfigNamespace,
    config_key: str,
) -> tuple[SqlConnectionInfo, SqlPasswordAuth | SqlIamAuth]:
    """Resolve connection info and auth from config keys.

    Config keys read:
        {configKey}_host        (required)
        {configKey}_port        (default 5432)
        {configKey}_database    (required)
        {configKey}_user        (required)
        {configKey}_engine      ("postgres" | "mysql", default "postgres")
        {configKey}_ssl         (default "true", forced for IAM)
        {configKey}_authMode    ("password" | "iam", default "password")
        {configKey}_readHost    (optional, enables read replica)
        {configKey}_password    (required for password mode)

    Password mode:
        Builds connection URLs for writer (and reader if readHost present).
        Returns SqlPasswordAuth with password and URLs.

    IAM mode:
        Forces SSL to true.
        Detects platform via detect_platform() and creates the
        appropriate SqlIamTokenProvider via _resolve_iam_token_provider().
        Builds connection URLs (token refreshed at connect time).
        Returns SqlIamAuth with token_provider and URLs.

    Raises SqlDatabaseError on:
        Missing required config keys (host, database, user)
        Missing password in password mode
        Invalid engine value
    """
```

### IAM Token Provider Protocol

```python
# celerity/resources/sql_database/credentials.py

@runtime_checkable
class SqlIamTokenProvider(Protocol):
    """Protocol for platform-specific IAM token providers.

    Implementations generate short-lived authentication tokens
    for managed database services (e.g. RDS IAM auth, Cloud SQL
    IAM auth, Azure AD auth).
    """

    async def get_token(self) -> str: ...
```

### Platform-Specific Token Provider Resolution

```python
# celerity/resources/sql_database/credentials.py

def _resolve_iam_token_provider(
    *,
    platform: Platform,
    host: str,
    port: int,
    user: str,
    region: str | None,
) -> SqlIamTokenProvider:
    """Create a platform-specific IAM token provider.

    Each cloud platform uses a different mechanism to authenticate
    with managed database services:

    - **AWS**: RDS IAM auth via boto3 generate_db_auth_token()
    - **GCP**: (v1) Cloud SQL IAM database authentication
    - **Azure**: (v1) Azure AD token-based authentication

    Raises:
        SqlDatabaseError: If the current platform does not support IAM auth.
    """
    if platform == "aws":
        from celerity.resources.sql_database.providers.rds.iam import (
            RdsIamTokenProvider,
        )

        return RdsIamTokenProvider(
            host=host,
            port=port,
            user=user,
            region=region,
        )

    raise SqlDatabaseError(
        f"IAM auth is not supported on platform {platform!r}. Supported platforms: aws"
    )
```

### AWS RDS IAM Token Provider

```python
# celerity/resources/sql_database/providers/rds/iam.py

class RdsIamTokenProvider:
    """Generates IAM auth tokens for RDS database connections.

    Uses boto3's rds.generate_db_auth_token() to create short-lived
    tokens. Tokens are cached for ~14 minutes (valid for 15) to
    avoid unnecessary regeneration.

    Uses lazy import of boto3 to avoid import cost when not needed.
    """

    def __init__(self, host: str, port: int, user: str, region: str | None = None) -> None: ...

    async def get_token(self) -> str:
        """Return a fresh or cached IAM auth token."""

    def _generate_token(self) -> str:
        """Generate a new RDS IAM auth token using boto3."""
```

### Factory

```python
# celerity/resources/sql_database/factory.py

async def create_sql_database(
    connection_info: SqlConnectionInfo,
    auth: SqlPasswordAuth | SqlIamAuth,
    pool_config: PoolConfig,
) -> SqlDatabaseInstance:
    """Create a SqlDatabaseInstance with configured engines.

    Engine selection:
        "postgres" -> postgresql+asyncpg dialect
        "mysql"    -> mysql+aiomysql dialect

    Connection strategy:
        Password mode: static connection URL
        IAM mode:      connection function that calls token_provider.get_token()
                       on each connect to refresh credentials

    Pool configuration:
        pool_size      = pool_config.pool_max_size
        pool_pre_ping  = True (validate connections before use)
        pool_timeout   = pool_config.acquire_timeout_seconds
        pool_recycle   = pool_config.idle_timeout_seconds
        min_size       = pool_config.pool_min_size (via pool_reset_on_return)

    SSL:
        When ssl=True, passes ssl=True in connect_args for asyncpg,
        or ssl dict for aiomysql.

    Read replica:
        When connection_info.read_host is present, creates TWO separate
        AsyncEngine instances (writer engine + reader engine).
        When absent, creates a single engine shared for both writer()
        and reader().

    Returns a SqlDatabaseInstance wrapping the engine(s).
    """
```

### DI Parameter Types and Helpers

```python
# celerity/resources/sql_database/params.py

from typing import Annotated
from sqlalchemy.ext.asyncio import AsyncEngine

# --- Marker classes (carry DI metadata) ---

class SqlWriterParam:
    """DI marker for SQL writer engine injection. Used inside Annotated[...]."""

    resource_type: str = "sql:writer"

    def __init__(self, name: str | None = None) -> None:
        self.resource_name = name

class SqlReaderParam:
    """DI marker for SQL reader engine injection. Used inside Annotated[...]."""

    resource_type: str = "sql:reader"

    def __init__(self, name: str | None = None) -> None:
        self.resource_name = name

class SqlDatabaseParam:
    """DI marker for SQL database engine injection (convenience alias for writer).

    Used inside Annotated[...]. Resolves to the writer engine for developers
    deploying applications that don't need separate reader/writer engines.
    """

    resource_type: str = "sql:writer"

    def __init__(self, name: str | None = None) -> None:
        self.resource_name = name

class SqlCredentialsMarker:
    """DI marker for SQL credentials injection. Used inside Annotated[...]."""

    resource_type: str = "sql:credentials"

    def __init__(self, name: str | None = None) -> None:
        self.resource_name = name

# --- Token factories ---

DEFAULT_SQL_WRITER_TOKEN = "celerity:sql:writer:default"
DEFAULT_SQL_READER_TOKEN = "celerity:sql:reader:default"
DEFAULT_SQL_CREDENTIALS_TOKEN = "celerity:sql:credentials:default"

def sql_writer_token(resource_name: str) -> str:
    return f"celerity:sql:writer:{resource_name}"

def sql_reader_token(resource_name: str) -> str:
    return f"celerity:sql:reader:{resource_name}"

def sql_credentials_token(resource_name: str) -> str:
    return f"celerity:sql:credentials:{resource_name}"

def sql_instance_token(resource_name: str) -> str:
    return f"celerity:sql:instance:{resource_name}"

# --- Type-safe aliases (what developers import and use) ---

SqlWriter = Annotated[AsyncEngine, SqlWriterParam()]
"""Default SQL writer — type checker sees AsyncEngine, DI resolves via celerity:sql:writer:default."""

SqlReader = Annotated[AsyncEngine, SqlReaderParam()]
"""Default SQL reader — type checker sees AsyncEngine, DI resolves via celerity:sql:reader:default."""

SqlDatabase = Annotated[AsyncEngine, SqlDatabaseParam()]
"""Default SQL database engine — convenience alias for writer.

For applications that don't need reader/writer separation (no read replicas),
this provides the most natural API. Resolves to the same engine as SqlWriter.
"""

SqlCredentials = Annotated[SqlDatabaseCredentials, SqlCredentialsMarker()]
"""Default SQL credentials — type checker sees SqlDatabaseCredentials, DI resolves via celerity:sql:credentials:default."""

# --- Programmatic helpers (non-DI) ---

async def get_sql_writer(
    container: ServiceContainer, resource_name: str | None = None,
) -> AsyncEngine:
    """Resolve a SQL writer engine from the container without DI."""
    token = sql_writer_token(resource_name) if resource_name else DEFAULT_SQL_WRITER_TOKEN
    return await container.resolve(token)

async def get_sql_reader(
    container: ServiceContainer, resource_name: str | None = None,
) -> AsyncEngine:
    """Resolve a SQL reader engine from the container without DI."""
    token = sql_reader_token(resource_name) if resource_name else DEFAULT_SQL_READER_TOKEN
    return await container.resolve(token)

async def get_sql_database(
    container: ServiceContainer, resource_name: str | None = None,
) -> AsyncEngine:
    """Resolve a SQL database engine from the container without DI.

    Convenience alias for get_sql_writer() for applications that don't
    need reader/writer separation.
    """
    token = sql_writer_token(resource_name) if resource_name else DEFAULT_SQL_WRITER_TOKEN
    return await container.resolve(token)

async def get_sql_credentials(
    container: ServiceContainer, resource_name: str | None = None,
) -> SqlDatabaseCredentials:
    """Resolve SQL credentials from the container without DI."""
    token = sql_credentials_token(resource_name) if resource_name else DEFAULT_SQL_CREDENTIALS_TOKEN
    return await container.resolve(token)
```

#### Access Patterns

```python
from celerity.resources.sql_database import (
    SqlDatabase, SqlWriter, SqlReader, SqlCredentials,
    SqlDatabaseParam, SqlWriterParam, SqlReaderParam,
    get_sql_database, get_sql_writer, get_sql_reader, get_sql_credentials,
)

# 1. Simple single-engine usage (most common) — SqlDatabase is an alias for writer
@http_get("/items")
async def list_items(self, db: SqlDatabase) -> HttpResponse:
    async with db.connect() as conn:  # ✓ autocomplete for AsyncEngine methods
        result = await conn.execute(text("SELECT * FROM items"))

# 2. Explicit writer/reader separation (when using read replicas)
@http_get("/reports")
async def get_report(self, reader: SqlReader) -> HttpResponse:
    async with reader.connect() as conn:
        result = await conn.execute(text("SELECT * FROM reports"))

@http_post("/orders")
async def create_order(self, writer: SqlWriter) -> HttpResponse:
    async with writer.connect() as conn:
        await conn.execute(text("INSERT INTO orders ..."))

# 3. Constructor injection (DI) — type-safe, same syntax
@injectable()
class OrderService:
    def __init__(self, db: SqlDatabase) -> None:
        self.db = db  # type checker: AsyncEngine ✓

# Named resource (when multiple databases exist):
@injectable()
class ReportService:
    def __init__(self, db: Annotated[AsyncEngine, SqlDatabaseParam("orders")]) -> None:
        self.db = db  # type checker: AsyncEngine ✓

# 4. Programmatic helper (non-DI)
db = await get_sql_database(container)
writer = await get_sql_writer(container)
reader = await get_sql_reader(container, "orders")
creds = await get_sql_credentials(container)
```

### Layer

```python
# celerity/resources/sql_database/layer.py

class SqlDatabaseLayer(CelerityLayer):
    """System layer that initialises SQL database resources from the resource links file.

    Reads resource links with type 'sqlDatabase', resolves credentials
    and pool config for each, creates SqlDatabaseInstance(s), and
    registers DI tokens.

    handle():
    1. Read the resource links file for sqlDatabase resources
    2. Resolve tracer (optional, via contextlib.suppress)
    3. For each sqlDatabase resource link:
       a. Resolve credentials from config service
       b. Resolve pool config (deploy-target preset + overrides)
       c. create_sql_database(connection_info, auth, pool_config)
       d. Register per-resource tokens (instance, writer, reader, credentials)
    4. If single resource, also register default tokens

    Per resource, registers:
        - sql_instance_token(name) -> SqlDatabaseInstance
        - sql_writer_token(name)   -> AsyncEngine (writer)
        - sql_reader_token(name)   -> AsyncEngine (reader)
        - sql_credentials_token(name) -> SqlDatabaseCredentials

    When exactly one SQL database resource is configured, also registers:
        - DEFAULT_SQL_WRITER_TOKEN
        - DEFAULT_SQL_READER_TOKEN
        - DEFAULT_SQL_CREDENTIALS_TOKEN

    handle() is idempotent -- second call does not re-initialise.
    dispose() calls close() on all SqlDatabaseInstance(s).
    """
```

### Error Type

```python
# celerity/resources/sql_database/errors.py

class SqlDatabaseError(Exception):
    """Error raised by SQL database operations.

    Wraps underlying driver errors with a consistent interface.
    """

    def __init__(
        self,
        message: str,
        *,
        resource: str | None = None,
        cause: Exception | None = None,
    ) -> None:
        super().__init__(message)
        self.resource = resource
        self.__cause__ = cause
```

## Design Decisions

### SQLAlchemy Core with AsyncEngine for query building

**Decision:** Use SQLAlchemy Core (not ORM) with `create_async_engine` as the query building layer.

**Rationale:** SQLAlchemy Core is the Python equivalent of Knex -- it provides a powerful query builder, connection pooling, and dialect abstraction without imposing an ORM. Users get `AsyncEngine` and `AsyncConnection` for executing raw SQL or building queries with `select()`, `insert()`, etc. Users who want an ORM can create `AsyncSession` from the same engine with no additional setup. SQLAlchemy is the de facto standard in the Python ecosystem for database access and is thoroughly tested with async drivers.

### Writer/reader separation with engine-level routing

**Decision:** When a read replica is configured (`readHost` present), create two separate `AsyncEngine` instances. When no read replica is configured, the `reader()` method returns the same engine as `writer()`.

**Rationale:** Engine-level separation ensures read traffic goes to the replica with its own connection pool, avoiding contention with writes. The fallback behaviour means application code can always call `reader()` without checking whether a replica exists -- it works correctly in both local development (single database) and production (replica configured).

### Pool presets with 3-level precedence

**Decision:** Pool configuration resolves through three levels: explicit `PoolConfig` > per-resource config key overrides > deploy-target preset.

**Rationale:** Deploy-target presets (`FUNCTIONS_POOL` with minimal connections, `RUNTIME_POOL` with larger pools) provide sensible defaults. Per-resource config key overrides allow tuning without code changes (useful for infrastructure configuration). Explicit `PoolConfig` in code gives full control for advanced use cases. The same pattern is used by the cache resource.

### SqlIamTokenProvider protocol with platform-specific implementations

**Decision:** Define `SqlIamTokenProvider` as a `Protocol` with a single `get_token()` method. Platform-specific implementations (e.g. `RdsIamTokenProvider` for AWS) are resolved via `_resolve_iam_token_provider()` based on `detect_platform()`. `SqlIamAuth` holds a `token_provider` reference rather than a static token string.

**Rationale:** This matches the `CacheTokenProvider` pattern used by the cache resource. The protocol provides a clean abstraction that supports multiple cloud providers (RDS IAM auth, Cloud SQL IAM, Azure AD) without the credential resolution layer knowing provider-specific details. The token provider is injected into `SqlIamAuth` so the factory can call `get_token()` at connect time to refresh credentials, rather than capturing a static token that will expire.

### Lazy boto3 import for IAM auth

**Decision:** `RdsIamTokenProvider` lazily imports `boto3` only when IAM auth is needed, with the provider living in `providers/rds/iam.py`.

**Rationale:** `boto3` is a heavy dependency. Applications using password auth or running locally should not pay the import cost. The lazy import occurs when the AWS platform is detected during credential resolution, matching the cache resource's approach with `ElastiCacheTokenProvider` and `botocore`.

### IAM token caching with ~14 minute TTL

**Decision:** Cache IAM tokens for approximately 14 minutes, refreshing before the 15-minute expiry. Caching is handled within each `SqlIamTokenProvider` implementation.

**Rationale:** RDS IAM tokens are valid for 15 minutes. Generating a new token on every connection would add latency and make unnecessary AWS API calls. Caching with a 1-minute buffer ensures tokens are always valid when used, while minimising generation overhead.

### SqlDatabase convenience alias for single-engine applications

**Decision:** Provide `SqlDatabase` as an `Annotated` alias and `get_sql_database()` as a programmatic helper, both resolving to the writer engine.

**Rationale:** Most applications deploy a single database without read replicas. Requiring developers to use `SqlWriter` in this scenario is semantically misleading -- they're not thinking in terms of "writer vs reader", they just have "a database". `SqlDatabase` provides a more natural API for this common case while `SqlWriter`/`SqlReader` remain available for applications that need explicit reader/writer separation.

### Connection URL building with URL-encoded passwords

**Decision:** Build SQLAlchemy connection URLs programmatically with `urllib.parse.quote_plus()` for passwords.

**Rationale:** Database passwords can contain special characters (`@`, `:`, `/`, `%`) that would break URL parsing. URL-encoding ensures any password works correctly. The URL format differs by engine: `postgresql+asyncpg://` for PostgreSQL and `mysql+aiomysql://` for MySQL.

### SSL forced for IAM auth

**Decision:** When `auth_mode` is `"iam"`, SSL is forced to `True` regardless of the `ssl` config key.

**Rationale:** IAM auth tokens are transmitted as the database password. Without SSL, the token would be sent in plaintext, defeating the purpose of IAM auth. AWS RDS IAM auth requires SSL connections. Forcing this at the SDK level prevents misconfiguration.

## Testing Strategy

### Test Files

```
tests/
├── test_sql_types.py               # SqlDatabaseError, SqlConnectionInfo, SqlPasswordAuth, SqlIamAuth, PoolConfig
├── test_sql_params.py              # SqlWriterParam/SqlReaderParam/SqlCredentialsMarker markers, SqlWriter/SqlReader/SqlCredentials aliases, token factories
├── test_sql_helpers.py             # get_sql_writer(), get_sql_reader(), get_sql_credentials()
├── test_sql_instance.py            # SqlDatabaseInstance -- writer()/reader() accessors, fallback, close()
├── test_sql_factory.py             # create_sql_database() -- engine creation, pool config, SSL
├── test_sql_config.py              # Pool presets, resolve_pool_overrides, resolve_pool_config
├── test_sql_credentials.py         # resolve_database_credentials -- password/IAM modes, validation
├── test_sql_layer.py               # SqlDatabaseLayer -- token registration, defaults, dispose
└── integration/
    └── test_sql_postgres.py        # Full integration against Docker PostgreSQL
```

### Unit Tests (no database needed)

**`test_sql_types.py`:**
- SqlDatabaseError has name, message, and resource property
- SqlConnectionInfo construction with all fields
- SqlPasswordAuth construction with password, url, read_url
- SqlIamAuth construction with token, url, read_url
- PoolConfig construction with all fields

**`test_sql_params.py`:**
- `SqlDatabase` alias resolves to `Annotated[AsyncEngine, SqlDatabaseParam()]`
- `SqlWriter` alias resolves to `Annotated[AsyncEngine, SqlWriterParam()]`
- `SqlReader` alias resolves to `Annotated[AsyncEngine, SqlReaderParam()]`
- `SqlCredentials` alias resolves to `Annotated[SqlDatabaseCredentials, SqlCredentialsMarker()]`
- `SqlDatabaseParam` has `resource_type = "sql:writer"` (same as SqlWriterParam)
- `Annotated[AsyncEngine, SqlDatabaseParam("mydb")]` resolves to named database with correct marker
- `Annotated[AsyncEngine, SqlWriterParam("mydb")]` resolves to named writer with correct marker
- `Annotated[AsyncEngine, SqlReaderParam("mydb")]` resolves to named reader with correct marker
- `Annotated[SqlDatabaseCredentials, SqlCredentialsMarker("mydb")]` resolves to named credentials with correct marker
- `sql_writer_token("mydb")` returns `"celerity:sql:writer:mydb"`
- `sql_reader_token("mydb")` returns `"celerity:sql:reader:mydb"`
- `sql_credentials_token("mydb")` returns `"celerity:sql:credentials:mydb"`
- `sql_instance_token("mydb")` returns `"celerity:sql:instance:mydb"`
- DEFAULT_SQL_WRITER_TOKEN, DEFAULT_SQL_READER_TOKEN, DEFAULT_SQL_CREDENTIALS_TOKEN values

**`test_sql_helpers.py`:**
- `get_sql_database()` resolves from container with default writer token
- `get_sql_database(name)` resolves from container with named writer token
- `get_sql_writer()` resolves from container with default token
- `get_sql_writer(name)` resolves from container with custom token
- `get_sql_reader()` resolves from container with default token
- `get_sql_reader(name)` resolves from container with custom token
- `get_sql_credentials()` resolves from container with default token
- `get_sql_credentials(name)` resolves from container with custom token

**`test_sql_instance.py`:**
- `writer()` returns the writer AsyncEngine
- `reader()` returns the reader AsyncEngine when read replica configured
- `reader()` falls back to writer engine when no read replica configured
- `close()` disposes writer engine pool
- `close()` disposes both writer and reader engine pools when read replica configured

**`test_sql_factory.py`:**
- Creates `postgresql+asyncpg` engine for postgres
- Creates `mysql+aiomysql` engine for mysql
- Password mode: static connection URL
- IAM mode: connection function that refreshes token
- Applies pool_size from pool_config.pool_max_size
- Applies pool_timeout from pool_config.acquire_timeout_seconds
- Applies pool_recycle from pool_config.idle_timeout_seconds
- Enables pool_pre_ping
- SSL connect_args for postgres (asyncpg ssl=True)
- SSL connect_args for mysql (aiomysql ssl dict)
- Single engine when no readHost (reader returns same as writer)
- Two engines when readHost present (separate reader engine)

**`test_sql_config.py`:**
- `FUNCTIONS_POOL` preset: min=0, max=2, idle_timeout=1s, acquire_timeout=10s
- `RUNTIME_POOL` preset: min=2, max=10, idle_timeout=30s, acquire_timeout=10s
- `resolve_pool_config("functions")` returns functions preset
- `resolve_pool_config("runtime")` returns runtime preset
- `resolve_pool_overrides` extracts `{configKey}_poolMinSize` override
- `resolve_pool_overrides` extracts `{configKey}_poolMaxSize` override
- `resolve_pool_overrides` extracts `{configKey}_poolIdleTimeout` override
- `resolve_pool_overrides` extracts `{configKey}_poolAcquireTimeout` override
- `resolve_pool_config` with 3-level precedence: explicit > overrides > preset
- `build_connection_url` for postgres: `postgresql+asyncpg://user:pass@host:port/db?ssl=require`
- `build_connection_url` for mysql: `mysql+aiomysql://user:pass@host:port/db?ssl=true`
- `build_connection_url` URL-encodes special characters in password

**`test_sql_credentials.py`:**
- Password mode: resolves all fields from config keys (host, port, database, user, engine, ssl, readHost, password)
- Password mode: defaults (port=5432, engine="postgres", ssl=true, authMode="password")
- Password mode: builds writer URL
- Password mode: builds reader URL when readHost present
- Password mode: read_url is None when no readHost
- IAM mode: forces SSL to true regardless of ssl config key
- IAM mode: resolves platform-specific token provider via _resolve_iam_token_provider()
- IAM mode: returns SqlIamAuth with token_provider (not a static token)
- IAM mode: AWS platform creates RdsIamTokenProvider
- IAM mode: unsupported platform raises SqlDatabaseError
- RdsIamTokenProvider: generates token via `rds.generate_db_auth_token()`
- RdsIamTokenProvider: caches tokens (second call within TTL returns cached token)
- RdsIamTokenProvider: refreshes token after ~14 minute TTL
- IAM mode: builds URLs with token as password
- Validation: raises SqlDatabaseError on missing host
- Validation: raises SqlDatabaseError on missing database
- Validation: raises SqlDatabaseError on missing user
- Validation: raises SqlDatabaseError on missing password in password mode
- Validation: raises SqlDatabaseError on invalid engine value

**`test_sql_layer.py`:**
- No-op when no SQL database resource links
- Creates instance and registers instance token per resource
- Registers writer token per resource
- Registers reader token per resource
- Registers credentials token per resource
- Registers default tokens when single SQL database resource
- Does NOT register default tokens when multiple SQL database resources
- Single engine when no readHost (writer and reader are same engine)
- Two engines when readHost present (writer and reader are different engines)
- Idempotent (second handle call does not re-initialise)
- Passes through to next handler
- `dispose()` calls `close()` on all instances

### Integration Tests (Docker PostgreSQL on port 5499)

**`integration/test_sql_postgres.py`:**

**Global setup:**
- Start PostgreSQL container on port 5499
- Create `test_items` table with columns: `id` (serial primary key), `name` (varchar), `value` (numeric), `category` (varchar), `created_at` (timestamp, default now)
- Seed 5 rows of test data

**Tests:**
- **Credentials:** resolve connection info from config, password auth returns correct URL
- **Engine creation:** create engine and execute `SELECT 1` to verify connectivity
- **Select:** query all rows from test_items, verify count matches seeded data
- **Filter:** query with WHERE clause, verify filtered results
- **Insert + retrieve + delete:** insert a row, retrieve it by name, delete it, verify deletion
- **Update:** update a row's value, verify the change persists
- **Aggregate:** execute `SUM(value)` grouped by category, verify computed totals
- **SqlDatabaseInstance:** create instance, access writer and reader engines, execute queries on each
- **SqlDatabaseInstance close:** verify close disposes engine pools

**Teardown:**
- Drop test_items table
- Stop PostgreSQL container

## Acceptance Criteria

- [ ] SqlDatabaseInstance ABC defined with writer(), reader(), close()
- [ ] SqlDatabaseCredentials ABC defined with get_connection_info(), get_password_auth(), get_iam_auth()
- [ ] SqlConnectionInfo, SqlPasswordAuth, SqlIamAuth data types
- [ ] SqlDatabaseError with resource identifier
- [ ] PoolConfig with FUNCTIONS_POOL and RUNTIME_POOL presets
- [ ] 3-level pool config resolution (explicit > overrides > preset)
- [ ] Connection URL builder for PostgreSQL and MySQL with URL-encoded passwords
- [ ] Credential resolution for password mode with all config keys and defaults
- [ ] SqlIamTokenProvider protocol defined with get_token() method
- [ ] Platform-based IAM token provider resolution via _resolve_iam_token_provider()
- [ ] RdsIamTokenProvider (AWS) in providers/rds/iam.py with lazy boto3 import
- [ ] Credential resolution for IAM mode with forced SSL and token_provider in SqlIamAuth
- [ ] IAM token caching with ~14 minute TTL in RdsIamTokenProvider
- [ ] Unsupported platform raises SqlDatabaseError for IAM auth
- [ ] Engine creation with asyncpg dialect for PostgreSQL
- [ ] Engine creation with aiomysql dialect for MySQL
- [ ] Single engine when no readHost (reader falls back to writer)
- [ ] Two separate engines when readHost is present
- [ ] Pool configuration applied to engines (size, timeout, pre_ping)
- [ ] SSL configuration per engine dialect
- [ ] SqlDatabaseLayer registers per-resource tokens (instance, writer, reader, credentials)
- [ ] SqlDatabaseLayer resolves tracer via contextlib.suppress, available for future engine-level instrumentation
- [ ] SqlDatabaseLayer registers default tokens for single resource
- [ ] SqlDatabaseLayer does not register default tokens for multiple resources
- [ ] SqlDatabaseLayer is idempotent
- [ ] SqlDatabaseLayer dispose calls close on all instances
- [ ] SqlDatabase, SqlWriter, SqlReader, SqlCredentials `Annotated` aliases with marker classes
- [ ] SqlDatabaseParam marker resolves to same token as SqlWriterParam (sql:writer)
- [ ] `Annotated[AsyncEngine, SqlDatabaseParam("name")]`, `Annotated[AsyncEngine, SqlWriterParam("name")]`, `Annotated[AsyncEngine, SqlReaderParam("name")]`, `Annotated[SqlDatabaseCredentials, SqlCredentialsMarker("name")]` for named resources
- [ ] Token factory functions, get_sql_database(), and helper resolvers
- [ ] Full integration test suite against PostgreSQL
