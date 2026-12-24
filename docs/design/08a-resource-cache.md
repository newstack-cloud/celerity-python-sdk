# Phase 8a: Cache Resource (Redis/Valkey)

## Objective

Implement the cache resource abstraction with a Redis provider that supports standalone and cluster modes, password and IAM authentication, TLS, key prefixing, and the full Redis data structure API. Unlike other resources, the cache uses Redis for ALL deploy targets (AWS ElastiCache, GCP Memorystore, Azure Cache for Redis all speak the Redis OSS protocol).

## Dependencies

- Phase 8 (Shared) -- resource links, config, tokens, layer patterns
- `redis[hiredis]` -- async Redis client with cluster support

## Node SDK Reference

- `celerity-node-sdk/packages/cache/src/types.ts` -- Cache, CacheClient ABCs
- `celerity-node-sdk/packages/cache/src/config.ts` -- Connection presets
- `celerity-node-sdk/packages/cache/src/credentials.ts` -- Password/IAM resolution
- `celerity-node-sdk/packages/cache/src/providers/redis/redis-cache-client.ts` -- Standalone vs cluster
- `celerity-node-sdk/packages/cache/src/providers/redis/redis-cache.ts` -- Full implementation (~1150 lines)
- `celerity-node-sdk/packages/cache/src/providers/redis/cluster.ts` -- CRC16 hash slots
- `celerity-node-sdk/packages/cache/src/providers/redis/iam/elasticache-token.ts` -- IAM auth

## Module Layout

```
src/celerity/resources/cache/
├── __init__.py              # Re-exports Cache, CacheClient, get_cache, DEFAULT_CACHE_TOKEN, etc.
├── types.py                 # CacheClient, Cache ABCs, SetOptions, SortedSetMember, etc.
├── errors.py                # CacheError
├── factory.py               # create_cache_client()
├── params.py                # CacheParam marker, CacheResource alias, cache_token(), get_cache()
├── layer.py                 # CacheLayer
├── config.py                # ConnectionConfig, FUNCTIONS_CONNECTION, RUNTIME_CONNECTION, resolution
├── credentials.py           # resolve_cache_credentials(), CacheConnectionInfo, CachePasswordAuth, CacheIamAuth
└── providers/
    └── redis/
        ├── __init__.py
        ├── types.py         # RedisCacheConfig
        ├── client.py        # RedisCacheClient -- standalone vs cluster creation
        ├── cache.py         # RedisCache -- full Cache implementation
        ├── cluster.py       # hash_slot(), group_by_slot(), assert_same_slot()
        └── iam/
            ├── __init__.py
            └── elasticache_token.py  # ElastiCacheTokenProvider (SigV4)
```

## API Surface

### CacheClient ABC

```python
class CacheClient(ABC):
    """Top-level cache client managing the Redis connection.

    Resource metadata (key prefix) is resolved at construction time
    so ``cache()`` takes only the logical resource name.
    """

    @abstractmethod
    def cache(self, name: str) -> Cache:
        """Get a cache handle for a named resource.

        Args:
            name: The logical resource name. The provider resolves
                key prefix and other metadata internally.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the Redis connection."""
```

### Cache ABC

The full Cache ABC covers all Redis data structures:

```python
class Cache(ABC):
    """Per-resource cache handle with full Redis-like API."""

    # Key-Value
    @abstractmethod
    async def get(self, key: str) -> str | None: ...
    @abstractmethod
    async def set(self, key: str, value: str, options: SetOptions | None = None) -> bool: ...
    @abstractmethod
    async def delete(self, key: str) -> bool: ...
    @abstractmethod
    async def ttl(self, key: str) -> int: ...
    @abstractmethod
    async def get_set(self, key: str, value: str) -> str | None: ...
    @abstractmethod
    async def append(self, key: str, value: str) -> int: ...

    # Batch (cluster-aware)
    @abstractmethod
    async def mget(self, keys: list[str]) -> list[str | None]: ...
    @abstractmethod
    async def mset(self, entries: list[tuple[str, str]]) -> None: ...
    @abstractmethod
    async def mdelete(self, keys: list[str]) -> int: ...

    # Key management
    @abstractmethod
    async def exists(self, key: str) -> bool: ...
    @abstractmethod
    async def expire(self, key: str, seconds: int) -> bool: ...
    @abstractmethod
    async def persist(self, key: str) -> bool: ...
    @abstractmethod
    async def key_type(self, key: str) -> str | None: ...
    @abstractmethod
    async def rename(self, key: str, new_key: str) -> None: ...  # cluster: same-slot
    @abstractmethod
    def scan_keys(self, match: str | None = None, count: int | None = None) -> AsyncIterator[str]: ...

    # Counters
    @abstractmethod
    async def incr(self, key: str, amount: int = 1) -> int: ...
    @abstractmethod
    async def decr(self, key: str, amount: int = 1) -> int: ...
    @abstractmethod
    async def incr_float(self, key: str, amount: float) -> float: ...

    # Hashes
    @abstractmethod
    async def hash_get(self, key: str, field: str) -> str | None: ...
    @abstractmethod
    async def hash_set(self, key: str, fields: dict[str, str]) -> None: ...
    @abstractmethod
    async def hash_delete(self, key: str, fields: list[str]) -> int: ...
    @abstractmethod
    async def hash_get_all(self, key: str) -> dict[str, str]: ...
    @abstractmethod
    async def hash_exists(self, key: str, field: str) -> bool: ...
    @abstractmethod
    async def hash_incr(self, key: str, field: str, amount: int = 1) -> int: ...
    @abstractmethod
    async def hash_keys(self, key: str) -> list[str]: ...
    @abstractmethod
    async def hash_len(self, key: str) -> int: ...

    # Lists
    @abstractmethod
    async def list_push(self, key: str, values: list[str], end: str = "right") -> int: ...
    @abstractmethod
    async def list_pop(self, key: str, end: str = "left", count: int = 1) -> list[str]: ...
    @abstractmethod
    async def list_range(self, key: str, start: int, stop: int) -> list[str]: ...
    @abstractmethod
    async def list_len(self, key: str) -> int: ...
    @abstractmethod
    async def list_trim(self, key: str, start: int, stop: int) -> None: ...
    @abstractmethod
    async def list_index(self, key: str, index: int) -> str | None: ...

    # Sets
    @abstractmethod
    async def set_add(self, key: str, members: list[str]) -> int: ...
    @abstractmethod
    async def set_remove(self, key: str, members: list[str]) -> int: ...
    @abstractmethod
    async def set_members(self, key: str) -> list[str]: ...
    @abstractmethod
    async def set_is_member(self, key: str, member: str) -> bool: ...
    @abstractmethod
    async def set_len(self, key: str) -> int: ...
    @abstractmethod
    async def set_union(self, keys: list[str]) -> list[str]: ...      # cluster: same-slot
    @abstractmethod
    async def set_intersect(self, keys: list[str]) -> list[str]: ...   # cluster: same-slot
    @abstractmethod
    async def set_diff(self, keys: list[str]) -> list[str]: ...        # cluster: same-slot

    # Sorted sets
    @abstractmethod
    async def sorted_set_add(self, key: str, members: list[SortedSetMember]) -> int: ...
    @abstractmethod
    async def sorted_set_remove(self, key: str, members: list[str]) -> int: ...
    @abstractmethod
    async def sorted_set_score(self, key: str, member: str) -> float | None: ...
    @abstractmethod
    async def sorted_set_rank(self, key: str, member: str, reverse: bool = False) -> int | None: ...
    @abstractmethod
    async def sorted_set_range(
        self, key: str, start: int, stop: int,
        reverse: bool = False, with_scores: bool = False,
    ) -> list[str] | list[SortedSetMember]: ...
    @abstractmethod
    async def sorted_set_range_by_score(
        self, key: str, min_score: float | str, max_score: float | str,
        reverse: bool = False, with_scores: bool = False,
        offset: int | None = None, count: int | None = None,
    ) -> list[str] | list[SortedSetMember]: ...
    @abstractmethod
    async def sorted_set_incr(self, key: str, member: str, amount: float) -> float: ...
    @abstractmethod
    async def sorted_set_len(self, key: str) -> int: ...

    # Transactions
    @abstractmethod
    async def transaction(self, fn: Any) -> TransactionResult: ...  # cluster: same-slot
```

### Connection Configuration

```python
# celerity/resources/cache/config.py

@dataclass(frozen=True)
class ConnectionConfig:
    connect_timeout_ms: int
    command_timeout_ms: int
    keep_alive_ms: int
    max_retries: int
    retry_delay_ms: int
    lazy_connect: bool

FUNCTIONS_CONNECTION = ConnectionConfig(
    connect_timeout_ms=5_000,
    command_timeout_ms=5_000,
    keep_alive_ms=0,
    max_retries=2,
    retry_delay_ms=100,
    lazy_connect=True,
)

RUNTIME_CONNECTION = ConnectionConfig(
    connect_timeout_ms=10_000,
    command_timeout_ms=0,       # unlimited
    keep_alive_ms=30_000,
    max_retries=10,
    retry_delay_ms=500,
    lazy_connect=False,
)

def resolve_connection_config(
    deploy_target: DeployTarget,
    overrides: dict[str, str] | None = None,
) -> ConnectionConfig:
    """Select preset and apply per-resource overrides from config keys."""
```

### Credential Resolution

```python
# celerity/resources/cache/credentials.py

@dataclass
class CacheConnectionInfo:
    host: str
    port: int
    tls: bool
    cluster_mode: bool
    auth_mode: str          # "password" or "iam"
    user: str | None        # required for IAM
    key_prefix: str
    region: str | None      # required for IAM

@dataclass
class CachePasswordAuth:
    password: str | None    # None for local Valkey with no auth

@dataclass
class CacheIamAuth:
    token_provider: Any     # callable returning fresh tokens

async def resolve_cache_credentials(
    config_namespace: ConfigNamespace,
    config_key: str,
) -> tuple[CacheConnectionInfo, CachePasswordAuth | CacheIamAuth]:
    """Resolve connection info and auth from config keys.

    Config keys read:
        {configKey}_host        (required)
        {configKey}_port        (default 6379)
        {configKey}_authMode    ("password" | "iam", default "password")
        {configKey}_tls         (default "true", forced for IAM)
        {configKey}_clusterMode (default "false")
        {configKey}_user        (required for IAM)
        {configKey}_keyPrefix   (default "")
        {configKey}_authToken   (password mode)
        {configKey}_region      (required for IAM)
    """
```

### Redis Provider -- Cluster Mode

```python
# celerity/resources/cache/providers/redis/cluster.py

# CRC16 CCITT lookup table (256 entries, precomputed)
_CRC16_TABLE: list[int] = [...]

def hash_slot(key: str) -> int:
    """Calculate the Redis Cluster hash slot (0-16383) for a key.

    Supports hash tags: if key contains {tag}, only the content
    between the first { and } is hashed. This enables co-locating
    related keys on the same slot.

    Examples:
        hash_slot("user:123")           -> some slot
        hash_slot("{user}:profile")     -> same slot as {user}:session
        hash_slot("{user}:session")     -> same slot as {user}:profile
    """

def group_by_slot(
    keys: list[str],
) -> dict[int, list[tuple[int, str]]]:
    """Group keys by hash slot, preserving original indices.

    Returns {slot: [(original_index, key), ...]}.
    Used by mget/mset/mdelete to fan out across slots.
    """

def assert_same_slot(keys: list[str]) -> None:
    """Raise CacheError if any keys hash to different slots.

    Used by rename, set_union, set_intersect, set_diff, and transaction.
    """
```

### Redis Provider -- Client Creation

```python
# celerity/resources/cache/providers/redis/client.py

class RedisCacheClient(CacheClient):
    """CacheClient backed by redis-py (standalone or cluster)."""

    def __init__(
        self,
        client: Redis | RedisCluster,
        cluster_mode: bool,
        tracer: Any | None = None,
        key_prefixes: dict[str, str] | None = None,
    ) -> None:
        self._client = client
        self._cluster_mode = cluster_mode
        self._tracer = tracer
        self._key_prefixes = key_prefixes or {}

    def cache(self, name: str) -> Cache:
        return RedisCache(
            client=self._client,
            cluster_mode=self._cluster_mode,
            key_prefix=self._key_prefixes.get(name, ""),
            resource_name=name,
            tracer=self._tracer,
        )

    async def close(self) -> None:
        await self._client.aclose()

async def create_redis_cache_client(
    connection_info: CacheConnectionInfo,
    auth: CachePasswordAuth | CacheIamAuth,
    connection_config: ConnectionConfig,
) -> RedisCacheClient:
    """Create a Redis client (standalone or cluster).

    Standalone: redis.asyncio.Redis(host, port, **opts)
    Cluster:    redis.asyncio.RedisCluster(host, port, read_from_replicas=True, **opts)

    TLS: ssl=True when connection_info.tls is True
    Auth: password for password mode, credential_provider for IAM mode
    Retry: redis.retry.Retry with max_retries and retry_delay
    """
```

### Redis Provider -- Cache Implementation

The `RedisCache` class (~400-500 lines in Python) implements every `Cache` method:

**Standalone operations** delegate directly to `redis-py` commands.

**Cluster-aware operations** use the slot helpers:

```python
class RedisCache(Cache):
    def __init__(self, client, cluster_mode, key_prefix): ...

    # Key prefixing
    def _prefix(self, key: str) -> str: ...
    def _prefix_keys(self, keys: list[str]) -> list[str]: ...
    def _strip_prefix(self, key: str) -> str: ...

    # Cluster-aware batch
    async def mget(self, keys: list[str]) -> list[str | None]:
        if not self._cluster_mode:
            return await self._client.mget(self._prefix_keys(keys))
        # Fan out by slot, reassemble in original order
        slots = group_by_slot(self._prefix_keys(keys))
        results: list[str | None] = [None] * len(keys)
        for slot_keys in slots.values():
            slot_values = await self._client.mget([k for _, k in slot_keys])
            for (orig_idx, _), val in zip(slot_keys, slot_values):
                results[orig_idx] = val
        return results

    async def mset(self, entries: list[tuple[str, str]]) -> None:
        prefixed = [(self._prefix(k), v) for k, v in entries]
        if not self._cluster_mode:
            await self._client.mset(dict(prefixed))
            return
        # Group by slot
        slots: dict[int, dict[str, str]] = {}
        for key, val in prefixed:
            slot = hash_slot(key)
            slots.setdefault(slot, {})[key] = val
        for slot_entries in slots.values():
            await self._client.mset(slot_entries)

    async def rename(self, key: str, new_key: str) -> None:
        pk, pnk = self._prefix(key), self._prefix(new_key)
        if self._cluster_mode:
            assert_same_slot([pk, pnk])
        await self._client.rename(pk, pnk)

    async def set_union(self, keys: list[str]) -> list[str]:
        prefixed = self._prefix_keys(keys)
        if self._cluster_mode:
            assert_same_slot(prefixed)
        return await self._client.sunion(*prefixed)

    def scan_keys(self, match=None, count=None) -> AsyncIterator[str]:
        pattern = match or f"{self._key_prefix}*"
        if self._cluster_mode:
            return self._cluster_scan(pattern, count)
        return self._standalone_scan(pattern, count)

    async def _cluster_scan(self, pattern, count):
        """Iterate all master nodes individually."""
        for node in self._client.get_primaries():
            async for key in node.scan_iter(match=pattern, count=count):
                yield self._strip_prefix(key)

    async def transaction(self, fn) -> TransactionResult:
        # fn receives a pipeline object, returns list of watched keys
        # In cluster mode: validate all keys are in same slot
        ...
```

### IAM Token Provider

```python
# celerity/resources/cache/providers/redis/iam/elasticache_token.py

class ElastiCacheTokenProvider:
    """Generates SigV4 presigned tokens for ElastiCache IAM auth.

    Creates presigned GET request to:
        https://{cache_id}/?Action=connect&User={user_id}

    Tokens are valid for 15 minutes. Cached for ~14 minutes
    to ensure refresh before expiry.

    Uses botocore.auth.SigV4Auth (lazy import).
    """

    def __init__(self, cache_id: str, user_id: str, region: str) -> None: ...

    async def get_token(self) -> str:
        """Return a fresh or cached IAM auth token."""

    def _generate_token(self) -> str:
        """Generate a new SigV4 presigned token using botocore."""
```

### Key Prefix Validation

```python
def validate_key_prefix(prefix: str) -> None:
    """Raise CacheError if prefix contains { or }.

    Hash tags in the prefix would corrupt cluster hash slot
    calculation for all keys.
    """
    if "{" in prefix or "}" in prefix:
        raise CacheError(
            f"Key prefix must not contain '{{' or '}}': {prefix!r}"
        )
```

## Design Decisions

### `redis-py` async for all Redis operations

**Decision:** Use `redis[hiredis]` with `redis.asyncio.Redis` (standalone) and `redis.asyncio.RedisCluster` (cluster).

**Rationale:** `redis-py` is the standard Python Redis client. It has native async support, native `RedisCluster` (unlike the now-merged `aioredis`), async credential providers (for IAM token refresh), and the `hiredis` C extension for parsing performance.

### Cluster mode fan-out vs cross-slot errors

**Decision:** `mget`/`mset`/`mdelete` transparently fan out across slots. `rename`, set operations, and transactions validate same-slot and raise `CacheError`.

**Rationale:** Matches the Node SDK behaviour. Fan-out for read/write batch operations is safe and expected. Cross-slot operations that would silently produce wrong results (rename, set union) must fail explicitly.

### Lazy botocore import for IAM

**Decision:** `ElastiCacheTokenProvider` lazily imports `botocore` only when IAM auth is needed.

**Rationale:** `botocore` is a heavy dependency. Applications using password auth or running locally shouldn't pay the import cost. The lazy import is in the token provider constructor.

### Key prefix hash tag validation

**Decision:** Reject prefixes containing `{` or `}` at `RedisCache` construction time.

**Rationale:** A prefix like `myapp{` would break hash tag parsing for every key, causing unpredictable slot assignment in cluster mode. Fail early with a clear error.

## Testing Strategy

### Test files

```
tests/
├── test_cache_types.py              # CacheError, SetOptions, SortedSetMember, TransactionResult
├── test_cache_params.py             # CacheParam marker, CacheResource alias, cache_token(), DEFAULT_CACHE_TOKEN, get_cache()
├── test_cache_config.py             # ConnectionConfig presets, resolve_connection_config()
├── test_cache_credentials.py        # resolve_cache_credentials: password/IAM modes, validation
├── test_cache_cluster.py            # hash_slot(), group_by_slot(), assert_same_slot()
├── test_cache_provider.py           # RedisCache unit tests (mock redis client)
├── test_cache_layer.py              # CacheLayer: token registration, default token, idempotent
└── integration/
    └── test_cache_redis.py          # Full integration against Docker Valkey
```

### Unit Tests (no Redis needed)

**`test_cache_types.py`:**
- CacheError has name, message, and `cache` property
- SetOptions construction with TTL, if_not_exists, if_exists
- SortedSetMember construction
- TransactionResult construction

**`test_cache_config.py`:**
- `FUNCTIONS_CONNECTION` preset values match spec
- `RUNTIME_CONNECTION` preset values match spec
- `resolve_connection_config("functions")` returns functions preset
- `resolve_connection_config("runtime")` returns runtime preset
- Per-resource config key overrides are applied

**`test_cache_credentials.py`:**
- Password mode: resolves host, port, TLS, key prefix, auth token
- Password mode: defaults (port=6379, tls=true, clusterMode=false, keyPrefix="")
- Password mode: auth token can be None (local Valkey)
- IAM mode: forces TLS=true
- IAM mode: requires user and region
- IAM mode: returns token provider
- Validation: raises on missing host

**`test_cache_cluster.py`:**
- `hash_slot("foo")` matches known CRC16 value
- `hash_slot("{user}:profile")` == `hash_slot("{user}:session")`
- `hash_slot("no-tag")` != `hash_slot("different-key")` (generally)
- Empty hash tag `{}` uses full key
- `group_by_slot(["a", "b", "c"])` groups correctly, preserves indices
- `assert_same_slot(["{x}:1", "{x}:2"])` passes
- `assert_same_slot(["a", "b"])` raises CacheError (different slots)

**`test_cache_provider.py`:**
- **Key-value:** get/set (with TTL, if_not_exists, if_exists), delete, get_set, append
- **Key prefix:** all operations apply prefix, scan strips prefix
- **Key prefix validation:** rejects `{` and `}`
- **Batch standalone:** mget, mset, mdelete delegate to single calls
- **Batch cluster:** mget fans out by slot, reassembles in order
- **Batch cluster:** mset groups by slot
- **Batch cluster:** mdelete groups by slot
- **Key management:** exists, expire, persist, key_type, rename
- **Rename cluster:** validates same-slot
- **Scan standalone:** delegates to scan_iter
- **Scan cluster:** iterates all master nodes
- **Counters:** incr, decr, incr_float
- **Hashes:** hash_get, hash_set, hash_delete, hash_get_all, hash_exists, hash_incr, hash_keys, hash_len
- **Lists:** list_push (left/right), list_pop (left/right, count), list_range, list_len, list_trim, list_index
- **Sets:** set_add, set_remove, set_members, set_is_member, set_len
- **Set operations cluster:** set_union/intersect/diff validate same-slot
- **Sorted sets:** sorted_set_add, sorted_set_remove, sorted_set_score, sorted_set_rank, sorted_set_range (with/without scores, reverse), sorted_set_range_by_score, sorted_set_incr, sorted_set_len
- **Transactions:** pipeline MULTI/EXEC, cluster validates same-slot
- **Error wrapping:** Redis errors wrapped in CacheError

**`test_cache_layer.py`:**
- No-op when no cache resource links
- Creates client and registers per-resource cache token
- Registers default token when single cache resource
- Does NOT register default token when multiple cache resources
- Idempotent (second handle call doesn't re-init)
- Passes through to next handler
- Registers credentials token per resource
- `dispose()` calls `client.close()`

### Integration Tests (Docker Valkey on port 6399)

**`integration/test_cache_redis.py`:**
- **Key-value:** set -> get -> delete round-trip, TTL set/get, getSet, append
- **Batch:** mget/mset/mdelete with multiple keys
- **Key management:** exists (true/false), expire, persist, type, rename
- **Scan:** iterate keys with prefix/match
- **Counters:** incr/decr/incrFloat
- **Hashes:** hset -> hget -> hgetall -> hdel -> hkeys -> hlen
- **Lists:** lpush/rpush -> lrange -> lpop/rpop -> ltrim -> lindex
- **Sets:** sadd -> smembers -> sismember -> sunion/sinter/sdiff
- **Sorted sets:** zadd -> zrange (with scores) -> zscore -> zrank -> zrangebyscore -> zincrby
- **Transactions:** MULTI/EXEC with watched keys
- **Error cases:** operations on wrong type

**Global setup:** Clean `test:*` keys before/after each test.

## Acceptance Criteria

- [ ] CacheClient and Cache ABCs defined with all methods
- [ ] CacheError with resource identifier
- [ ] ConnectionConfig presets for functions and runtime
- [ ] Credential resolution for password and IAM modes
- [ ] Redis standalone client creation with TLS, auth, retry
- [ ] Redis cluster client creation with `RedisCluster`
- [ ] CRC16 hash slot calculation with hash tag support
- [ ] `group_by_slot` and `assert_same_slot` helpers
- [ ] `mget`/`mset`/`mdelete` fan out by slot in cluster mode
- [ ] `rename`/`set_union`/`set_intersect`/`set_diff`/`transaction` validate same-slot
- [ ] `scan_keys` iterates all master nodes in cluster mode
- [ ] Key prefix applied/stripped correctly, validated for hash tags
- [ ] ElastiCache IAM token provider with SigV4 and caching
- [ ] CacheLayer registers per-resource and default tokens
- [ ] Full integration test suite against Valkey
- [ ] All operations wrapped in CacheError on failure
