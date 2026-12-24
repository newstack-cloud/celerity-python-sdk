"""Cache ABCs and supporting types."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable


@dataclass(frozen=True)
class SetOptions:
    """Options for the ``set`` operation."""

    ttl_seconds: int | None = None
    if_not_exists: bool = False
    if_exists: bool = False


@dataclass(frozen=True)
class SortedSetMember:
    """A member-score pair for sorted set operations."""

    member: str
    score: float


@dataclass(frozen=True)
class TransactionResult:
    """Result of a cache transaction (MULTI/EXEC)."""

    results: list[Any]


class CacheTransaction(ABC):
    """Queues the writes of a transaction.

    Every method returns the same builder, so a group reads as one statement::

        result = await sessions.transaction(
            lambda tx: tx.set("{user:1}:name", "Ada")
            .incr("{user:1}:visits")
            .expire("{user:1}:name", 3600)
        )

    Writes only.  The cache answers a queued command once the whole group has
    been applied, so there is nothing to read here: a value read inside would be
    one from before the transaction began.  Where a decision depends on what the
    cache currently holds, read before the transaction and guard the write with
    ``if_not_exists`` or ``if_exists``, or take the connection details from the
    credentials provider and use the cache's own check-and-set.

    Nothing here raises.  A command is not sent as it is queued, so there is
    nothing yet to fail; what the group answers, including a command the cache
    refused, comes back in :class:`TransactionResult`.

    Keys are prefixed as they are for a single command, so a transaction writes
    where the rest of an application's writes go.
    """

    # -- Key-Value ---------------------------------------------------------

    @abstractmethod
    def set(self, key: str, value: str, options: SetOptions | None = None) -> CacheTransaction: ...

    @abstractmethod
    def delete(self, key: str) -> CacheTransaction: ...

    @abstractmethod
    def get_set(self, key: str, value: str) -> CacheTransaction: ...

    @abstractmethod
    def append(self, key: str, value: str) -> CacheTransaction: ...

    # -- Counters ----------------------------------------------------------

    @abstractmethod
    def incr(self, key: str, amount: int = 1) -> CacheTransaction: ...

    @abstractmethod
    def decr(self, key: str, amount: int = 1) -> CacheTransaction: ...

    @abstractmethod
    def incr_float(self, key: str, amount: float) -> CacheTransaction: ...

    # -- Hash --------------------------------------------------------------

    @abstractmethod
    def hash_set(self, key: str, fields: dict[str, str]) -> CacheTransaction: ...

    @abstractmethod
    def hash_delete(self, key: str, fields: list[str]) -> CacheTransaction: ...

    @abstractmethod
    def hash_incr(self, key: str, field: str, amount: int = 1) -> CacheTransaction: ...

    # -- List --------------------------------------------------------------

    @abstractmethod
    def list_push(self, key: str, values: list[str], end: str = "right") -> CacheTransaction: ...

    @abstractmethod
    def list_trim(self, key: str, start: int, stop: int) -> CacheTransaction: ...

    # -- Set ---------------------------------------------------------------

    @abstractmethod
    def set_add(self, key: str, members: list[str]) -> CacheTransaction: ...

    @abstractmethod
    def set_remove(self, key: str, members: list[str]) -> CacheTransaction: ...

    # -- Sorted set --------------------------------------------------------

    @abstractmethod
    def sorted_set_add(self, key: str, members: list[SortedSetMember]) -> CacheTransaction: ...

    @abstractmethod
    def sorted_set_remove(self, key: str, members: list[str]) -> CacheTransaction: ...

    @abstractmethod
    def sorted_set_incr(self, key: str, member: str, amount: float) -> CacheTransaction: ...

    # -- Key management ----------------------------------------------------

    @abstractmethod
    def expire(self, key: str, seconds: int) -> CacheTransaction: ...

    @abstractmethod
    def persist(self, key: str) -> CacheTransaction: ...

    @abstractmethod
    def rename(self, key: str, new_key: str) -> CacheTransaction: ...


class Cache(ABC):
    """Per-resource cache handle with a full Redis-like API."""

    # -- Key-Value ---------------------------------------------------------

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

    # -- Batch (cluster-aware) ---------------------------------------------

    @abstractmethod
    async def mget(self, keys: list[str]) -> list[str | None]: ...

    @abstractmethod
    async def mset(self, entries: list[tuple[str, str]]) -> None: ...

    @abstractmethod
    async def mdelete(self, keys: list[str]) -> int: ...

    # -- Key management ----------------------------------------------------

    @abstractmethod
    async def exists(self, key: str) -> bool: ...

    @abstractmethod
    async def expire(self, key: str, seconds: int) -> bool: ...

    @abstractmethod
    async def persist(self, key: str) -> bool: ...

    @abstractmethod
    async def key_type(self, key: str) -> str | None: ...

    @abstractmethod
    async def rename(self, key: str, new_key: str) -> None: ...

    @abstractmethod
    def scan_keys(
        self, match: str | None = None, count: int | None = None
    ) -> AsyncIterator[str]: ...

    # -- Counters ----------------------------------------------------------

    @abstractmethod
    async def incr(self, key: str, amount: int = 1) -> int: ...

    @abstractmethod
    async def decr(self, key: str, amount: int = 1) -> int: ...

    @abstractmethod
    async def incr_float(self, key: str, amount: float) -> float: ...

    # -- Hashes ------------------------------------------------------------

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

    # -- Lists -------------------------------------------------------------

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

    # -- Sets --------------------------------------------------------------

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
    async def set_union(self, keys: list[str]) -> list[str]: ...

    @abstractmethod
    async def set_intersect(self, keys: list[str]) -> list[str]: ...

    @abstractmethod
    async def set_diff(self, keys: list[str]) -> list[str]: ...

    # -- Sorted sets -------------------------------------------------------

    @abstractmethod
    async def sorted_set_add(self, key: str, members: list[SortedSetMember]) -> int: ...

    @abstractmethod
    async def sorted_set_remove(self, key: str, members: list[str]) -> int: ...

    @abstractmethod
    async def sorted_set_score(self, key: str, member: str) -> float | None: ...

    @abstractmethod
    async def sorted_set_rank(
        self, key: str, member: str, *, reverse: bool = False
    ) -> int | None: ...

    @abstractmethod
    async def sorted_set_range(
        self,
        key: str,
        start: int,
        stop: int,
        *,
        reverse: bool = False,
        with_scores: bool = False,
    ) -> list[str] | list[SortedSetMember]: ...

    @abstractmethod
    async def sorted_set_range_by_score(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
        *,
        reverse: bool = False,
        with_scores: bool = False,
        offset: int | None = None,
        count: int | None = None,
    ) -> list[str] | list[SortedSetMember]: ...

    @abstractmethod
    async def sorted_set_incr(self, key: str, member: str, amount: float) -> float: ...

    @abstractmethod
    async def sorted_set_len(self, key: str) -> int: ...

    @abstractmethod
    async def sorted_set_count_by_score(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
    ) -> int:
        """Count the members in a score band without reading them.

        ``min_score`` and ``max_score`` may be ``"-inf"`` and ``"+inf"``, which
        is what a band open at one end is written as.
        """

    @abstractmethod
    async def sorted_set_remove_by_rank(self, key: str, start: int, stop: int) -> int:
        """Remove the members in a position range. Returns the number removed."""

    @abstractmethod
    async def sorted_set_remove_by_score(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
    ) -> int:
        """Remove the members in a score band. Returns the number removed.

        This is what keeps a rate limiter's window the size of the window rather
        than the size of the traffic.
        """

    # -- Transactions ------------------------------------------------------

    @abstractmethod
    async def transaction(
        self,
        fn: Callable[[CacheTransaction], Any],
    ) -> TransactionResult:
        """Apply a group of writes as one.

        The callback is given a :class:`CacheTransaction` whose methods queue
        commands; nothing is sent until it returns.  The result carries what
        each queued command answered, in the order they were queued.

        In cluster mode every key must be on one hash slot, which is checked
        before anything is sent.
        """


class CacheClient(ABC):
    """Top-level cache client managing the Redis connection.

    Resource metadata (key prefix) is resolved at construction time
    so ``cache()`` takes only the logical resource name.
    """

    @abstractmethod
    def cache(self, name: str, key_prefix: str = "") -> Cache:
        """Get a cache handle for a named resource.

        Args:
            name: The logical resource name, used for tracing attributes.
            key_prefix: Prefix applied to every key, which is how a local
                development session keeps two applications on one cache apart.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying connection."""
