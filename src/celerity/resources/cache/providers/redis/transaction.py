"""The transaction builders, which queue writes rather than sending them."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from celerity.resources.cache.types import CacheTransaction, SetOptions, SortedSetMember

if TYPE_CHECKING:
    from collections.abc import Callable


class RecordingTransaction(CacheTransaction):
    """Collects the keys a transaction would touch, without queueing anything.

    Run before the real pipeline so that keys on different hash slots can be
    refused before anything is sent.  Checking as commands were queued would
    have the first command already in the pipeline by the time the second was
    found to be on another slot.

    Running the caller's function twice is safe because nothing on the builder
    returns a value, so there is nothing for it to branch on.
    """

    def __init__(self, prefix: Callable[[str], str]) -> None:
        self._prefix = prefix
        self.keys: list[str] = []

    def _with(self, *keys: str) -> CacheTransaction:
        self.keys.extend(self._prefix(key) for key in keys)
        return self

    def set(self, key: str, value: str, options: SetOptions | None = None) -> CacheTransaction:
        return self._with(key)

    def delete(self, key: str) -> CacheTransaction:
        return self._with(key)

    def get_set(self, key: str, value: str) -> CacheTransaction:
        return self._with(key)

    def append(self, key: str, value: str) -> CacheTransaction:
        return self._with(key)

    def incr(self, key: str, amount: int = 1) -> CacheTransaction:
        return self._with(key)

    def decr(self, key: str, amount: int = 1) -> CacheTransaction:
        return self._with(key)

    def incr_float(self, key: str, amount: float) -> CacheTransaction:
        return self._with(key)

    def hash_set(self, key: str, fields: dict[str, str]) -> CacheTransaction:
        return self._with(key)

    def hash_delete(self, key: str, fields: list[str]) -> CacheTransaction:
        return self._with(key)

    def hash_incr(self, key: str, field: str, amount: int = 1) -> CacheTransaction:
        return self._with(key)

    def list_push(self, key: str, values: list[str], end: str = "right") -> CacheTransaction:
        return self._with(key)

    def list_trim(self, key: str, start: int, stop: int) -> CacheTransaction:
        return self._with(key)

    def set_add(self, key: str, members: list[str]) -> CacheTransaction:
        return self._with(key)

    def set_remove(self, key: str, members: list[str]) -> CacheTransaction:
        return self._with(key)

    def sorted_set_add(self, key: str, members: list[SortedSetMember]) -> CacheTransaction:
        return self._with(key)

    def sorted_set_remove(self, key: str, members: list[str]) -> CacheTransaction:
        return self._with(key)

    def sorted_set_incr(self, key: str, member: str, amount: float) -> CacheTransaction:
        return self._with(key)

    def expire(self, key: str, seconds: int) -> CacheTransaction:
        return self._with(key)

    def persist(self, key: str) -> CacheTransaction:
        return self._with(key)

    def rename(self, key: str, new_key: str) -> CacheTransaction:
        return self._with(key, new_key)


class PipelineTransaction(CacheTransaction):
    """Queues the writes of a transaction onto the real pipeline.

    Every key goes through the cache's own prefix, the same way a single command
    does, so a transaction on a development session's cache writes where the
    rest of that session's writes go rather than into another application's
    keys.
    """

    def __init__(self, pipe: Any, prefix: Callable[[str], str]) -> None:
        self._pipe = pipe
        self._prefix = prefix
        self.queued = 0

    def _done(self) -> CacheTransaction:
        self.queued += 1
        return self

    def set(self, key: str, value: str, options: SetOptions | None = None) -> CacheTransaction:
        opts = options or SetOptions()
        self._pipe.set(
            self._prefix(key),
            value,
            ex=opts.ttl_seconds,
            nx=opts.if_not_exists or None,
            xx=opts.if_exists or None,
        )
        return self._done()

    def delete(self, key: str) -> CacheTransaction:
        self._pipe.delete(self._prefix(key))
        return self._done()

    def get_set(self, key: str, value: str) -> CacheTransaction:
        self._pipe.getset(self._prefix(key), value)
        return self._done()

    def append(self, key: str, value: str) -> CacheTransaction:
        self._pipe.append(self._prefix(key), value)
        return self._done()

    def incr(self, key: str, amount: int = 1) -> CacheTransaction:
        self._pipe.incrby(self._prefix(key), amount)
        return self._done()

    def decr(self, key: str, amount: int = 1) -> CacheTransaction:
        self._pipe.decrby(self._prefix(key), amount)
        return self._done()

    def incr_float(self, key: str, amount: float) -> CacheTransaction:
        self._pipe.incrbyfloat(self._prefix(key), amount)
        return self._done()

    def hash_set(self, key: str, fields: dict[str, str]) -> CacheTransaction:
        self._pipe.hset(self._prefix(key), mapping=fields)
        return self._done()

    def hash_delete(self, key: str, fields: list[str]) -> CacheTransaction:
        self._pipe.hdel(self._prefix(key), *fields)
        return self._done()

    def hash_incr(self, key: str, field: str, amount: int = 1) -> CacheTransaction:
        self._pipe.hincrby(self._prefix(key), field, amount)
        return self._done()

    def list_push(self, key: str, values: list[str], end: str = "right") -> CacheTransaction:
        push = self._pipe.rpush if end == "right" else self._pipe.lpush
        push(self._prefix(key), *values)
        return self._done()

    def list_trim(self, key: str, start: int, stop: int) -> CacheTransaction:
        self._pipe.ltrim(self._prefix(key), start, stop)
        return self._done()

    def set_add(self, key: str, members: list[str]) -> CacheTransaction:
        self._pipe.sadd(self._prefix(key), *members)
        return self._done()

    def set_remove(self, key: str, members: list[str]) -> CacheTransaction:
        self._pipe.srem(self._prefix(key), *members)
        return self._done()

    def sorted_set_add(self, key: str, members: list[SortedSetMember]) -> CacheTransaction:
        self._pipe.zadd(
            self._prefix(key),
            {member.member: member.score for member in members},
        )
        return self._done()

    def sorted_set_remove(self, key: str, members: list[str]) -> CacheTransaction:
        self._pipe.zrem(self._prefix(key), *members)
        return self._done()

    def sorted_set_incr(self, key: str, member: str, amount: float) -> CacheTransaction:
        self._pipe.zincrby(self._prefix(key), amount, member)
        return self._done()

    def expire(self, key: str, seconds: int) -> CacheTransaction:
        self._pipe.expire(self._prefix(key), seconds)
        return self._done()

    def persist(self, key: str) -> CacheTransaction:
        self._pipe.persist(self._prefix(key))
        return self._done()

    def rename(self, key: str, new_key: str) -> CacheTransaction:
        self._pipe.rename(self._prefix(key), self._prefix(new_key))
        return self._done()
