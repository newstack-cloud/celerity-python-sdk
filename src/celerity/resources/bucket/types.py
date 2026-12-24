"""Bucket abstract types and option dataclasses."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Sequence
    from datetime import datetime


@dataclass(frozen=True)
class ObjectInfo:
    """Metadata about a stored object."""

    key: str
    size: int
    content_type: str
    last_modified: datetime
    etag: str
    metadata: dict[str, str]
    version_id: str | None = None
    """The version this describes, on a bucket with versioning enabled.

    ``None`` where versioning is off, and ``None`` in a listing: a
    listing reports the current version of each key, so there is no
    version to name.
    """


@dataclass
class GetObjectResult:
    """Result of a get operation with streaming body."""

    body: AsyncIterator[bytes]
    """The object's content.

    Where a range was asked for this is that part of the object rather
    than the whole of it.
    """

    info: ObjectInfo
    """What the store knows about the object.

    ``size`` is the whole object's even where a range was read, since
    that is what the store reports. How many bytes ``body`` yields is
    :attr:`content_length`.
    """

    content_length: int
    """How many bytes ``body`` yields.

    For a ranged read this is the part rather than the whole, and it is
    equal to ``info.size`` for a read of the whole object.

    Worth reading rather than working out from the range asked for,
    which takes a clamp and a special case: a range with no end reads to
    the end of the object, and a store satisfies a range whose end is
    past the object with the bytes that are left rather than refusing
    it. A handler answering an HTTP range request has what it needs in
    this and ``info.size``, the last byte being
    ``range_start + content_length - 1``.
    """

    async def read(self) -> bytes:
        """Consume the entire body into bytes."""
        chunks: list[bytes] = []
        async for chunk in self.body:
            chunks.append(chunk)
        return b"".join(chunks)

    async def read_text(self, encoding: str = "utf-8") -> str:
        """Consume the entire body into a string."""
        return (await self.read()).decode(encoding)


@dataclass(frozen=True)
class ObjectRef:
    """A reference to one object, and optionally to one version of it."""

    key: str
    version_id: str | None = None
    """One version of it. ``None`` means the current one."""


@dataclass(frozen=True)
class ObjectVersion:
    """One version of one stored object."""

    key: str
    version_id: str
    size: int
    last_modified: datetime
    etag: str
    is_current: bool
    """Whether this is the version a read that names none returns."""

    is_delete_marker: bool
    """Whether this version records a deletion rather than content.

    There is nothing to read: it is what makes the versions under it
    stop being found, and removing it is what brings them back.
    """


@dataclass(frozen=True)
class InfoOptions:
    """Options for a metadata read."""

    version_id: str | None = None
    """Describe one version rather than the current one."""


@dataclass(frozen=True)
class ExistsOptions:
    """Options for a presence check."""

    version_id: str | None = None
    """Ask whether one version is there rather than whether the key
    holds a current version."""


@dataclass(frozen=True)
class DeleteOptions:
    """Options for a delete."""

    version_id: str | None = None
    """Remove one version for good rather than hiding the current one
    behind a delete marker. ``None`` deletes the current version."""


@dataclass(frozen=True)
class DeleteFailure:
    """An object the store refused to remove."""

    ref: ObjectRef
    code: str
    message: str


@dataclass(frozen=True)
class DeleteUnsent:
    """An object the store was never able to answer for.

    Either the request carrying it did not complete, or an earlier one
    did not and the rest were not attempted.
    """

    ref: ObjectRef
    error: Exception
    """What stopped the delete, the same for every unsent reference."""


@dataclass(frozen=True)
class DeleteManyResult:
    """Result of deleting several objects.

    Every reference handed over appears in exactly one of the three
    lists, so a caller works out what to do next by reading them rather
    than by comparing them against what it asked for.
    """

    deleted: list[ObjectRef] = field(default_factory=list)
    failed: list[DeleteFailure] = field(default_factory=list)
    unsent: list[DeleteUnsent] = field(default_factory=list)


class ObjectVersionListing(ABC):
    """Async iterator over object versions, with cursor-based pagination."""

    @abstractmethod
    def __aiter__(self) -> AsyncIterator[ObjectVersion]: ...

    @abstractmethod
    async def __anext__(self) -> ObjectVersion: ...

    @property
    @abstractmethod
    def cursor(self) -> str | None:
        """The continuation token for resuming pagination."""


@dataclass(frozen=True)
class GetObjectOptions:
    """Options for get operations."""

    range_start: int | None = None
    range_end: int | None = None
    version_id: str | None = None
    """Read one version rather than the current one.

    A bucket without versioning has nothing to name, and reports the
    version asked for as a missing object.
    """


@runtime_checkable
class ByteReader(Protocol):
    """A file-like object open for reading bytes.

    ``read`` may be a coroutine function, so an async file object is one
    of these too.
    """

    def read(self, size: int = -1, /) -> bytes | Awaitable[bytes]: ...


type PutObjectBody = str | bytes | bytearray | AsyncIterable[bytes] | ByteReader
"""The body of an object to store.

A string, bytes or a bytearray is held whole in memory and stored in a
single request. A stream — an async iterable of byte chunks, or a file
object open for reading bytes — is read and stored in parts, so its
length need not be known in advance and the object may exceed the limit
a provider puts on a single request.
"""


@dataclass(frozen=True)
class PutObjectOptions:
    """Options for put operations."""

    content_type: str | None = None
    metadata: dict[str, str] | None = None


@dataclass(frozen=True)
class PutObjectResult:
    """What the provider recorded about a stored object."""

    etag: str | None = None
    version_id: str | None = None


@dataclass(frozen=True)
class ListObjectsOptions:
    """Options for list operations."""

    prefix: str | None = None
    max_keys: int | None = None
    cursor: str | None = None


@dataclass(frozen=True)
class CopyDestination:
    """Where a copy puts the object.

    A handle rather than the store's own name for the other bucket,
    because the name a deployment gave a bucket is not something a
    handler is written against: it names blueprint resources and takes
    handles for them. The two have to be the same provider's, since the
    store does the copying and one service cannot reach into another's.
    """

    key: str
    """What the copy is stored under."""

    store: Bucket | None = None
    """Another bucket to copy into, taken the same way this one was.
    ``None`` copies within the same bucket."""


@dataclass(frozen=True)
class CopyObjectOptions:
    """Options for copy operations.

    The copy carries the source's content type and metadata where
    neither is given. Giving either replaces both, which is what the
    stores do: the two travel together, so there is no way to override
    one and inherit the other.
    """

    metadata: dict[str, str] | None = None
    content_type: str | None = None


@dataclass(frozen=True)
class CopyObjectResult:
    """What the provider recorded about the object a copy created."""

    etag: str | None = None
    version_id: str | None = None


@dataclass(frozen=True)
class SignUrlOptions:
    """Options for presigned URL generation."""

    expires_in: int = 3600
    method: str = "get"
    content_type: str | None = None
    """The content type an upload is expected to carry.

    Signed into a ``put`` URL where the provider supports it, so an
    upload declaring something else is refused. Ignored for ``get``.
    """


@dataclass(frozen=True)
class SignedUrl:
    """A presigned URL and the moment it stops working."""

    url: str
    expires_at: datetime


class ObjectListing(ABC):
    """Async iterator over object listing results with cursor-based pagination."""

    @abstractmethod
    def __aiter__(self) -> AsyncIterator[ObjectInfo]: ...

    @abstractmethod
    async def __anext__(self) -> ObjectInfo: ...

    @property
    @abstractmethod
    def cursor(self) -> str | None:
        """The continuation token for resuming pagination."""


class Bucket(ABC):
    """Per-bucket handle with full object storage API."""

    @abstractmethod
    async def get(
        self,
        key: str,
        options: GetObjectOptions | None = None,
    ) -> GetObjectResult | None:
        """Get an object by key. Returns None if not found."""

    @abstractmethod
    async def put(
        self,
        key: str,
        body: PutObjectBody,
        options: PutObjectOptions | None = None,
    ) -> PutObjectResult:
        """Put an object. String bodies are encoded to UTF-8.

        A stream body is stored in parts, so a large object is never
        held whole in memory. See :data:`PutObjectBody`.
        """

    @abstractmethod
    async def delete(self, key: str, options: DeleteOptions | None = None) -> None:
        """Delete an object by key. No error if the key does not exist.

        On a bucket with versioning enabled this hides the current
        version behind a delete marker rather than removing anything:
        the versions stay and a read stops finding them. Naming a
        version in ``options`` removes that one for good.
        """

    @abstractmethod
    async def delete_many(self, refs: Sequence[ObjectRef]) -> DeleteManyResult:
        """Delete several objects in as few requests as the store allows.

        Every reference handed over appears in exactly one of the
        result's three lists, so a caller reads what to do next rather
        than working it out by comparing the result against what it
        asked for. The store refuses some keys and takes others, and a
        request can fail with earlier ones already deleted.
        """

    @abstractmethod
    async def info(self, key: str, options: InfoOptions | None = None) -> ObjectInfo | None:
        """Get object metadata (head). Returns None if not found."""

    @abstractmethod
    async def exists(self, key: str, options: ExistsOptions | None = None) -> bool:
        """Check if an object exists.

        Naming a version asks a different question. Without one this is
        about the current version, which on a versioned bucket is
        ``False`` where the newest version is a delete marker, even
        though every version under it is still there. With one it is
        about that version, which can be there while the current one is
        not.
        """

    @abstractmethod
    def list(
        self,
        options: ListObjectsOptions | None = None,
    ) -> ObjectListing:
        """List objects with cursor-based pagination.

        Lists the current version of each key. Use ``list_versions`` to
        see what else a versioned bucket holds.
        """

    @abstractmethod
    def list_versions(
        self,
        options: ListObjectsOptions | None = None,
    ) -> ObjectVersionListing:
        """List the versions of the objects, newest first per key.

        Every version of every matching key, including the delete
        markers a delete left behind, which is what a handler restoring
        something needs: the version to read is the newest one that is
        not a marker. A bucket without versioning answers with one
        version per key.
        """

    @abstractmethod
    async def copy(
        self,
        source_key: str,
        destination: CopyDestination,
        options: CopyObjectOptions | None = None,
    ) -> CopyObjectResult:
        """Copy an object within the same bucket or into another.

        The copy is performed by the provider: no data passes through
        the caller, so an object too large to hold is no harder to copy
        than a small one.
        """

    @abstractmethod
    async def sign_url(
        self,
        key: str,
        options: SignUrlOptions | None = None,
    ) -> SignedUrl:
        """Generate a presigned URL for reading or writing an object."""


class ObjectStorage(ABC):
    """Top-level object storage client managing the provider session.

    Resource name to provider-specific identifier mapping (e.g. S3
    bucket name, GCS bucket name) is resolved at construction time
    so ``bucket()`` takes only the logical resource name.
    """

    @abstractmethod
    def bucket(self, name: str) -> Bucket:
        """Get a bucket handle for a named resource.

        Args:
            name: The logical resource name. The provider maps this
                to a physical identifier internally.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying provider session."""
