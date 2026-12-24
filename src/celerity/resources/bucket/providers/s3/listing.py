"""S3 paginated object listing (async iterator)."""

from __future__ import annotations

import base64
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from celerity.resources.bucket.errors import BucketError
from celerity.resources.bucket.types import (
    ObjectInfo,
    ObjectListing,
    ObjectVersion,
    ObjectVersionListing,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

    from types_aiobotocore_s3.client import S3Client

    from celerity.types.telemetry import CelerityTracer

logger = logging.getLogger("celerity.bucket.s3")


class S3ObjectListing(ObjectListing):
    """Async iterator over S3 ListObjectsV2 pages.

    Lazily fetches pages using ContinuationToken for cursor-based
    pagination. Each page yields individual ObjectInfo items.
    """

    def __init__(
        self,
        client_provider: Callable[[], Awaitable[S3Client]],
        bucket_name: str,
        prefix: str | None,
        max_keys: int | None,
        cursor: str | None,
        tracer: CelerityTracer | None,
    ) -> None:
        self._client_provider = client_provider
        self._bucket_name = bucket_name
        self._prefix = prefix
        self._max_keys = max_keys
        self._continuation_token = _decode_cursor(cursor) if cursor else None
        self._tracer = tracer
        self._done = False
        self._buffer: list[ObjectInfo] = []
        self._buffer_index = 0

    def __aiter__(self) -> AsyncIterator[ObjectInfo]:
        return self

    async def __anext__(self) -> ObjectInfo:
        if self._buffer_index < len(self._buffer):
            item = self._buffer[self._buffer_index]
            self._buffer_index += 1
            return item

        if self._done:
            raise StopAsyncIteration

        await self._fetch_page()

        if not self._buffer:
            raise StopAsyncIteration

        self._buffer_index = 1
        return self._buffer[0]

    @property
    def cursor(self) -> str | None:
        """Base64-encoded continuation token for resuming pagination."""
        if self._done:
            return None
        if self._continuation_token:
            return _encode_cursor(self._continuation_token)
        return None

    async def _fetch_page(self) -> None:
        """Call S3 ListObjectsV2 and populate the buffer."""
        if self._tracer:
            await self._tracer.with_span(
                "celerity.bucket.list_page",
                lambda _span: self._do_fetch_page(),
                attributes={
                    "bucket.name": self._bucket_name,
                    "bucket.prefix": self._prefix or "",
                },
            )
        else:
            await self._do_fetch_page()

    async def _do_fetch_page(self) -> None:
        """Execute the actual ListObjectsV2 call."""
        logger.debug("list_page %s prefix=%s", self._bucket_name, self._prefix)
        params: dict[str, Any] = {"Bucket": self._bucket_name}
        if self._prefix is not None:
            params["Prefix"] = self._prefix
        if self._max_keys is not None:
            params["MaxKeys"] = self._max_keys
        if self._continuation_token is not None:
            params["ContinuationToken"] = self._continuation_token

        try:
            client = await self._client_provider()
            response = await client.list_objects_v2(**params)
        except Exception as exc:
            raise BucketError(f"S3 list_objects_v2 failed: {exc}", cause=exc) from exc

        contents = response.get("Contents", [])
        self._buffer = [_parse_list_entry(entry) for entry in contents]
        self._buffer_index = 0

        self._continuation_token = response.get("NextContinuationToken")
        if not response.get("IsTruncated", False):
            self._done = True


def _encode_cursor(token: str) -> str:
    """Base64-encode an S3 ContinuationToken for use as an opaque cursor."""
    return base64.urlsafe_b64encode(token.encode()).decode()


def _decode_cursor(cursor: str) -> str:
    """Decode a base64 cursor back to an S3 ContinuationToken."""
    return base64.urlsafe_b64decode(cursor.encode()).decode()


def _parse_list_entry(entry: Any) -> ObjectInfo:
    """Map an S3 Contents entry to ObjectInfo."""
    return ObjectInfo(
        key=entry["Key"],
        size=entry.get("Size", 0),
        content_type="",
        last_modified=entry.get("LastModified") or datetime.now(tz=UTC),
        etag=entry.get("ETag", "").strip('"'),
        metadata={},
    )


class S3ObjectVersionListing(ObjectVersionListing):
    """Async iterator over S3 ListObjectVersions pages.

    The same lazy paging as ``S3ObjectListing``, over a call that
    answers with two lists rather than one: the versions and the delete
    markers, which are merged into the order a handler wants.
    """

    def __init__(
        self,
        client_provider: Callable[[], Awaitable[S3Client]],
        bucket_name: str,
        prefix: str | None,
        max_keys: int | None,
        cursor: str | None,
        tracer: CelerityTracer | None,
    ) -> None:
        self._client_provider = client_provider
        self._bucket_name = bucket_name
        self._prefix = prefix
        self._max_keys = max_keys
        self._key_marker = _decode_cursor(cursor) if cursor else None
        self._tracer = tracer
        self._done = False
        self._buffer: list[ObjectVersion] = []
        self._buffer_index = 0

    def __aiter__(self) -> AsyncIterator[ObjectVersion]:
        return self

    async def __anext__(self) -> ObjectVersion:
        if self._buffer_index < len(self._buffer):
            item = self._buffer[self._buffer_index]
            self._buffer_index += 1
            return item

        if self._done:
            raise StopAsyncIteration

        await self._fetch_page()

        if not self._buffer:
            raise StopAsyncIteration

        self._buffer_index = 1
        return self._buffer[0]

    @property
    def cursor(self) -> str | None:
        """Base64-encoded key marker for resuming pagination."""
        if self._done or not self._key_marker:
            return None
        return _encode_cursor(self._key_marker)

    async def _fetch_page(self) -> None:
        if self._tracer:
            await self._tracer.with_span(
                "celerity.bucket.list_versions_page",
                lambda _span: self._do_fetch_page(),
                attributes={
                    "bucket.name": self._bucket_name,
                    "bucket.prefix": self._prefix or "",
                },
            )
        else:
            await self._do_fetch_page()

    async def _do_fetch_page(self) -> None:
        logger.debug("list_versions_page %s prefix=%s", self._bucket_name, self._prefix)
        params: dict[str, Any] = {"Bucket": self._bucket_name}
        if self._prefix is not None:
            params["Prefix"] = self._prefix
        if self._max_keys is not None:
            params["MaxKeys"] = self._max_keys
        if self._key_marker is not None:
            params["KeyMarker"] = self._key_marker

        try:
            client = await self._client_provider()
            response = await client.list_object_versions(**params)
        except Exception as exc:
            raise BucketError(f"S3 list_object_versions failed: {exc}", cause=exc) from exc

        self._buffer = _merge_versions(response)
        self._buffer_index = 0

        self._key_marker = response.get("NextKeyMarker")
        if not response.get("IsTruncated", False):
            self._done = True


def _merge_versions(response: Any) -> list[ObjectVersion]:
    """Merge the two lists S3 answers with, newest first per key.

    S3 returns the versions and the delete markers separately, each
    already ordered by key and then by age, and a handler wants one
    list: a marker is a version of the key as far as it is concerned,
    and what it most often needs to know is which version is the newest
    that is not one. Taking whichever side is older next keeps that
    order without recomputing it, which cannot be done reliably since a
    marker and a version can share a timestamp.
    """
    versions = response.get("Versions", [])
    markers = response.get("DeleteMarkers", [])
    merged: list[ObjectVersion] = []

    v = m = 0
    while v < len(versions) or m < len(markers):
        if _take_version_next(versions, v, markers, m):
            merged.append(_parse_version(versions[v]))
            v += 1
        else:
            merged.append(_parse_marker(markers[m]))
            m += 1
    return merged


def _take_version_next(versions: list[Any], v: int, markers: list[Any], m: int) -> bool:
    if v >= len(versions):
        return False
    if m >= len(markers):
        return True

    version, marker = versions[v], markers[m]
    if version.get("Key") != marker.get("Key"):
        return str(version.get("Key", "")) < str(marker.get("Key", ""))

    # Within one key the newer comes first, which is the order S3 lists each
    # side in, so the later timestamp wins.
    return _modified(version) > _modified(marker)


def _modified(entry: Any) -> datetime:
    return entry.get("LastModified") or datetime.fromtimestamp(0, tz=UTC)


def _parse_version(entry: Any) -> ObjectVersion:
    return ObjectVersion(
        key=entry.get("Key", ""),
        version_id=entry.get("VersionId", ""),
        size=entry.get("Size", 0),
        last_modified=_modified(entry),
        etag=entry.get("ETag", "").strip('"'),
        is_current=entry.get("IsLatest", False),
        is_delete_marker=False,
    )


def _parse_marker(entry: Any) -> ObjectVersion:
    """A marker has no size and no etag, because it has no content."""
    return ObjectVersion(
        key=entry.get("Key", ""),
        version_id=entry.get("VersionId", ""),
        size=0,
        last_modified=_modified(entry),
        etag="",
        is_current=entry.get("IsLatest", False),
        is_delete_marker=True,
    )
