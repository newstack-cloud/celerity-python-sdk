"""Storing an object body, in one request or in parts."""

from __future__ import annotations

import asyncio
import inspect
import logging
from typing import TYPE_CHECKING, Any

from celerity.resources.bucket.errors import BucketError
from celerity.resources.bucket.types import PutObjectResult

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from types_aiobotocore_s3.client import S3Client
    from types_aiobotocore_s3.type_defs import CompletedPartTypeDef

    from celerity.resources.bucket.types import PutObjectBody

logger = logging.getLogger("celerity.bucket.s3")

PART_SIZE = 5 * 1024 * 1024
"""The size of every part but the last.

S3's own floor on a part, so this is the smallest upload that can be cut
into more than one piece.
"""


async def put_body(
    client: S3Client,
    params: dict[str, Any],
    body: PutObjectBody,
    part_size: int = PART_SIZE,
) -> PutObjectResult:
    """Store ``body`` under the key named by ``params``.

    A body whose length is already known goes in a single request. A
    stream is read a part at a time: it is uploaded in parts if it turns
    out to be larger than one, and in a single request if it does not,
    so a small stream costs no more than a small buffer does.

    Args:
        client: The S3 client to store with.
        params: ``Bucket``, ``Key`` and any ``ContentType`` or
            ``Metadata`` to store alongside the body.
        body: The object's content.
        part_size: The size of every part but the last.

    Returns:
        What the provider recorded about the stored object.

    Raises:
        BucketError: If the provider refuses the upload.
    """
    if isinstance(body, str | bytes | bytearray):
        return await _put_object(client, params, _as_bytes(body))

    parts = _as_parts(body, part_size)
    first = await anext(parts, None)
    if first is None:
        return await _put_object(client, params, b"")
    second = await anext(parts, None)
    if second is None:
        return await _put_object(client, params, first)
    return await _put_in_parts(client, params, _prepend([first, second], parts))


def _as_bytes(body: str | bytes | bytearray) -> bytes:
    if isinstance(body, str):
        return body.encode("utf-8")
    return bytes(body)


async def _put_object(
    client: S3Client,
    params: dict[str, Any],
    body: bytes,
) -> PutObjectResult:
    try:
        response = await client.put_object(**params, Body=body)
    except Exception as exc:
        raise BucketError(f"S3 put_object failed: {exc}", cause=exc) from exc

    return PutObjectResult(
        etag=response.get("ETag"),
        version_id=response.get("VersionId"),
    )


async def _put_in_parts(
    client: S3Client,
    params: dict[str, Any],
    parts: AsyncIterator[bytes],
) -> PutObjectResult:
    """Upload each part, then ask the provider to assemble them."""
    try:
        created = await client.create_multipart_upload(**params)
    except Exception as exc:
        raise BucketError(f"S3 create_multipart_upload failed: {exc}", cause=exc) from exc

    upload_id = created["UploadId"]
    bucket, key = params["Bucket"], params["Key"]
    logger.debug("multipart upload %s %s id=%s", bucket, key, upload_id)

    try:
        uploaded = await _upload_parts(client, bucket, key, upload_id, parts)
        response = await client.complete_multipart_upload(
            Bucket=bucket,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": uploaded},
        )
    except Exception as exc:
        # The parts already uploaded are stored, and charged for, until the
        # upload they belong to is either completed or abandoned. Nothing
        # else will abandon this one, so a failure here has to.
        await _abort(client, bucket, key, upload_id)
        raise BucketError(f"S3 multipart upload failed: {exc}", cause=exc) from exc

    return PutObjectResult(
        etag=response.get("ETag"),
        version_id=response.get("VersionId"),
    )


async def _upload_parts(
    client: S3Client,
    bucket: str,
    key: str,
    upload_id: str,
    parts: AsyncIterator[bytes],
) -> list[CompletedPartTypeDef]:
    """Upload the parts in order, collecting what completion needs."""
    uploaded: list[CompletedPartTypeDef] = []
    async for number, part in _numbered(parts):
        response = await client.upload_part(
            Bucket=bucket,
            Key=key,
            UploadId=upload_id,
            PartNumber=number,
            Body=part,
        )
        uploaded.append({"ETag": response["ETag"], "PartNumber": number})
    return uploaded


async def _abort(client: S3Client, bucket: str, key: str, upload_id: str) -> None:
    """Abandon an upload, keeping the failure that led here.

    A failure to abandon is reported rather than raised: the caller is
    owed the error that made the upload fail, not this one.
    """
    try:
        await client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
    except Exception as exc:
        logger.warning(
            "could not abandon multipart upload %s for %s %s, so its parts are still stored: %s",
            upload_id,
            bucket,
            key,
            exc,
        )


async def _numbered(parts: AsyncIterator[bytes]) -> AsyncIterator[tuple[int, bytes]]:
    """Number the parts from one, which is where S3 counts from."""
    number = 0
    async for part in parts:
        number += 1
        yield number, part


async def _prepend(head: list[bytes], tail: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
    """Put back the parts read to decide how to upload."""
    for part in head:
        yield part
    async for part in tail:
        yield part


async def _as_parts(body: PutObjectBody, part_size: int) -> AsyncIterator[bytes]:
    """Regroup a stream's chunks into parts of ``part_size``.

    A stream chunks however its source does, which has nothing to do
    with what a part has to weigh, so the chunks are accumulated and cut
    again. Only the last part is allowed to be short.
    """
    buffer = bytearray()
    async for chunk in _as_chunks(body, part_size):
        buffer += chunk
        while len(buffer) >= part_size:
            yield bytes(buffer[:part_size])
            del buffer[:part_size]
    if buffer:
        yield bytes(buffer)


async def _as_chunks(body: PutObjectBody, size: int) -> AsyncIterator[bytes]:
    """Read a stream, whichever of the shapes it is."""
    read = getattr(body, "read", None)
    if read is None:
        async for chunk in body:  # type: ignore[union-attr]
            yield chunk
        return

    if inspect.iscoroutinefunction(read):
        while chunk := await read(size):
            yield chunk
        return

    # A synchronous read holds the event loop for as long as the read takes,
    # which for a file is a disk's latency per part, so it is handed to a
    # worker thread instead.
    while chunk := await asyncio.to_thread(read, size):
        yield chunk
