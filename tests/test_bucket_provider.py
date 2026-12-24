"""Tests for S3Bucket provider — error wrapping, instrumentation, and wire-level params.

Happy-path behavior is covered by integration/test_bucket_s3.py.
This file tests what integration tests cannot: error wrapping into BucketError,
tracer span creation with correct names/attributes, and exact S3 API parameter
formatting (Range headers, MetadataDirective, ClientMethod mapping).
"""

from __future__ import annotations

import io
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

import pytest

from celerity.resources.bucket.errors import BucketError
from celerity.resources.bucket.providers.s3.client import S3Bucket
from celerity.resources.bucket.providers.s3.upload import PART_SIZE
from celerity.resources.bucket.types import (
    CopyDestination,
    CopyObjectOptions,
    CopyObjectResult,
    DeleteFailure,
    DeleteManyResult,
    DeleteOptions,
    ExistsOptions,
    GetObjectOptions,
    InfoOptions,
    ObjectRef,
    PutObjectOptions,
    PutObjectResult,
    SignUrlOptions,
)

NOW = datetime(2025, 1, 15, 12, 0, 0, tzinfo=UTC)


def _make_head_response(
    size: int = 100,
    content_type: str = "text/plain",
    etag: str = '"abc123"',
    metadata: dict[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "ContentLength": size,
        "ContentType": content_type,
        "LastModified": NOW,
        "ETag": etag,
        "Metadata": metadata or {},
    }


def _make_get_response(body_data: bytes = b"hello") -> dict[str, Any]:
    body = AsyncMock()

    async def aiter_helper() -> AsyncIterator[bytes]:
        for c in [body_data]:
            yield c

    body.__aiter__ = lambda self: aiter_helper()
    resp = _make_head_response()
    resp["Body"] = body
    return resp


def _make_copy_response(
    etag: str = '"copied"',
    version_id: str | None = None,
) -> dict[str, Any]:
    response: dict[str, Any] = {"CopyObjectResult": {"ETag": etag, "LastModified": NOW}}
    if version_id is not None:
        response["VersionId"] = version_id
    return response


def _delete_marker_error() -> Exception:
    """S3's answer for a read of a version that records a deletion: 405."""
    exc = Exception("Method Not Allowed")
    exc.response = {  # type: ignore[attr-defined]
        "Error": {"Code": "MethodNotAllowed"},
        "ResponseMetadata": {"HTTPStatusCode": 405},
    }
    return exc


def _not_found_error() -> Exception:
    """Create an exception that mimics a botocore ClientError 404."""
    exc = Exception("Not Found")
    exc.response = {  # type: ignore[attr-defined]
        "Error": {"Code": "NoSuchKey"},
        "ResponseMetadata": {"HTTPStatusCode": 404},
    }
    return exc


def _access_denied_error() -> Exception:
    exc = Exception("Access Denied")
    exc.response = {  # type: ignore[attr-defined]
        "Error": {"Code": "AccessDenied"},
        "ResponseMetadata": {"HTTPStatusCode": 403},
    }
    return exc


@pytest.fixture
def mock_client() -> AsyncMock:
    client = AsyncMock()
    # Writes answer the way S3 answers, so a provider reading a result out of
    # the response reads it out of something S3 could have sent rather than out
    # of the mock's own machinery.
    client.put_object.return_value = {"ETag": '"abc123"'}
    client.copy_object.return_value = _make_copy_response()
    client.complete_multipart_upload.return_value = {"ETag": '"abc123"'}
    return client


@pytest.fixture
def bucket(mock_client: AsyncMock) -> S3Bucket:
    async def provider() -> AsyncMock:
        return mock_client

    return S3Bucket(client_provider=provider, bucket_name="test-bucket")


@pytest.fixture
def mock_tracer() -> AsyncMock:
    tracer = AsyncMock()

    async def with_span_impl(
        name: str,
        fn: Callable[..., Awaitable[Any]],
        attributes: dict[str, Any] | None = None,
    ) -> Any:
        return await fn(None)

    tracer.with_span = AsyncMock(side_effect=with_span_impl)
    return tracer


@pytest.fixture
def traced_bucket(mock_client: AsyncMock, mock_tracer: AsyncMock) -> S3Bucket:
    async def provider() -> AsyncMock:
        return mock_client

    return S3Bucket(client_provider=provider, bucket_name="test-bucket", tracer=mock_tracer)


class TestErrorWrapping:
    @pytest.mark.asyncio
    async def test_get_not_found_returns_none(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.get_object.side_effect = _not_found_error()
        assert await bucket.get("missing.txt") is None

    @pytest.mark.asyncio
    async def test_get_non_404_raises(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.get_object.side_effect = _access_denied_error()
        with pytest.raises(BucketError, match="get_object"):
            await bucket.get("test.txt")

    @pytest.mark.asyncio
    async def test_put(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.put_object.side_effect = Exception("boom")
        with pytest.raises(BucketError, match="put_object"):
            await bucket.put("test.txt", "data")

    @pytest.mark.asyncio
    async def test_delete(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.delete_object.side_effect = Exception("boom")
        with pytest.raises(BucketError, match="delete_object"):
            await bucket.delete("test.txt")

    @pytest.mark.asyncio
    async def test_info_not_found_returns_none(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.head_object.side_effect = _not_found_error()
        assert await bucket.info("missing.txt") is None

    @pytest.mark.asyncio
    async def test_info_non_404_raises(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.head_object.side_effect = _access_denied_error()
        with pytest.raises(BucketError, match="head_object"):
            await bucket.info("test.txt")

    @pytest.mark.asyncio
    async def test_copy(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.copy_object.side_effect = Exception("boom")
        with pytest.raises(BucketError, match="copy_object"):
            await bucket.copy("src.txt", CopyDestination(key="dest.txt"))

    @pytest.mark.asyncio
    async def test_sign_url(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.generate_presigned_url.side_effect = Exception("boom")
        with pytest.raises(BucketError, match="generate_presigned_url"):
            await bucket.sign_url("test.txt")


class TestTracerSpans:
    @pytest.mark.asyncio
    async def test_get(
        self, traced_bucket: S3Bucket, mock_client: AsyncMock, mock_tracer: AsyncMock
    ) -> None:
        mock_client.get_object.return_value = _make_get_response()
        await traced_bucket.get("test.txt")
        mock_tracer.with_span.assert_awaited_once()
        call_args = mock_tracer.with_span.call_args
        assert call_args[0][0] == "celerity.bucket.get"
        assert call_args[1]["attributes"]["bucket.name"] == "test-bucket"
        assert call_args[1]["attributes"]["bucket.key"] == "test.txt"

    @pytest.mark.asyncio
    async def test_put(
        self, traced_bucket: S3Bucket, mock_client: AsyncMock, mock_tracer: AsyncMock
    ) -> None:
        await traced_bucket.put("test.txt", "data")
        mock_tracer.with_span.assert_awaited_once()
        call_args = mock_tracer.with_span.call_args
        assert call_args[0][0] == "celerity.bucket.put"
        assert call_args[1]["attributes"]["bucket.key"] == "test.txt"

    @pytest.mark.asyncio
    async def test_delete(
        self, traced_bucket: S3Bucket, mock_client: AsyncMock, mock_tracer: AsyncMock
    ) -> None:
        await traced_bucket.delete("test.txt")
        mock_tracer.with_span.assert_awaited_once()
        assert mock_tracer.with_span.call_args[0][0] == "celerity.bucket.delete"

    @pytest.mark.asyncio
    async def test_info(
        self, traced_bucket: S3Bucket, mock_client: AsyncMock, mock_tracer: AsyncMock
    ) -> None:
        mock_client.head_object.return_value = _make_head_response()
        await traced_bucket.info("test.txt")
        mock_tracer.with_span.assert_awaited_once()
        assert mock_tracer.with_span.call_args[0][0] == "celerity.bucket.info"

    @pytest.mark.asyncio
    async def test_copy(
        self, traced_bucket: S3Bucket, mock_client: AsyncMock, mock_tracer: AsyncMock
    ) -> None:
        await traced_bucket.copy("src.txt", CopyDestination(key="dest.txt"))
        mock_tracer.with_span.assert_awaited_once()
        call_args = mock_tracer.with_span.call_args
        assert call_args[0][0] == "celerity.bucket.copy"
        attrs = call_args[1]["attributes"]
        assert attrs["bucket.key"] == "src.txt"
        assert attrs["bucket.dest_key"] == "dest.txt"
        assert attrs["bucket.dest_bucket"] == "test-bucket"

    @pytest.mark.asyncio
    async def test_sign_url(
        self, traced_bucket: S3Bucket, mock_client: AsyncMock, mock_tracer: AsyncMock
    ) -> None:
        mock_client.generate_presigned_url.return_value = "https://url"
        await traced_bucket.sign_url("test.txt")
        mock_tracer.with_span.assert_awaited_once()
        assert mock_tracer.with_span.call_args[0][0] == "celerity.bucket.sign_url"


class TestRangeHeader:
    @pytest.mark.asyncio
    async def test_start_and_end(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.get_object.return_value = _make_get_response()
        await bucket.get("f.bin", GetObjectOptions(range_start=10, range_end=19))
        assert mock_client.get_object.call_args.kwargs["Range"] == "bytes=10-19"

    @pytest.mark.asyncio
    async def test_start_only(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.get_object.return_value = _make_get_response()
        await bucket.get("f.bin", GetObjectOptions(range_start=10))
        assert mock_client.get_object.call_args.kwargs["Range"] == "bytes=10-"

    @pytest.mark.asyncio
    async def test_end_only(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.get_object.return_value = _make_get_response()
        await bucket.get("f.bin", GetObjectOptions(range_end=19))
        assert mock_client.get_object.call_args.kwargs["Range"] == "bytes=0-19"

    @pytest.mark.asyncio
    async def test_no_range(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.get_object.return_value = _make_get_response()
        await bucket.get("f.bin")
        assert "Range" not in mock_client.get_object.call_args.kwargs


class TestRangedReadSizes:
    """What a ranged read reports as the size and as the length."""

    @pytest.mark.asyncio
    async def test_a_whole_read_reports_the_same_for_both(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.get_object.return_value = _make_get_response()

        result = await bucket.get("f.bin")

        assert result is not None
        assert result.info.size == 100
        assert result.content_length == 100

    @pytest.mark.asyncio
    async def test_a_ranged_read_reports_the_whole_size_and_the_part_s_length(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        # A ranged answer carries the part's length in ContentLength and the
        # whole in ContentRange. Reporting the part as the size would make size
        # mean two things depending on how the object was asked for.
        response = _make_get_response(b"0123456789")
        response["ContentLength"] = 10
        response["ContentRange"] = "bytes 0-9/2048"
        mock_client.get_object.return_value = response

        result = await bucket.get("f.bin", GetObjectOptions(range_start=0, range_end=9))

        assert result is not None
        assert result.info.size == 2048
        assert result.content_length == 10

    @pytest.mark.asyncio
    async def test_a_range_overrunning_the_object_reports_the_bytes_left(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        # A store satisfies a range whose end is past the object with the bytes
        # that remain, so the length asked for is not the length that comes
        # back and a caller cannot work this out from the range alone.
        response = _make_get_response(b"89")
        response["ContentLength"] = 2
        response["ContentRange"] = "bytes 8-9/10"
        mock_client.get_object.return_value = response

        result = await bucket.get("f.bin", GetObjectOptions(range_start=8, range_end=1000))

        assert result is not None
        assert result.info.size == 10
        assert result.content_length == 2

    @pytest.mark.asyncio
    async def test_a_range_read_to_the_end_reports_what_came_back(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        response = _make_get_response(b"789")
        response["ContentLength"] = 3
        response["ContentRange"] = "bytes 7-9/10"
        mock_client.get_object.return_value = response

        result = await bucket.get("f.bin", GetObjectOptions(range_start=7))

        assert result is not None
        assert result.info.size == 10
        assert result.content_length == 3

    @pytest.mark.asyncio
    async def test_an_unknown_total_falls_back_to_the_part_s_length(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        # A store answering a ranged read with an unknown total leaves the
        # whole object's size unknowable, and the part is the best answer there
        # is.
        response = _make_get_response(b"hello")
        response["ContentLength"] = 5
        response["ContentRange"] = "bytes 0-4/*"
        mock_client.get_object.return_value = response

        result = await bucket.get("f.bin", GetObjectOptions(range_start=0, range_end=4))

        assert result is not None
        assert result.info.size == 5
        assert result.content_length == 5


class TestCopyParams:
    @pytest.mark.asyncio
    async def test_copy_source_format(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        await bucket.copy("src.txt", CopyDestination(key="dest.txt"))
        kwargs = mock_client.copy_object.call_args.kwargs
        assert kwargs["CopySource"] == "test-bucket/src.txt"
        assert kwargs["Bucket"] == "test-bucket"

    @pytest.mark.asyncio
    async def test_cross_bucket_dest(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        archive = S3Bucket(client_provider=bucket._client_provider, bucket_name="other")
        await bucket.copy("src.txt", CopyDestination(key="dest.txt", store=archive))
        assert mock_client.copy_object.call_args.kwargs["Bucket"] == "other"

    @pytest.mark.asyncio
    async def test_metadata_directive_on_metadata(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        await bucket.copy(
            "s.txt", CopyDestination(key="d.txt"), CopyObjectOptions(metadata={"k": "v"})
        )
        kwargs = mock_client.copy_object.call_args.kwargs
        assert kwargs["MetadataDirective"] == "REPLACE"
        assert kwargs["Metadata"] == {"k": "v"}

    @pytest.mark.asyncio
    async def test_metadata_directive_on_content_type(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        await bucket.copy(
            "s.txt", CopyDestination(key="d.txt"), CopyObjectOptions(content_type="image/png")
        )
        kwargs = mock_client.copy_object.call_args.kwargs
        assert kwargs["MetadataDirective"] == "REPLACE"
        assert kwargs["ContentType"] == "image/png"


class TestPutBodyEncoding:
    @pytest.mark.asyncio
    async def test_string_encoded_to_utf8(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        await bucket.put("test.txt", "hello")
        assert mock_client.put_object.call_args.kwargs["Body"] == b"hello"

    @pytest.mark.asyncio
    async def test_bytes_passed_directly(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        await bucket.put("test.bin", b"\x00\x01")
        assert mock_client.put_object.call_args.kwargs["Body"] == b"\x00\x01"

    @pytest.mark.asyncio
    async def test_content_type_param(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        await bucket.put("f.png", b"data", PutObjectOptions(content_type="image/png"))
        assert mock_client.put_object.call_args.kwargs["ContentType"] == "image/png"

    @pytest.mark.asyncio
    async def test_metadata_param(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        await bucket.put("f.txt", "data", PutObjectOptions(metadata={"k": "v"}))
        assert mock_client.put_object.call_args.kwargs["Metadata"] == {"k": "v"}


class TestPutStreamedBody:
    """A body that arrives as a stream, in one request or in parts."""

    @staticmethod
    async def _chunks(*chunks: bytes) -> AsyncIterator[bytes]:
        for chunk in chunks:
            yield chunk

    @staticmethod
    def _multipart_responses(mock_client: AsyncMock) -> None:
        mock_client.create_multipart_upload.return_value = {"UploadId": "upload-1"}
        mock_client.upload_part.side_effect = lambda **kwargs: {
            "ETag": f'"part-{kwargs["PartNumber"]}"'
        }
        mock_client.complete_multipart_upload.return_value = {
            "ETag": '"complete"',
            "VersionId": "v2",
        }

    @pytest.mark.asyncio
    async def test_short_stream_sent_in_one_request(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        await bucket.put("small.txt", self._chunks(b"hello ", b"world"))

        assert mock_client.put_object.call_args.kwargs["Body"] == b"hello world"
        mock_client.create_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_empty_stream_stores_an_empty_object(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        await bucket.put("empty.txt", self._chunks())

        assert mock_client.put_object.call_args.kwargs["Body"] == b""
        mock_client.create_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_long_stream_sent_in_parts(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        self._multipart_responses(mock_client)
        # Over one part, so this cannot go in a single request.
        body = self._chunks(bytes(PART_SIZE), b"tail")

        await bucket.put("big.bin", body, PutObjectOptions(content_type="application/zip"))

        mock_client.put_object.assert_not_called()
        created = mock_client.create_multipart_upload.call_args.kwargs
        assert created["Bucket"] == "test-bucket"
        assert created["Key"] == "big.bin"
        assert created["ContentType"] == "application/zip"
        assert mock_client.upload_part.await_count == 2
        completed = mock_client.complete_multipart_upload.call_args.kwargs
        assert completed["UploadId"] == "upload-1"
        assert completed["MultipartUpload"] == {
            "Parts": [
                {"ETag": '"part-1"', "PartNumber": 1},
                {"ETag": '"part-2"', "PartNumber": 2},
            ]
        }

    @pytest.mark.asyncio
    async def test_parts_are_cut_to_the_part_size(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        self._multipart_responses(mock_client)
        # Chunked by its source into sizes that have nothing to do with a part.
        body = self._chunks(*[bytes(1024 * 1024)] * 6)

        await bucket.put("big.bin", body)

        sent = [call.kwargs["Body"] for call in mock_client.upload_part.await_args_list]
        assert [len(part) for part in sent] == [PART_SIZE, 1024 * 1024]

    @pytest.mark.asyncio
    async def test_reads_a_synchronous_file_object(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        await bucket.put("small.txt", io.BytesIO(b"from a file"))

        assert mock_client.put_object.call_args.kwargs["Body"] == b"from a file"

    @pytest.mark.asyncio
    async def test_reads_an_async_file_object(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        class AsyncFile:
            def __init__(self, data: bytes) -> None:
                self._data = io.BytesIO(data)

            async def read(self, size: int = -1) -> bytes:
                return self._data.read(size)

        await bucket.put("small.txt", AsyncFile(b"from an async file"))

        assert mock_client.put_object.call_args.kwargs["Body"] == b"from an async file"

    @pytest.mark.asyncio
    async def test_abandons_the_upload_when_a_part_fails(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        self._multipart_responses(mock_client)
        mock_client.upload_part.side_effect = Exception("boom")

        with pytest.raises(BucketError, match="multipart upload failed"):
            await bucket.put("big.bin", self._chunks(bytes(PART_SIZE), b"tail"))

        mock_client.abort_multipart_upload.assert_awaited_once_with(
            Bucket="test-bucket", Key="big.bin", UploadId="upload-1"
        )
        mock_client.complete_multipart_upload.assert_not_called()

    @pytest.mark.asyncio
    async def test_keeps_the_upload_failure_when_abandoning_also_fails(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        self._multipart_responses(mock_client)
        mock_client.upload_part.side_effect = Exception("boom")
        mock_client.abort_multipart_upload.side_effect = Exception("could not abort")

        with pytest.raises(BucketError, match="boom"):
            await bucket.put("big.bin", self._chunks(bytes(PART_SIZE), b"tail"))

    @pytest.mark.asyncio
    async def test_wraps_a_failure_to_start(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.create_multipart_upload.side_effect = Exception("boom")

        with pytest.raises(BucketError, match="create_multipart_upload"):
            await bucket.put("big.bin", self._chunks(bytes(PART_SIZE), b"tail"))

    @pytest.mark.asyncio
    async def test_reports_a_streamed_put_under_the_put_span(
        self, traced_bucket: S3Bucket, mock_client: AsyncMock, mock_tracer: AsyncMock
    ) -> None:
        await traced_bucket.put("small.txt", self._chunks(b"hello"))

        attrs = mock_tracer.with_span.call_args[1]["attributes"]
        assert attrs["bucket.streamed"] is True

    @pytest.mark.asyncio
    async def test_reports_a_buffered_put_under_the_put_span(
        self, traced_bucket: S3Bucket, mock_client: AsyncMock, mock_tracer: AsyncMock
    ) -> None:
        await traced_bucket.put("small.txt", b"hello")

        attrs = mock_tracer.with_span.call_args[1]["attributes"]
        assert attrs["bucket.streamed"] is False


class TestResults:
    """What each operation reports back about what it did."""

    @pytest.mark.asyncio
    async def test_put_reports_the_stored_object(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.put_object.return_value = {"ETag": '"abc"', "VersionId": "v1"}

        result = await bucket.put("f.txt", "data")

        assert result == PutObjectResult(etag='"abc"', version_id="v1")

    @pytest.mark.asyncio
    async def test_put_reports_a_bucket_without_versioning(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.put_object.return_value = {"ETag": '"abc"'}

        result = await bucket.put("f.txt", "data")

        assert result == PutObjectResult(etag='"abc"', version_id=None)

    @pytest.mark.asyncio
    async def test_copy_reports_the_new_object(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.copy_object.return_value = _make_copy_response(etag='"copied"', version_id="v3")

        result = await bucket.copy("s.txt", CopyDestination(key="d.txt"))

        assert result == CopyObjectResult(etag='"copied"', version_id="v3")

    @pytest.mark.asyncio
    async def test_sign_url_reports_when_the_url_expires(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.generate_presigned_url.return_value = "https://url"
        before = datetime.now(tz=UTC)

        result = await bucket.sign_url("f.txt", SignUrlOptions(expires_in=600))

        assert result.url == "https://url"
        assert before + timedelta(seconds=600) <= result.expires_at
        assert result.expires_at <= datetime.now(tz=UTC) + timedelta(seconds=600)


class TestSignUrlParams:
    @pytest.mark.asyncio
    async def test_get_method(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.generate_presigned_url.return_value = "https://url"
        await bucket.sign_url("f.txt")
        kwargs = mock_client.generate_presigned_url.call_args.kwargs
        assert kwargs["ClientMethod"] == "get_object"
        assert kwargs["ExpiresIn"] == 3600

    @pytest.mark.asyncio
    async def test_put_method(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.generate_presigned_url.return_value = "https://url"
        await bucket.sign_url("f.txt", SignUrlOptions(method="put"))
        assert mock_client.generate_presigned_url.call_args.kwargs["ClientMethod"] == "put_object"

    @pytest.mark.asyncio
    async def test_custom_expiry(self, bucket: S3Bucket, mock_client: AsyncMock) -> None:
        mock_client.generate_presigned_url.return_value = "https://url"
        await bucket.sign_url("f.txt", SignUrlOptions(expires_in=600))
        assert mock_client.generate_presigned_url.call_args.kwargs["ExpiresIn"] == 600

    @pytest.mark.asyncio
    async def test_content_type_signed_into_a_put_url(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.generate_presigned_url.return_value = "https://url"
        await bucket.sign_url("f.png", SignUrlOptions(method="put", content_type="image/png"))
        params = mock_client.generate_presigned_url.call_args.kwargs["Params"]
        assert params["ContentType"] == "image/png"

    @pytest.mark.asyncio
    async def test_content_type_ignored_for_a_get_url(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.generate_presigned_url.return_value = "https://url"
        await bucket.sign_url("f.png", SignUrlOptions(content_type="image/png"))
        params = mock_client.generate_presigned_url.call_args.kwargs["Params"]
        assert "ContentType" not in params


class TestVersioning:
    """Reading, describing and removing one version of an object."""

    @pytest.mark.asyncio
    async def test_a_version_can_be_named_on_a_read(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.get_object.return_value = _make_get_response()

        await bucket.get("f.txt", GetObjectOptions(version_id="v1"))

        assert mock_client.get_object.call_args.kwargs["VersionId"] == "v1"

    @pytest.mark.asyncio
    async def test_a_read_reports_the_version_it_read(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        # What a handler stores if the object may need reading back as it was
        # written, since it is the only way to reach a version without listing.
        response = _make_get_response()
        response["VersionId"] = "v2"
        mock_client.get_object.return_value = response

        result = await bucket.get("f.txt")

        assert result is not None
        assert result.info.version_id == "v2"

    @pytest.mark.asyncio
    async def test_a_read_naming_no_version_asks_for_the_current_one(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.get_object.return_value = _make_get_response()

        await bucket.get("f.txt")

        assert "VersionId" not in mock_client.get_object.call_args.kwargs

    @pytest.mark.asyncio
    async def test_a_version_can_be_named_on_a_metadata_read(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        response = _make_head_response()
        response["VersionId"] = "v1"
        mock_client.head_object.return_value = response

        info = await bucket.info("f.txt", InfoOptions(version_id="v1"))

        assert mock_client.head_object.call_args.kwargs["VersionId"] == "v1"
        assert info is not None
        assert info.version_id == "v1"

    @pytest.mark.asyncio
    async def test_a_version_that_records_a_deletion_holds_no_object(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        # A delete marker holds nothing: it is what records that the key was
        # deleted. S3 answers a read of one with 405 rather than 404, and
        # list_versions hands those ids out, so a caller reaches this.
        mock_client.get_object.side_effect = _delete_marker_error()
        mock_client.head_object.side_effect = _delete_marker_error()

        assert await bucket.get("f.txt", GetObjectOptions(version_id="a-marker")) is None
        assert await bucket.info("f.txt", InfoOptions(version_id="a-marker")) is None
        assert await bucket.exists("f.txt", ExistsOptions(version_id="a-marker")) is False

    @pytest.mark.asyncio
    async def test_a_refusal_that_is_not_a_read_stays_a_failure(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        # 405 from a read is a marker; from anything else it is not.
        mock_client.delete_object.side_effect = _delete_marker_error()

        with pytest.raises(BucketError, match="delete_object"):
            await bucket.delete("f.txt")

    @pytest.mark.asyncio
    async def test_a_version_can_be_named_on_a_presence_check(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.head_object.return_value = _make_head_response()

        exists = await bucket.exists("f.txt", ExistsOptions(version_id="v1"))

        assert exists is True
        assert mock_client.head_object.call_args.kwargs["VersionId"] == "v1"

    @pytest.mark.asyncio
    async def test_a_presence_check_naming_no_version_asks_about_the_current_one(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.head_object.return_value = _make_head_response()

        await bucket.exists("f.txt")

        assert "VersionId" not in mock_client.head_object.call_args.kwargs

    @pytest.mark.asyncio
    async def test_a_version_that_is_gone_does_not_exist(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.head_object.side_effect = _not_found_error()

        exists = await bucket.exists("f.txt", ExistsOptions(version_id="gone"))

        assert exists is False

    @pytest.mark.asyncio
    async def test_a_version_can_be_named_on_a_delete(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        # Without one a delete writes a marker and the versions stay; with one
        # the version is removed for good.
        await bucket.delete("f.txt", DeleteOptions(version_id="v1"))

        assert mock_client.delete_object.call_args.kwargs["VersionId"] == "v1"

    @pytest.mark.asyncio
    async def test_a_delete_naming_no_version_hides_the_current_one(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        await bucket.delete("f.txt")

        assert "VersionId" not in mock_client.delete_object.call_args.kwargs

    @pytest.mark.asyncio
    async def test_the_versions_of_a_key_are_listed_newest_first(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        # S3 answers with the versions and the markers in two lists already
        # ordered by key and then by age, and a handler wants one list.
        newest = datetime(2026, 9, 24, tzinfo=UTC)
        middle = datetime(2026, 9, 23, tzinfo=UTC)
        oldest = datetime(2026, 9, 22, tzinfo=UTC)
        mock_client.list_object_versions.return_value = {
            "Versions": [
                {"Key": "a.txt", "VersionId": "v2", "Size": 20, "LastModified": middle},
                {"Key": "a.txt", "VersionId": "v1", "Size": 10, "LastModified": oldest},
            ],
            "DeleteMarkers": [
                {"Key": "a.txt", "VersionId": "v3", "LastModified": newest, "IsLatest": True},
            ],
            "IsTruncated": False,
        }

        found = [version async for version in bucket.list_versions()]

        assert [(v.version_id, v.is_delete_marker) for v in found] == [
            ("v3", True),
            ("v2", False),
            ("v1", False),
        ]
        assert found[0].is_current is True
        assert found[0].size == 0, "a marker has no content"

    @pytest.mark.asyncio
    async def test_the_versions_of_several_keys_stay_grouped_by_key(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        when = datetime(2026, 9, 22, tzinfo=UTC)
        mock_client.list_object_versions.return_value = {
            "Versions": [
                {"Key": "a", "VersionId": "a1", "LastModified": when},
                {"Key": "b", "VersionId": "b1", "LastModified": when},
            ],
            "DeleteMarkers": [{"Key": "a", "VersionId": "a2", "LastModified": when}],
            "IsTruncated": False,
        }

        found = [version async for version in bucket.list_versions()]

        assert [v.key for v in found] == ["a", "a", "b"]

    @pytest.mark.asyncio
    async def test_a_version_listing_follows_every_page(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        when = datetime(2026, 9, 22, tzinfo=UTC)
        mock_client.list_object_versions.side_effect = [
            {
                "Versions": [{"Key": "a", "VersionId": "a1", "LastModified": when}],
                "IsTruncated": True,
                "NextKeyMarker": "a",
            },
            {
                "Versions": [{"Key": "b", "VersionId": "b1", "LastModified": when}],
                "IsTruncated": False,
            },
        ]

        found = [version async for version in bucket.list_versions()]

        assert [v.version_id for v in found] == ["a1", "b1"]
        assert mock_client.list_object_versions.await_count == 2


class TestDeleteMany:
    """Removing several objects in as few requests as S3 allows."""

    @staticmethod
    def _accept_all(**kwargs: Any) -> dict[str, Any]:
        objects = kwargs["Delete"]["Objects"]
        return {"Deleted": [dict(o) for o in objects], "Errors": []}

    @pytest.mark.asyncio
    async def test_several_objects_are_deleted_in_one_request(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.delete_objects.side_effect = self._accept_all

        result = await bucket.delete_many(
            [ObjectRef(key="a.txt"), ObjectRef(key="b.txt", version_id="v1")]
        )

        assert mock_client.delete_objects.await_count == 1
        sent = mock_client.delete_objects.call_args.kwargs["Delete"]["Objects"]
        assert sent == [{"Key": "a.txt"}, {"Key": "b.txt", "VersionId": "v1"}]
        assert result.deleted == [
            ObjectRef(key="a.txt"),
            ObjectRef(key="b.txt", version_id="v1"),
        ]
        assert result.failed == []
        assert result.unsent == []

    @pytest.mark.asyncio
    async def test_more_objects_than_s3_takes_at_once_are_chunked(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.delete_objects.side_effect = self._accept_all
        refs = [ObjectRef(key=f"{i}.txt") for i in range(2500)]

        result = await bucket.delete_many(refs)

        assert mock_client.delete_objects.await_count == 3, "1000 is S3's own ceiling"
        assert len(result.deleted) == 2500

    @pytest.mark.asyncio
    async def test_a_refused_object_is_reported_rather_than_raised(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.delete_objects.return_value = {
            "Deleted": [{"Key": "a.txt"}],
            "Errors": [{"Key": "b.txt", "Code": "AccessDenied", "Message": "not yours"}],
        }

        result = await bucket.delete_many([ObjectRef(key="a.txt"), ObjectRef(key="b.txt")])

        assert result.deleted == [ObjectRef(key="a.txt")]
        assert result.failed == [
            DeleteFailure(ref=ObjectRef(key="b.txt"), code="AccessDenied", message="not yours")
        ]

    @pytest.mark.asyncio
    async def test_a_failed_request_accounts_for_every_object(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        mock_client.delete_objects.side_effect = [
            {"Deleted": [{"Key": f"{i}.txt"} for i in range(1000)], "Errors": []},
            Exception("SlowDown"),
        ]
        refs = [ObjectRef(key=f"{i}.txt") for i in range(1500)]

        result = await bucket.delete_many(refs)

        assert len(result.deleted) == 1000
        assert len(result.unsent) == 500
        assert result.unsent[0].ref.key == "1000.txt"
        assert isinstance(result.unsent[0].error, BucketError)

    @pytest.mark.asyncio
    async def test_deleting_nothing_asks_nothing_of_s3(
        self, bucket: S3Bucket, mock_client: AsyncMock
    ) -> None:
        result = await bucket.delete_many([])

        assert result == DeleteManyResult()
        mock_client.delete_objects.assert_not_called()
