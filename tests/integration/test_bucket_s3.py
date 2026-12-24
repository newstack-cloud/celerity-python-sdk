"""Integration tests for S3 bucket against LocalStack."""

from __future__ import annotations

import io
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import aioboto3
import httpx
import pytest

from celerity.resources.bucket.providers.s3.client import S3ObjectStorage
from celerity.resources.bucket.providers.s3.types import S3ObjectStorageConfig
from celerity.resources.bucket.providers.s3.upload import PART_SIZE
from celerity.resources.bucket.types import (
    CopyDestination,
    CopyObjectOptions,
    DeleteOptions,
    ExistsOptions,
    GetObjectOptions,
    InfoOptions,
    ListObjectsOptions,
    ObjectRef,
    PutObjectOptions,
    SignUrlOptions,
)

if TYPE_CHECKING:
    from asyncio import AbstractEventLoop
    from collections.abc import AsyncGenerator, AsyncIterator, Generator

    from celerity.resources.bucket.types import Bucket

ENDPOINT_URL = "http://localhost:4566"
REGION = "us-east-1"
TEST_BUCKET = "celerity-test-bucket"
COPY_DEST_BUCKET = "celerity-copy-dest-bucket"
VERSIONED_BUCKET = "celerity-versioned-bucket"


@pytest.fixture(scope="module")
def event_loop() -> Generator[AbstractEventLoop]:
    """Module-scoped event loop for async fixtures."""
    import asyncio

    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="module")
async def s3_buckets() -> AsyncGenerator[tuple[str, str]]:
    """Create test buckets, seed data, and clean up after."""
    session = aioboto3.Session()
    async with session.client(
        "s3",
        region_name=REGION,
        endpoint_url=ENDPOINT_URL,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    ) as client:
        # Create buckets (ignore if they already exist)
        for bucket_name in (TEST_BUCKET, COPY_DEST_BUCKET, VERSIONED_BUCKET):
            try:  # noqa: SIM105
                await client.create_bucket(Bucket=bucket_name)
            except client.exceptions.BucketAlreadyOwnedByYou:
                pass

        # Versioning on, which is what a blueprint declaring it produces.
        await client.put_bucket_versioning(
            Bucket=VERSIONED_BUCKET,
            VersioningConfiguration={"Status": "Enabled"},
        )

        # Seed: hello.txt
        await client.put_object(
            Bucket=TEST_BUCKET,
            Key="hello.txt",
            Body=b"Hello, World!",
            ContentType="text/plain",
            Metadata={"greeting": "hello"},
        )

        # Seed: 15 list-test items
        for i in range(15):
            await client.put_object(
                Bucket=TEST_BUCKET,
                Key=f"list-test/item-{i:02d}.txt",
                Body=f"item-{i}".encode(),
                ContentType="text/plain",
            )

        # Seed: range-test.bin (256 bytes: 0x00..0xFF)
        await client.put_object(
            Bucket=TEST_BUCKET,
            Key="range-test.bin",
            Body=bytes(range(256)),
            ContentType="application/octet-stream",
        )

        yield TEST_BUCKET, COPY_DEST_BUCKET

        # Teardown: delete all objects and buckets. A versioned bucket needs
        # every version removed, not just the current one, or the bucket will
        # not delete.
        for bucket_name in (TEST_BUCKET, COPY_DEST_BUCKET, VERSIONED_BUCKET):
            try:
                response = await client.list_objects_v2(Bucket=bucket_name)
                for obj in response.get("Contents", []):
                    await client.delete_object(Bucket=bucket_name, Key=obj["Key"])
                versions = await client.list_object_versions(Bucket=bucket_name)
                for entry in versions.get("Versions", []) + versions.get("DeleteMarkers", []):
                    await client.delete_object(
                        Bucket=bucket_name, Key=entry["Key"], VersionId=entry["VersionId"]
                    )
                await client.delete_bucket(Bucket=bucket_name)
            except Exception:
                pass


@pytest.fixture
async def bucket(s3_buckets: tuple[str, str]) -> AsyncGenerator[Bucket]:
    """Create an S3Bucket handle for the test bucket."""
    config = S3ObjectStorageConfig(
        region=REGION,
        endpoint_url=ENDPOINT_URL,
        force_path_style=True,
    )
    session = aioboto3.Session()
    storage = S3ObjectStorage(session=session, config=config, resource_ids={"test": s3_buckets[0]})
    yield storage.bucket("test")
    await storage.close()


@pytest.fixture
async def versioned_bucket(s3_buckets: tuple[str, str]) -> AsyncGenerator[Bucket]:
    """A handle on the bucket a blueprint turned versioning on for."""
    config = S3ObjectStorageConfig(
        region=REGION,
        endpoint_url=ENDPOINT_URL,
        force_path_style=True,
    )
    session = aioboto3.Session()
    storage = S3ObjectStorage(
        session=session, config=config, resource_ids={"archive": VERSIONED_BUCKET}
    )
    yield storage.bucket("archive")
    await storage.close()


@pytest.fixture
async def dest_bucket(s3_buckets: tuple[str, str]) -> AsyncGenerator[Bucket]:
    """Create an S3Bucket handle for the copy destination bucket."""
    config = S3ObjectStorageConfig(
        region=REGION,
        endpoint_url=ENDPOINT_URL,
        force_path_style=True,
    )
    session = aioboto3.Session()
    storage = S3ObjectStorage(session=session, config=config, resource_ids={"dest": s3_buckets[1]})
    yield storage.bucket("dest")
    await storage.close()


class TestGet:
    @pytest.mark.asyncio
    async def test_data_and_metadata(self, bucket: Bucket) -> None:
        result = await bucket.get("hello.txt")
        assert result is not None
        text = await result.read_text()
        assert text == "Hello, World!"
        assert result.info.content_type == "text/plain"
        assert result.info.metadata.get("greeting") == "hello"

    @pytest.mark.asyncio
    async def test_missing_key(self, bucket: Bucket) -> None:
        result = await bucket.get("nonexistent.txt")
        assert result is None

    @pytest.mark.asyncio
    async def test_range_read(self, bucket: Bucket) -> None:
        result = await bucket.get(
            "range-test.bin",
            GetObjectOptions(range_start=10, range_end=19),
        )
        assert result is not None
        data = await result.read()
        assert len(data) == 10
        assert data == bytes(range(10, 20))
        assert result.info.size == 256, "the whole object's size, not the part read"
        assert result.content_length == 10, "the part read, not the whole object's size"

    @pytest.mark.asyncio
    async def test_a_range_the_object_cannot_fill_reads_what_is_left(self, bucket: Bucket) -> None:
        # The two cases a caller cannot work out from the range it asked for: an
        # end past the object, which the store satisfies with the bytes that
        # remain, and no end at all, which reads to the end.
        overrun = await bucket.get(
            "range-test.bin",
            GetObjectOptions(range_start=250, range_end=99999),
        )
        assert overrun is not None
        assert len(await overrun.read()) == 6
        assert overrun.info.size == 256
        assert overrun.content_length == 6

        to_end = await bucket.get("range-test.bin", GetObjectOptions(range_start=252))
        assert to_end is not None
        assert len(await to_end.read()) == 4
        assert to_end.info.size == 256
        assert to_end.content_length == 4


class TestPut:
    @pytest.mark.asyncio
    async def test_string_body(self, bucket: Bucket) -> None:
        await bucket.put(
            "put-test.txt", "test content", PutObjectOptions(content_type="text/plain")
        )
        result = await bucket.get("put-test.txt")
        assert result is not None
        assert await result.read_text() == "test content"

    @pytest.mark.asyncio
    async def test_bytes_body(self, bucket: Bucket) -> None:
        data = b"\x00\x01\x02\x03"
        await bucket.put(
            "put-binary.bin",
            data,
            PutObjectOptions(content_type="application/octet-stream"),
        )
        result = await bucket.get("put-binary.bin")
        assert result is not None
        assert await result.read() == data

    @pytest.mark.asyncio
    async def test_async_iterable_body(self, bucket: Bucket) -> None:
        async def chunks() -> AsyncIterator[bytes]:
            yield b"streamed "
            yield b"content"

        result = await bucket.put("put-stream.txt", chunks())
        assert result.etag is not None

        stored = await bucket.get("put-stream.txt")
        assert stored is not None
        assert await stored.read_text() == "streamed content"

    @pytest.mark.asyncio
    async def test_file_object_body(self, bucket: Bucket) -> None:
        await bucket.put("put-file.bin", io.BytesIO(b"from a file object"))

        stored = await bucket.get("put-file.bin")
        assert stored is not None
        assert await stored.read() == b"from a file object"

    @pytest.mark.asyncio
    async def test_body_larger_than_one_part(self, bucket: Bucket) -> None:
        # Over one part, so this takes the multipart path: several uploads the
        # provider assembles into a single object.
        size = PART_SIZE + 1024

        async def chunks() -> AsyncIterator[bytes]:
            for _ in range(size // (1024 * 1024)):
                yield bytes(1024 * 1024)
            yield bytes(size % (1024 * 1024))

        result = await bucket.put("put-multipart.bin", chunks())
        assert result.etag is not None

        info = await bucket.info("put-multipart.bin")
        assert info is not None
        assert info.size == size

    @pytest.mark.asyncio
    async def test_content_type_and_metadata(self, bucket: Bucket) -> None:
        await bucket.put(
            "put-meta.txt",
            "data",
            PutObjectOptions(content_type="text/csv", metadata={"source": "test"}),
        )
        info = await bucket.info("put-meta.txt")
        assert info is not None
        assert info.content_type == "text/csv"
        assert info.metadata.get("source") == "test"


class TestDelete:
    @pytest.mark.asyncio
    async def test_delete(self, bucket: Bucket) -> None:
        await bucket.put("delete-me.txt", "bye")
        await bucket.delete("delete-me.txt")
        result = await bucket.get("delete-me.txt")
        assert result is None


class TestInfo:
    @pytest.mark.asyncio
    async def test_existing(self, bucket: Bucket) -> None:
        info = await bucket.info("hello.txt")
        assert info is not None
        assert info.key == "hello.txt"
        assert info.size == len(b"Hello, World!")
        assert info.content_type == "text/plain"
        assert info.last_modified is not None
        assert info.etag != ""
        assert info.metadata.get("greeting") == "hello"

    @pytest.mark.asyncio
    async def test_missing(self, bucket: Bucket) -> None:
        info = await bucket.info("nonexistent.txt")
        assert info is None


class TestExists:
    @pytest.mark.asyncio
    async def test_true(self, bucket: Bucket) -> None:
        assert await bucket.exists("hello.txt") is True

    @pytest.mark.asyncio
    async def test_false(self, bucket: Bucket) -> None:
        assert await bucket.exists("nonexistent.txt") is False


class TestList:
    @pytest.mark.asyncio
    async def test_full_prefix(self, bucket: Bucket) -> None:
        items = [item async for item in bucket.list(ListObjectsOptions(prefix="list-test/"))]
        assert len(items) == 15

    @pytest.mark.asyncio
    async def test_pagination(self, bucket: Bucket) -> None:
        items = [
            item async for item in bucket.list(ListObjectsOptions(prefix="list-test/", max_keys=5))
        ]
        assert len(items) == 15

    @pytest.mark.asyncio
    async def test_cursor_resume(self, bucket: Bucket) -> None:
        listing = bucket.list(ListObjectsOptions(prefix="list-test/", max_keys=5))
        first_batch: list[Any] = []
        count = 0
        async for item in listing:
            first_batch.append(item)
            count += 1
            if count >= 5:
                break

        cursor = listing.cursor
        assert cursor is not None

        # Resume from cursor
        remaining = [
            item
            async for item in bucket.list(
                ListObjectsOptions(prefix="list-test/", max_keys=5, cursor=cursor)
            )
        ]
        assert len(remaining) > 0

        # No duplicates
        first_keys = {item.key for item in first_batch}
        remaining_keys = {item.key for item in remaining}
        assert first_keys.isdisjoint(remaining_keys)

    @pytest.mark.asyncio
    async def test_empty_prefix(self, bucket: Bucket) -> None:
        items = [
            item async for item in bucket.list(ListObjectsOptions(prefix="nonexistent-prefix/"))
        ]
        assert items == []


class TestCopy:
    @pytest.mark.asyncio
    async def test_same_bucket(self, bucket: Bucket) -> None:
        await bucket.copy("hello.txt", CopyDestination(key="hello-copy.txt"))
        result = await bucket.get("hello-copy.txt")
        assert result is not None
        assert await result.read_text() == "Hello, World!"

    @pytest.mark.asyncio
    async def test_cross_bucket(self, bucket: Bucket, dest_bucket: Bucket) -> None:
        # A handle rather than a name, because the name a deployment gave a
        # bucket is not something a handler is written against.
        await bucket.copy(
            "hello.txt",
            CopyDestination(key="hello-cross.txt", store=dest_bucket),
        )
        result = await dest_bucket.get("hello-cross.txt")
        assert result is not None
        assert await result.read_text() == "Hello, World!"

    @pytest.mark.asyncio
    async def test_metadata_override(self, bucket: Bucket) -> None:
        await bucket.copy(
            "hello.txt",
            CopyDestination(key="hello-meta.txt"),
            CopyObjectOptions(metadata={"custom": "value"}),
        )
        info = await bucket.info("hello-meta.txt")
        assert info is not None
        assert info.metadata.get("custom") == "value"

        # Body preserved
        result = await bucket.get("hello-meta.txt")
        assert result is not None
        assert await result.read_text() == "Hello, World!"


class TestSignUrl:
    @pytest.mark.asyncio
    async def test_read(self, bucket: Bucket) -> None:
        signed = await bucket.sign_url("hello.txt", SignUrlOptions(method="get"))
        assert "hello.txt" in signed.url
        assert signed.url.startswith("http")

    @pytest.mark.asyncio
    async def test_write(self, bucket: Bucket) -> None:
        signed = await bucket.sign_url("signed-upload.txt", SignUrlOptions(method="put"))
        assert "signed-upload.txt" in signed.url
        assert signed.url.startswith("http")

    @pytest.mark.asyncio
    async def test_expiry(self, bucket: Bucket) -> None:
        before = datetime.now(tz=UTC)
        signed = await bucket.sign_url("hello.txt", SignUrlOptions(expires_in=120))
        assert signed.expires_at >= before + timedelta(seconds=120)

    @pytest.mark.asyncio
    async def test_write_url_accepts_the_content_type_it_was_signed_for(
        self, bucket: Bucket
    ) -> None:
        signed = await bucket.sign_url(
            "signed-typed.txt",
            SignUrlOptions(method="put", content_type="text/plain"),
        )

        async with httpx.AsyncClient() as client:
            response = await client.put(
                signed.url, content=b"signed body", headers={"Content-Type": "text/plain"}
            )
        assert response.status_code == 200

        info = await bucket.info("signed-typed.txt")
        assert info is not None
        assert info.content_type == "text/plain"


class TestVersioning:
    """What only a bucket that actually keeps versions can establish."""

    @pytest.mark.asyncio
    async def test_a_version_is_read_back_as_it_was_written(self, versioned_bucket: Bucket) -> None:
        first = await versioned_bucket.put("versioned/1.txt", "the first")
        assert first.version_id is not None
        second = await versioned_bucket.put("versioned/1.txt", "the second")
        assert second.version_id != first.version_id

        current = await versioned_bucket.get("versioned/1.txt")
        assert current is not None
        assert await current.read_text() == "the second"

        old = await versioned_bucket.get(
            "versioned/1.txt", GetObjectOptions(version_id=first.version_id)
        )
        assert old is not None
        assert await old.read_text() == "the first"
        assert old.info.version_id == first.version_id

        info = await versioned_bucket.info(
            "versioned/1.txt", InfoOptions(version_id=first.version_id)
        )
        assert info is not None
        assert info.size == len("the first")

    @pytest.mark.asyncio
    async def test_a_delete_hides_the_versions_and_naming_one_removes_it(
        self, versioned_bucket: Bucket
    ) -> None:
        written = await versioned_bucket.put("versioned/2.txt", "still here")

        await versioned_bucket.delete("versioned/2.txt")
        assert await versioned_bucket.get("versioned/2.txt") is None

        hidden = await versioned_bucket.get(
            "versioned/2.txt", GetObjectOptions(version_id=written.version_id)
        )
        assert hidden is not None, "the version itself should still be there"

        await versioned_bucket.delete(
            "versioned/2.txt", DeleteOptions(version_id=written.version_id)
        )
        assert (
            await versioned_bucket.get(
                "versioned/2.txt", GetObjectOptions(version_id=written.version_id)
            )
            is None
        )

    @pytest.mark.asyncio
    async def test_a_version_is_there_while_the_current_one_is_not(
        self, versioned_bucket: Bucket
    ) -> None:
        # The distinction naming a version makes, and one only a real versioned
        # bucket shows: a delete leaves a marker as the current version, so the
        # key has nothing current while the version under it is still there.
        key = "versioned/presence.txt"
        written = await versioned_bucket.put(key, "here")

        assert await versioned_bucket.exists(key) is True

        await versioned_bucket.delete(key)
        assert await versioned_bucket.exists(key) is False
        assert (
            await versioned_bucket.exists(key, ExistsOptions(version_id=written.version_id)) is True
        )

        await versioned_bucket.delete(key, DeleteOptions(version_id=written.version_id))
        assert (
            await versioned_bucket.exists(key, ExistsOptions(version_id=written.version_id))
            is False
        )

    @pytest.mark.asyncio
    async def test_a_marker_version_reads_as_an_absence(self, versioned_bucket: Bucket) -> None:
        # list_versions hands back the markers along with the versions, so a
        # marker's id is the kind a caller passes straight back in. S3 answers a
        # read of one with 405 rather than 404, which only the real service
        # shows.
        key = "versioned/marker.txt"
        await versioned_bucket.put(key, "here")
        await versioned_bucket.delete(key)

        marker_id = None
        async for version in versioned_bucket.list_versions(ListObjectsOptions(prefix=key)):
            if version.is_delete_marker:
                marker_id = version.version_id
        assert marker_id is not None

        assert await versioned_bucket.get(key, GetObjectOptions(version_id=marker_id)) is None
        assert await versioned_bucket.info(key, InfoOptions(version_id=marker_id)) is None
        assert await versioned_bucket.exists(key, ExistsOptions(version_id=marker_id)) is False

    @pytest.mark.asyncio
    async def test_the_versions_of_a_key_are_listed_with_the_markers(
        self, versioned_bucket: Bucket
    ) -> None:
        key = "versioned/listed.txt"
        first = await versioned_bucket.put(key, "one")
        second = await versioned_bucket.put(key, "two")
        await versioned_bucket.delete(key)

        found = [
            version
            async for version in versioned_bucket.list_versions(ListObjectsOptions(prefix=key))
        ]

        assert len(found) == 3, "two writes and the marker the delete left"
        assert found[0].is_delete_marker is True
        assert found[0].is_current is True
        assert found[1].version_id == second.version_id
        assert found[2].version_id == first.version_id


class TestDeleteMany:
    """Removing several objects in one request."""

    @pytest.mark.asyncio
    async def test_several_objects_are_deleted_in_one_request(self, bucket: Bucket) -> None:
        refs = []
        for i in range(5):
            key = f"many/{i}.txt"
            await bucket.put(key, "x")
            refs.append(ObjectRef(key=key))

        result = await bucket.delete_many(refs)

        assert len(result.deleted) == 5
        assert result.failed == []
        assert result.unsent == []
        for ref in refs:
            assert await bucket.exists(ref.key) is False

    @pytest.mark.asyncio
    async def test_deleting_a_key_that_holds_nothing_is_not_a_failure(self, bucket: Bucket) -> None:
        # S3 answers a delete of something absent the same way it answers one
        # that was there, which is what makes a retry safe.
        result = await bucket.delete_many([ObjectRef(key="many/never-existed.txt")])

        assert len(result.deleted) == 1
        assert result.failed == []
