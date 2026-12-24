"""What a region the deployment recorded does to the client a handle is reached with.

A resource the deployment created for this application is in the application's own
region, and every handle shared one client for it. A resource the blueprint declares as
external may be anywhere, and a service routes a request by the region the client was
built for: S3 refuses a request that reaches the wrong region rather than routing it.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from celerity.resources.bucket.providers.s3.client import S3Bucket, S3ObjectStorage
from celerity.resources.bucket.providers.s3.types import S3ObjectStorageConfig
from celerity.resources.datastore.providers.dynamodb.client import DynamoDBDatastoreClient
from celerity.resources.datastore.providers.dynamodb.types import DynamoDBDatastoreConfig
from celerity.resources.queue.providers.sqs.client import SQSQueueClient
from celerity.resources.queue.providers.sqs.types import SQSQueueConfig
from celerity.resources.topic.providers.sns.client import SNSTopicClient
from celerity.resources.topic.providers.sns.types import SNSTopicConfig


def fake_session() -> MagicMock:
    """A session handing back a distinct client per call, so two are told apart."""
    session = MagicMock()

    def new_client(_service: str, **_kwargs: Any) -> MagicMock:
        ctx = MagicMock()
        ctx.__aenter__ = AsyncMock(return_value=MagicMock())
        ctx.__aexit__ = AsyncMock(return_value=None)
        return ctx

    session.client = MagicMock(side_effect=new_client)
    return session


def regions_asked_for(session: MagicMock) -> list[str | None]:
    return [call.kwargs.get("region_name") for call in session.client.call_args_list]


class TestABucketInTheApplicationsOwnRegion:
    @pytest.mark.asyncio
    async def test_one_client_serves_every_bucket(self) -> None:
        session = fake_session()
        storage = S3ObjectStorage(
            session=session,
            config=S3ObjectStorageConfig(region="eu-west-1"),
            resource_ids={"orders": "orders-prod", "archive": "archive-prod"},
        )

        first = await storage._ensure_client()
        second = await storage._ensure_client()

        assert first is second
        session.client.assert_called_once()
        assert regions_asked_for(session) == ["eu-west-1"]


class TestABucketRecordedInAnotherRegion:
    @pytest.mark.asyncio
    async def test_gets_a_client_built_for_that_region(self) -> None:
        session = fake_session()
        storage = S3ObjectStorage(
            session=session,
            config=S3ObjectStorageConfig(region="eu-west-1"),
            resource_ids={"archive": "acme-central-archive"},
            resource_regions={"archive": "us-east-1"},
        )

        own = await storage._ensure_client()
        elsewhere = await storage._ensure_client("us-east-1")

        assert own is not elsewhere
        assert regions_asked_for(session) == ["eu-west-1", "us-east-1"]

    @pytest.mark.asyncio
    async def test_one_client_per_region_rather_than_per_bucket(self) -> None:
        session = fake_session()
        storage = S3ObjectStorage(
            session=session,
            config=S3ObjectStorageConfig(region="eu-west-1"),
            resource_ids={"one": "acme-one", "two": "acme-two"},
            resource_regions={"one": "us-east-1", "two": "us-east-1"},
        )

        first = await storage._ensure_client("us-east-1")
        second = await storage._ensure_client("us-east-1")

        assert first is second
        session.client.assert_called_once()

    @pytest.mark.asyncio
    async def test_a_handle_is_bound_to_its_own_region(self) -> None:
        # The handle carries a client provider bound to the region recorded for that
        # resource, so a handler calling through it reaches the right one without
        # naming a region itself.
        session = fake_session()
        storage = S3ObjectStorage(
            session=session,
            config=S3ObjectStorageConfig(region="eu-west-1"),
            resource_ids={"orders": "orders-prod", "archive": "acme-central-archive"},
            resource_regions={"archive": "us-east-1"},
        )

        own = storage.bucket("orders")
        elsewhere = storage.bucket("archive")
        await own._client_provider()  # type: ignore[attr-defined]
        await elsewhere._client_provider()  # type: ignore[attr-defined]

        assert regions_asked_for(session) == ["eu-west-1", "us-east-1"]

    @pytest.mark.asyncio
    async def test_closing_gives_back_every_regions_client(self) -> None:
        session = fake_session()
        storage = S3ObjectStorage(
            session=session,
            config=S3ObjectStorageConfig(region="eu-west-1"),
            resource_ids={"archive": "acme-central-archive"},
        )
        await storage._ensure_client()
        await storage._ensure_client("us-east-1")

        await storage.close()

        assert storage._clients == {}


class TestTheOtherThreeResourceKinds:
    """The same arrangement, since all four are reached through a regional client."""

    @pytest.mark.asyncio
    async def test_a_queue_recorded_elsewhere_gets_its_own_client(self) -> None:
        session = fake_session()
        client = SQSQueueClient(
            session=session,
            config=SQSQueueConfig(region="eu-west-1"),
            resource_ids={"work": "https://sqs.us-east-1.amazonaws.com/999/work"},
            resource_regions={"work": "us-east-1"},
        )

        handle = client.queue("work")
        await handle._client_provider()  # type: ignore[attr-defined]

        assert regions_asked_for(session) == ["us-east-1"]

    @pytest.mark.asyncio
    async def test_a_topic_recorded_elsewhere_gets_its_own_client(self) -> None:
        session = fake_session()
        client = SNSTopicClient(
            session=session,
            config=SNSTopicConfig(region="eu-west-1"),
            resource_ids={"events": "arn:aws:sns:us-east-1:999:events"},
            resource_regions={"events": "us-east-1"},
        )

        handle = client.topic("events")
        await handle._client_provider()  # type: ignore[attr-defined]

        assert regions_asked_for(session) == ["us-east-1"]

    @pytest.mark.asyncio
    async def test_a_table_recorded_elsewhere_gets_its_own_client(self) -> None:
        session = fake_session()
        client = DynamoDBDatastoreClient(
            session=session,
            config=DynamoDBDatastoreConfig(region="eu-west-1"),
            resource_ids={"orders": "acme-central-orders"},
            resource_regions={"orders": "us-east-1"},
        )

        handle = client.datastore("orders")
        await handle._client_provider()  # type: ignore[attr-defined]

        assert regions_asked_for(session) == ["us-east-1"]

    @pytest.mark.asyncio
    async def test_two_same_named_tables_in_two_regions_keep_separate_schemas(self) -> None:
        # A table name is only unique within one region, so two regions may each hold a
        # table of the same name. They are two tables, and keying a schema cache by the
        # name alone would read one table's key schema and apply it to the other's.
        session = fake_session()
        client = DynamoDBDatastoreClient(
            session=session,
            config=DynamoDBDatastoreConfig(region="eu-west-1"),
            resource_ids={"own": "orders", "elsewhere": "orders"},
            resource_regions={"elsewhere": "us-east-1"},
        )

        client.datastore("own")
        client.datastore("elsewhere")

        assert set(client._schemas) == {("", "orders"), ("us-east-1", "orders")}


class TestANoRegionRecordedAtAll:
    @pytest.mark.asyncio
    async def test_is_the_applications_own_rather_than_a_failure(self) -> None:
        session = fake_session()
        client = SQSQueueClient(
            session=session,
            config=SQSQueueConfig(region="eu-west-1"),
            resource_ids={"work": "https://sqs.eu-west-1.amazonaws.com/123/work"},
        )

        handle = client.queue("work")
        await handle._client_provider()  # type: ignore[attr-defined]

        assert regions_asked_for(session) == ["eu-west-1"]


class TestCopyingIntoABucketInAnotherRegion:
    @pytest.mark.asyncio
    async def test_sends_the_copy_with_the_destinations_client(self) -> None:
        # S3 routes a copy to the bucket being written to and refuses a request that
        # reaches another region, so the destination's region decides the client. The
        # source may be elsewhere and S3 reads it from there.
        from celerity.resources.bucket.types import CopyDestination

        source_client = MagicMock()
        source_client.copy_object = AsyncMock(return_value={})
        dest_client = MagicMock()
        dest_client.copy_object = AsyncMock(return_value={"CopyObjectResult": {"ETag": '"copied"'}})

        source = S3Bucket(
            client_provider=AsyncMock(return_value=source_client),
            bucket_name="orders-prod",
        )
        dest = S3Bucket(
            client_provider=AsyncMock(return_value=dest_client),
            bucket_name="acme-central-archive",
            region="us-east-1",
        )

        await source.copy("orders/1.json", CopyDestination(key="1.json", store=dest))

        dest_client.copy_object.assert_awaited_once()
        source_client.copy_object.assert_not_awaited()
        params = dest_client.copy_object.await_args.kwargs
        assert params["Bucket"] == "acme-central-archive"
        assert params["CopySource"] == "orders-prod/orders/1.json"

    @pytest.mark.asyncio
    async def test_a_copy_within_one_bucket_uses_that_buckets_client(self) -> None:
        from celerity.resources.bucket.types import CopyDestination

        client = MagicMock()
        client.copy_object = AsyncMock(return_value={"CopyObjectResult": {"ETag": '"copied"'}})
        bucket = S3Bucket(
            client_provider=AsyncMock(return_value=client),
            bucket_name="orders-prod",
        )

        await bucket.copy("orders/1.json", CopyDestination(key="archive/1.json"))

        client.copy_object.assert_awaited_once()
        assert client.copy_object.await_args.kwargs["Bucket"] == "orders-prod"
