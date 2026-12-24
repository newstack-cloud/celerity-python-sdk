"""SQS queue client and per-queue implementation."""

from __future__ import annotations

import logging
from contextlib import AsyncExitStack
from functools import partial
from typing import TYPE_CHECKING, Any

from celerity.resources.queue.errors import QueueError
from celerity.resources.queue.types import (
    BatchSendEntry,
    BatchSendFailure,
    BatchSendResult,
    BatchSendSuccess,
    BatchSendUnsent,
    Queue,
    QueueClient,
    SendMessageOptions,
)
from celerity.resources.serialise import MessageBody, serialise_body

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    import aioboto3
    from types_aiobotocore_sqs.client import SQSClient

    from celerity.resources.queue.providers.sqs.types import SQSQueueConfig
    from celerity.types.telemetry import CelerityTracer

logger = logging.getLogger("celerity.queue.sqs")

_SQS_BATCH_LIMIT = 10


class SQSQueueClient(QueueClient):
    """QueueClient backed by SQS via aioboto3."""

    def __init__(
        self,
        session: aioboto3.Session,
        config: SQSQueueConfig,
        tracer: CelerityTracer | None = None,
        resource_ids: dict[str, str] | None = None,
        resource_regions: dict[str, str] | None = None,
    ) -> None:
        self._session = session
        self._config = config
        self._tracer = tracer
        self._resource_ids = resource_ids or {}
        self._resource_regions = resource_regions or {}
        self._exit_stack = AsyncExitStack()
        # One client per region, keyed by it, with the empty string standing for
        # the application's own. A single client was enough while every resource
        # was one the deployment created for this application, since those are
        # all in its region. A resource the blueprint declares as external may
        # be anywhere, and a service routes a request by the region the client
        # was built for.
        self._clients: dict[str, SQSClient] = {}

    async def _ensure_client(self, region: str = "") -> SQSClient:
        """Lazily create the SQS client for a region on first use.

        An empty region is the application's own, which is what the
        deployment records for everything it created for this application.
        """
        client = self._clients.get(region)
        if client is None:
            kwargs: dict[str, Any] = {}
            # The recorded region where there is one, and the captured
            # configuration's otherwise, which is the application's own.
            if region or self._config.region:
                kwargs["region_name"] = region or self._config.region
            if self._config.endpoint_url:
                kwargs["endpoint_url"] = self._config.endpoint_url
            if self._config.credentials:
                kwargs["aws_access_key_id"] = self._config.credentials.access_key_id
                kwargs["aws_secret_access_key"] = self._config.credentials.secret_access_key
            client = await self._exit_stack.enter_async_context(
                self._session.client("sqs", **kwargs)
            )
            self._clients[region] = client
            logger.debug(
                "created SQS client region=%s endpoint=%s",
                region or self._config.region,
                self._config.endpoint_url,
            )
        return client

    def queue(self, name: str) -> Queue:
        queue_url = self._resource_ids.get(name, "")
        if not queue_url:
            raise QueueError(f"No queue URL configured for resource {name!r}")
        region = self._resource_regions.get(name, "")
        return SQSQueue(
            client_provider=partial(self._ensure_client, region),
            queue_url=queue_url,
            tracer=self._tracer,
        )

    async def close(self) -> None:
        """Close the underlying client session."""
        await self._exit_stack.aclose()
        self._clients.clear()


class SQSQueue(Queue):
    """Per-queue SQS implementation."""

    def __init__(
        self,
        client_provider: Callable[[], Awaitable[SQSClient]],
        queue_url: str,
        tracer: CelerityTracer | None = None,
    ) -> None:
        self._client_provider = client_provider
        self._queue_url = queue_url
        self._tracer = tracer

    async def _traced(
        self,
        name: str,
        fn: Callable[..., Awaitable[Any]],
        attributes: dict[str, Any] | None = None,
    ) -> Any:
        """Execute *fn* within a tracer span if a tracer is available."""
        if not self._tracer:
            return await fn()
        return await self._tracer.with_span(name, lambda _span: fn(), attributes=attributes)

    async def send_message(
        self,
        body: MessageBody,
        options: SendMessageOptions | None = None,
    ) -> str:
        serialised = serialise_body(body)
        result: str = await self._traced(
            "celerity.queue.send_message",
            lambda: self._send_message(serialised, options),
            attributes={"queue.url": self._queue_url},
        )
        return result

    async def send_message_batch(
        self,
        entries: list[BatchSendEntry],
    ) -> BatchSendResult:
        result: BatchSendResult = await self._traced(
            "celerity.queue.send_message_batch",
            lambda: self._send_message_batch(entries),
            attributes={
                "queue.url": self._queue_url,
                "queue.batch_size": len(entries),
            },
        )
        return result

    async def _send_message(
        self,
        body: str,
        options: SendMessageOptions | None,
    ) -> str:
        logger.debug("send_message %s", self._queue_url)
        client = await self._client_provider()
        params: dict[str, Any] = {
            "QueueUrl": self._queue_url,
            "MessageBody": body,
        }
        if options:
            if options.group_id is not None:
                params["MessageGroupId"] = options.group_id
            if options.deduplication_id is not None:
                params["MessageDeduplicationId"] = options.deduplication_id
            if options.delay_seconds is not None:
                params["DelaySeconds"] = options.delay_seconds
            if options.attributes:
                params["MessageAttributes"] = _build_message_attributes(options.attributes)

        try:
            response = await client.send_message(**params)
        except Exception as exc:
            raise QueueError(f"SQS send_message failed: {exc}", cause=exc) from exc

        message_id: str = response["MessageId"]
        return message_id

    async def _send_message_batch(
        self,
        entries: list[BatchSendEntry],
    ) -> BatchSendResult:
        logger.debug("send_message_batch %s count=%d", self._queue_url, len(entries))
        client = await self._client_provider()

        all_successful: list[BatchSendSuccess] = []
        all_failed: list[BatchSendFailure] = []

        # Auto-chunk into groups of 10 (SQS batch limit).
        for i in range(0, len(entries), _SQS_BATCH_LIMIT):
            chunk = entries[i : i + _SQS_BATCH_LIMIT]

            sqs_entries = [_build_batch_entry(e, n) for n, e in enumerate(chunk)]

            try:
                response = await client.send_message_batch(
                    QueueUrl=self._queue_url,
                    Entries=sqs_entries,  # type: ignore[arg-type]
                )
            except Exception as exc:
                # The chunks before this one were sent. Reporting only a
                # failure would have the caller send them again, so the entries
                # this request carried and every one the batch has not reached
                # are reported as unsent and the ones that went are kept.
                error = QueueError(f"SQS send_message_batch failed: {exc}", cause=exc)
                return BatchSendResult(
                    successful=all_successful,
                    failed=all_failed,
                    unsent=[BatchSendUnsent(id=e.id, error=error) for e in entries[i:]],
                )

            for success in response.get("Successful", []):
                all_successful.append(
                    BatchSendSuccess(
                        id=chunk[int(success["Id"])].id,
                        message_id=success["MessageId"],
                    )
                )
            for failure in response.get("Failed", []):
                all_failed.append(
                    BatchSendFailure(
                        id=chunk[int(failure["Id"])].id,
                        code=failure["Code"],
                        message=failure.get("Message", ""),
                        sender_fault=failure.get("SenderFault", False),
                    )
                )

        return BatchSendResult(successful=all_successful, failed=all_failed)


def _build_message_attributes(
    attributes: dict[str, str],
) -> dict[str, dict[str, str]]:
    """Convert a flat dict to SQS MessageAttributes format."""
    return {key: {"DataType": "String", "StringValue": value} for key, value in attributes.items()}


def _build_batch_entry(entry: BatchSendEntry, index: int) -> dict[str, Any]:
    """Convert a BatchSendEntry to an SQS SendMessageBatchRequestEntry.

    Addressed by its position in the chunk rather than by the id the
    caller gave it: SQS holds the ids of one request to a narrow
    alphabet and requires them to be unique, neither of which a caller
    naming its own entries can be held to. The position is only a wire
    address — the caller's id is what the result carries back.
    """
    item: dict[str, Any] = {
        "Id": str(index),
        "MessageBody": serialise_body(entry.body),
    }
    if entry.group_id is not None:
        item["MessageGroupId"] = entry.group_id
    if entry.deduplication_id is not None:
        item["MessageDeduplicationId"] = entry.deduplication_id
    if entry.delay_seconds is not None:
        item["DelaySeconds"] = entry.delay_seconds
    if entry.attributes:
        item["MessageAttributes"] = _build_message_attributes(entry.attributes)
    return item
