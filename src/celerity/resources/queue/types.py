"""Queue resource ABCs and message types."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from celerity.resources.serialise import MessageBody


class QueueClient(ABC):
    """Top-level queue client managing provider connections.

    Resource name to provider-specific identifier mapping (e.g. SQS
    queue URL) is resolved at construction time so ``queue()`` takes
    only the logical resource name.
    """

    @abstractmethod
    def queue(self, name: str) -> Queue:
        """Get a queue handle for a named queue resource.

        Args:
            name: The logical resource name. The provider maps this
                to a physical identifier internally.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying provider connection."""


class Queue(ABC):
    """Per-queue handle for sending messages.

    The ``body`` argument accepts a plain string, a dict, a dataclass,
    a Pydantic model, or any JSON-serializable value.  Non-string values
    are automatically serialized to a JSON string before being sent.
    """

    @abstractmethod
    async def send_message(
        self,
        body: MessageBody,
        options: SendMessageOptions | None = None,
    ) -> str:
        """Send a single message to the queue.

        Returns the message ID assigned by the provider.
        """

    @abstractmethod
    async def send_message_batch(
        self,
        entries: list[BatchSendEntry],
    ) -> BatchSendResult:
        """Send a batch of messages.

        Automatically chunks batches larger than the provider limit
        (10 for SQS), and accounts for every entry exactly once across the
        result's three lists.

        A batch can be taken in part, which is not an error: the
        provider accepts the entries it will and refuses the rest, and
        those refusals are the result's ``failed``. A request that does
        not complete is not an error either — the entries it carried,
        along with any the batch never got to, are the result's
        ``unsent``. Chunking stops at the first request that fails
        rather than sending the rest, since a provider that could not
        answer one is unlikely to answer the next.
        """


@dataclass(frozen=True, slots=True)
class SendMessageOptions:
    """Options for sending a single message."""

    group_id: str | None = None
    deduplication_id: str | None = None
    delay_seconds: int | None = None
    attributes: dict[str, str] | None = None


@dataclass(frozen=True, slots=True)
class BatchSendEntry:
    """A single entry in a batch send request."""

    id: str
    """The caller's own name for this entry, which the result carries back.

    Not sent to the provider, and so under no constraint from it:
    anything the caller can tell apart will do, and two entries may
    share one. Entries are addressed on the wire by their position
    instead, because SQS holds the ids of one request to a narrow
    alphabet and requires them to be unique.
    """

    body: MessageBody
    group_id: str | None = None
    deduplication_id: str | None = None
    delay_seconds: int | None = None
    attributes: dict[str, str] | None = None


@dataclass(frozen=True, slots=True)
class BatchSendSuccess:
    """A successfully sent message in a batch."""

    id: str
    message_id: str


@dataclass(frozen=True, slots=True)
class BatchSendFailure:
    """A failed message in a batch."""

    id: str
    code: str
    message: str
    sender_fault: bool


@dataclass(frozen=True, slots=True)
class BatchSendUnsent:
    """An entry the provider was never able to answer for.

    Not a refusal: the provider said nothing about it, because the
    request carrying it did not complete, or because an earlier request
    did not and the rest were not attempted. A batch larger than the
    provider's own limit is more than one request, so some entries can
    be sent while others are not even attempted.

    ``error`` is what stopped the batch, the same for every unsent
    entry: one request failing is what leaves the rest unattempted. An
    entry of the request that actually failed may or may not have
    reached the provider, which is a reason to send it again rather
    than a reason not to, since a message delivered twice is something a
    consumer has to withstand regardless.
    """

    id: str
    error: Exception


@dataclass(frozen=True, slots=True)
class BatchSendResult:
    """Result of a batch send operation.

    Every entry handed over appears in exactly one of the three lists,
    so a caller reads what to do next rather than working it out by
    comparing the result against what it sent.

    Three lists rather than one of outcomes, because each calls for
    something different: a success is a record of what was sent, a
    failure is an entry the provider was asked about and refused, and an
    unsent entry is one it was never able to answer for.
    """

    successful: list[BatchSendSuccess] = field(default_factory=list)
    failed: list[BatchSendFailure] = field(default_factory=list)
    unsent: list[BatchSendUnsent] = field(default_factory=list)
