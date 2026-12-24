"""Topic resource ABCs and publish types."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from celerity.resources.serialise import MessageBody


class TopicClient(ABC):
    """Top-level topic client managing the underlying connection.

    Resource name to provider-specific identifier mapping (e.g. SNS
    topic ARN) is resolved at construction time so ``topic()`` takes
    only the logical resource name.
    """

    @abstractmethod
    def topic(self, name: str) -> Topic:
        """Get a topic handle for a named resource.

        Args:
            name: The logical resource name. The provider maps this
                to a physical identifier internally.
        """

    @abstractmethod
    async def close(self) -> None:
        """Close the underlying connection."""


class Topic(ABC):
    """Per-resource topic handle for publishing messages.

    The ``body`` argument accepts a plain string, a dict, a dataclass,
    a Pydantic model, or any JSON-serializable value.  Non-string values
    are automatically serialized to a JSON string before being sent.
    """

    @abstractmethod
    async def publish(
        self,
        body: MessageBody,
        options: PublishOptions | None = None,
    ) -> str:
        """Publish a single message to the topic.

        Returns the message ID assigned by the provider.
        """

    @abstractmethod
    async def publish_batch(
        self,
        entries: list[BatchPublishEntry],
    ) -> BatchPublishResult:
        """Publish a batch of messages.

        Automatically chunks batches larger than the provider limit
        (10 for SNS), and accounts for every entry exactly once across the
        result's three lists.

        A batch can be taken in part, which is not an error: the
        provider accepts the entries it will and refuses the rest, and
        those refusals are the result's ``failed``. A request that does
        not complete is not an error either — the entries it carried,
        along with any the batch never got to, are the result's
        ``unsent``. Chunking stops at the first request that fails
        rather than publishing the rest, since a provider that could not
        answer one is unlikely to answer the next.
        """


@dataclass(frozen=True, slots=True)
class PublishOptions:
    """Options for a single publish operation."""

    group_id: str | None = None
    deduplication_id: str | None = None
    subject: str | None = None
    attributes: dict[str, str] | None = None


@dataclass(frozen=True, slots=True)
class BatchPublishEntry:
    """A single entry in a batch publish request."""

    id: str
    """The caller's own name for this entry, which the result carries back.

    Not sent to the provider, and so under no constraint from it:
    anything the caller can tell apart will do, and two entries may
    share one. Entries are addressed on the wire by their position
    instead, because SNS holds the ids of one request to a narrow
    alphabet and requires them to be unique.
    """

    body: MessageBody
    group_id: str | None = None
    deduplication_id: str | None = None
    subject: str | None = None
    attributes: dict[str, str] | None = None


@dataclass(frozen=True, slots=True)
class BatchPublishSuccess:
    """A single successful entry in a batch publish result."""

    id: str
    message_id: str


@dataclass(frozen=True, slots=True)
class BatchPublishFailure:
    """A single failed entry in a batch publish result."""

    id: str
    code: str
    message: str
    sender_fault: bool


@dataclass(frozen=True, slots=True)
class BatchPublishUnsent:
    """An entry the provider was never able to answer for.

    Not a refusal: the provider said nothing about it, because the
    request carrying it did not complete, or because an earlier request
    did not and the rest were not attempted. A batch larger than the
    provider's own limit is more than one request, so some entries can
    be published while others are not even attempted.

    ``error`` is what stopped the batch, the same for every unsent
    entry: one request failing is what leaves the rest unattempted. An
    entry of the request that actually failed may or may not have
    reached the provider, which is a reason to publish it again rather
    than a reason not to, since a message delivered twice is something a
    consumer has to withstand regardless.
    """

    id: str
    error: Exception


@dataclass(frozen=True, slots=True)
class BatchPublishResult:
    """Result of a batch publish operation.

    Every entry handed over appears in exactly one of the three lists,
    so a caller reads what to do next rather than working it out by
    comparing the result against what it published.

    Three lists rather than one of outcomes, because each calls for
    something different: a success is a record of what was published, a
    failure is an entry the provider was asked about and refused, and an
    unsent entry is one it was never able to answer for.
    """

    successful: list[BatchPublishSuccess] = field(default_factory=list)
    failed: list[BatchPublishFailure] = field(default_factory=list)
    unsent: list[BatchPublishUnsent] = field(default_factory=list)
