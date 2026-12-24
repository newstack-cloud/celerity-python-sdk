"""Consumer (message queue / event source) types."""

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class SourceType(StrEnum):
    BUCKET = "bucket"
    DATASTORE = "datastore"
    QUEUE = "queue"
    TOPIC = "topic"


class BucketEventType(StrEnum):
    CREATED = "created"
    DELETED = "deleted"
    METADATA_UPDATED = "metadataUpdated"


class DatastoreEventType(StrEnum):
    INSERTED = "inserted"
    MODIFIED = "modified"
    REMOVED = "removed"


@dataclass
class ConsumerMessage:
    """A single message from a consumer event source."""

    message_id: str
    body: str
    source: str
    source_type: str | None = None
    source_name: str | None = None
    event_type: str | None = None
    message_attributes: dict[str, Any] | None = None
    vendor: Any = None


@dataclass
class ConsumerEventInput:
    """Batch of messages delivered to a consumer handler."""

    handler_tag: str
    messages: list[ConsumerMessage]
    vendor: Any = None
    trace_context: dict[str, str] | None = None


@dataclass
class MessageProcessingFailure:
    """One message in a batch that could not be processed.

    Attributes:
        message_id: Must be the id the message arrived with. An id matching
            nothing in the batch would leave nothing behind, so the runtime
            refuses the whole answer rather than acknowledging a batch it
            cannot apply.
        error_message: Optional description of what went wrong.
    """

    message_id: str
    error_message: str | None = None


@dataclass
class EventResult:
    """Result of processing a consumer or schedule event.

    For a source that acknowledges, a queue, a topic or a schedule, this decides
    what happens to the message rather than only reporting what happened. A
    success acknowledges it and it is not delivered again; a failure leaves it
    on its source, which redelivers it according to its own rules.

    Attributes:
        success: Whether the event was processed successfully. Reporting success
            for work the handler did not do means never seeing that work again.
        failures: The messages in a batch that could not be processed. Naming
            messages is how a handler answers for each one separately, those
            named are left on the source to be delivered again and the rest are
            acknowledged, so a handler that processed most of a batch does not
            have all of it sent back. Failing without naming any answers for the
            whole batch, and none of it is acknowledged. A non-empty list is
            taken as the answer even alongside a success, and is ignored for
            schedule handlers, which receive one message.
        error_message: Optional error message, used for schedule handler
            failures.
    """

    success: bool
    failures: list[MessageProcessingFailure] | None = None
    error_message: str | None = None


@dataclass
class ValidatedConsumerMessage[T]:
    """A consumer message with a parsed and validated body."""

    message_id: str
    body: str
    source: str
    parsed_body: T | None = None
    source_type: str | None = None
    source_name: str | None = None
    event_type: str | None = None
    message_attributes: dict[str, Any] | None = None
    vendor: Any = None


@dataclass
class BucketEvent:
    """Parsed body for bucket change events."""

    key: str
    size: int | None = None
    e_tag: str | None = None


@dataclass
class DatastoreEvent:
    """Parsed body for datastore change events."""

    keys: dict[str, Any] = field(default_factory=dict)
    new_item: dict[str, Any] | None = None
    old_item: dict[str, Any] | None = None
