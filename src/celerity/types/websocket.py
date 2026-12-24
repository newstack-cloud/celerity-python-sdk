"""WebSocket types."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable


class WebSocketEventType(StrEnum):
    CONNECT = "connect"
    MESSAGE = "message"
    DISCONNECT = "disconnect"


class WebSocketMessageType(StrEnum):
    JSON = "json"
    BINARY = "binary"


@dataclass
class WebSocketRequestContext:
    """Connection-level context from the WebSocket upgrade request."""

    request_id: str
    request_time: float
    path: str
    protocol_version: str
    headers: dict[str, str | list[str]]
    user_agent: str | None = None
    client_ip: str = ""
    query: dict[str, str | list[str]] | None = None
    cookies: dict[str, str] | None = None
    auth: dict[str, Any] | None = None
    trace_context: dict[str, str] | None = None


@dataclass
class WebSocketMessage:
    """A single WebSocket event (connect, message, or disconnect)."""

    message_type: WebSocketMessageType
    event_type: WebSocketEventType
    connection_id: str
    message_id: str
    json_body: Any = None
    binary_body: bytes | None = None
    request_context: WebSocketRequestContext | None = None
    trace_context: dict[str, str] | None = None


@dataclass
class WebSocketSendOptions:
    """Options for sending a WebSocket message.

    Attributes:
        message_id: Identifies the message to the runtime, for the
            acknowledgement between nodes when the connection lives on another
            one, and in the loss event sent to the clients named in
            ``inform_clients_on_loss``. Generated when left unset, which is the
            right choice unless the caller needs to match a loss event back to
            what it sent. Not the id the client sees, since the message is sent
            to the socket exactly as given, so a client-visible id belongs in
            the payload.
        wait_for_ack: Wait for the client to acknowledge the message, rather
            than returning once it has been written to the socket, raising
            where the client never does. The message has to ask its client for
            an acknowledgement in the payload it carries, which the runtime
            does not compose, so setting this for one that asks nothing waits
            until the runtime declares the message lost. Under the Celerity
            runtime only.
        inform_clients_on_loss: Connections to notify if the message cannot be
            delivered. They receive a lost message event naming it, whether or
            not ``wait_for_ack`` was set. Under the Celerity runtime only.
        caller: The connection that caused this message to be sent, carried
            through to the loss event so an informed client can tell who was
            being replied to. Only meaningful alongside
            ``inform_clients_on_loss``. Under the Celerity runtime only.
    """

    message_id: str | None = None
    wait_for_ack: bool = False
    inform_clients_on_loss: list[str] | None = None
    caller: str | None = None


@dataclass
class OutboundMessage:
    """One message in a call to :meth:`WebSocketSender.send_messages`."""

    connection_id: str
    data: Any
    options: WebSocketSendOptions | None = None


@dataclass
class OutboundBinaryMessage:
    """One message in a call to ``send_binary_messages``.

    The frame's parts are named separately from the send options because both
    carry a message id and they are different things: ``message_id`` here is
    inside the frame and is what an acknowledgement names, while the one on
    :class:`WebSocketSendOptions` is the runtime's own handle for the send.
    """

    connection_id: str
    route: str
    message: bytes
    message_id: str | None = None
    require_ack: bool = False
    options: WebSocketSendOptions | None = None


@dataclass
class SendFailure:
    """One message in a batch that could not be delivered.

    Attributes:
        index: Where the message sat in the batch. The id is not used, since
            the runtime generates one where the caller did not supply it, so
            the caller may never have seen it.
        connection_id: The connection the message was for.
        error: What went wrong.
    """

    index: int
    connection_id: str
    error: str


class SendError(Exception):
    """Raised where any message in a batch failed.

    Failures are per message so a caller can retry exactly what failed.
    Resending a whole batch would redeliver the messages that did arrive, and
    whether the client can tell those apart depends on the message ID: a client
    SDK deduplicates by that where a message carries one, and cannot where it
    does not.
    """

    def __init__(self, failures: list[SendFailure]) -> None:
        self.failures = failures
        if len(failures) == 1:
            super().__init__(f"websocket send failed for 1 message: {failures[0].error}")
        else:
            super().__init__(f"websocket send failed for {len(failures)} messages")

    def failed(self, index: int) -> bool:
        """Whether the message at this position in the batch failed."""
        return any(failure.index == index for failure in self.failures)


class WebSocketSender(ABC):
    """Interface for sending messages to connected WebSocket clients.

    Under the Celerity runtime this reaches the connection wherever it is, on
    this node or another one in a cluster. Under a serverless adapter it is the
    provider's own push API, which supports fewer of the options above.
    """

    @abstractmethod
    async def send_message(
        self,
        connection_id: str,
        data: Any,
        options: WebSocketSendOptions | None = None,
    ) -> None: ...

    @abstractmethod
    async def send_messages(self, messages: list[OutboundMessage]) -> None:
        """Send several messages, returning once every outcome is known.

        The messages are sent alongside each other rather than one after
        another, which matters where they ask their clients to acknowledge
        them, since each of those is a round trip rather than a write.

        Raises:
            SendError: Naming exactly which messages failed, by their position
                in the batch.
        """
        ...


@runtime_checkable
class BinaryWebSocketSender(Protocol):
    """Sending binary, which only a transport that carries binary frames can do.

    Kept off :class:`WebSocketSender` on purpose. API Gateway WebSocket APIs
    carry text frames only and reject a client that sends a binary frame by
    disconnecting it, so this is not something every deploy target can do. A
    pair of methods on the portable interface would satisfy a type checker
    everywhere and work in one place; a separate protocol makes the capability
    something an application asks about.
    """

    async def send_binary(
        self,
        connection_id: str,
        route: str,
        message: bytes,
        message_id: str | None = None,
        require_ack: bool = False,
        options: WebSocketSendOptions | None = None,
    ) -> None:
        """Send bytes to a client, framed in the Celerity Binary Message Format."""
        ...

    async def send_binary_messages(self, messages: list[OutboundBinaryMessage]) -> None:
        """Send several binary messages, returning once every outcome is known."""
        ...


def supports_binary(sender: WebSocketSender) -> bool:
    """Whether this sender's transport carries binary frames.

    Asked of the sender rather than of the deploy target, and structurally
    rather than by class, so an application tests for the capability it needs
    instead of naming an implementation it happens to know has it::

        if supports_binary(sender):
            await sender.send_binary(connection_id, route="price.tick", message=payload)

    An application built for the Celerity runtime can ask once at startup rather
    than at every send.
    """
    return isinstance(sender, BinaryWebSocketSender)


WEBSOCKET_SENDER_TOKEN = "celerity:websocket-sender"
"""DI token for WebSocketSender injection."""
