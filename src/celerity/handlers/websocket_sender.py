"""The WebSocket sender for applications running on the Celerity runtime."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import TYPE_CHECKING, Any

from celerity.types.websocket import (
    OutboundBinaryMessage,
    OutboundMessage,
    SendError,
    SendFailure,
    WebSocketMessageType,
    WebSocketSender,
    WebSocketSendOptions,
)

if TYPE_CHECKING:  # pragma: no cover
    from celerity_runtime_sdk import SendContext, WebSocketRegistry

logger = logging.getLogger("celerity.handlers.websocket")


class RuntimeWebSocketSender(WebSocketSender):
    """Sends through the runtime's connection registry.

    The registry reaches a connection wherever it is, on this node or another
    one in a WebSocket API cluster, so an application does not need to know
    which node holds it.
    """

    def __init__(self, registry: WebSocketRegistry) -> None:
        self._registry = registry

    async def send_message(
        self,
        connection_id: str,
        data: Any,
        options: WebSocketSendOptions | None = None,
    ) -> None:
        """Send a message to a connected WebSocket client.

        Args:
            connection_id: The connection to send to.
            data: The message. Encoded as JSON unless it is already a string,
                or bytes for a binary message.
            options: See :class:`WebSocketSendOptions`. Where it asks for an
                acknowledgement, this does not return until the client answers
                and raises where it never does.
        """
        message_id = (options.message_id if options else None) or str(uuid.uuid4())

        await self._registry.send_message(
            connection_id,
            message_id,
            _core_message_type(WebSocketMessageType.JSON),
            data if isinstance(data, str) else json.dumps(data),
            _send_context(options),
        )
        logger.debug("sent message %s to connection %s", message_id, connection_id)

    async def send_messages(self, messages: list[OutboundMessage]) -> None:
        """Send several messages, returning once every outcome is known.

        See :meth:`WebSocketSender.send_messages`.
        """
        # Sent alongside each other rather than one after another. Each
        # crossing into the runtime is cheap, but a message asking its client
        # to acknowledge it is not answered until that client does, and there
        # is no reason for the rest of the batch to wait on that.
        outcomes = await asyncio.gather(
            *(
                self.send_message(message.connection_id, message.data, message.options)
                for message in messages
            ),
            return_exceptions=True,
        )

        failures = [
            SendFailure(
                index=index, connection_id=messages[index].connection_id, error=str(outcome)
            )
            for index, outcome in enumerate(outcomes)
            if isinstance(outcome, BaseException)
        ]
        if failures:
            raise SendError(failures)

    async def send_binary(
        self,
        connection_id: str,
        route: str,
        message: bytes,
        message_id: str | None = None,
        require_ack: bool = False,
        options: WebSocketSendOptions | None = None,
    ) -> None:
        """Send bytes to a client, framed in the Celerity Binary Message Format.

        Deliberately not on :class:`WebSocketSender`. Binary frames are a
        capability of the transport, not of the SDK: a managed WebSocket
        gateway carries text frames only, and rejects a client that sends a
        binary frame outright. An application reaching for this is reaching for
        the Celerity runtime, and having to name the runtime sender to do so is
        the point — the alternative is an option on the portable interface that
        type-checks everywhere and works in one place.

        The framing is the runtime's own. A client reads every binary frame
        that is not a reserved one as a framed message, so unframed bytes are
        read as a route length and a route, leaving the application a payload
        short by its own invented header under a route nothing serves.

        Args:
            connection_id: The connection to send to.
            route: The route the message is delivered by. Required, at most 255
                bytes, and it may not begin with a reserved byte.
            message: The payload, carried without being read.
            message_id: The id an acknowledgement names, what deduplication
                keys on and what a loss notification refers to. Required where
                ``require_ack`` is set. At most 255 bytes.
            require_ack: Whether the client is being asked to acknowledge this
                message, which only means anything alongside an id.
            options: See :class:`WebSocketSendOptions`. Its ``message_id`` is
                the runtime's own handle for the send, a different thing from
                the id inside the frame; where both matter, set both.

        Raises:
            ValueError: Where any field cannot be represented in the format.
        """
        # The framing is the runtime's, not reimplemented here. Ignored for
        # type checking until the runtime SDK release that exports it lands;
        # its .pyi already declares it.
        framed = _encode_frame(route, message, message_id, require_ack)
        await self._send_framed(connection_id, framed, options)

    async def send_binary_messages(self, messages: list[OutboundBinaryMessage]) -> None:
        """Send several binary messages, returning once every outcome is known.

        The batch is framed in full before any of it goes out, and a message
        whose parts cannot be represented raises without anything being sent.
        That is deliberately unlike :meth:`send_messages`, where each message
        stands alone: a frame that cannot be composed is a mistake in the
        calling code rather than something that went wrong on the way, and
        sending the messages before it would leave the client a partial batch to
        make sense of while the caller fixes a bug.

        Once framed, the sends proceed alongside each other and a failure is
        reported per message, as :meth:`send_messages` reports it.

        Raises:
            ValueError: Where any message's parts cannot be represented in the
                format. Nothing is sent.
            SendError: Naming exactly which messages failed, by their position
                in the batch.
        """
        framed = [_encode_frame(m.route, m.message, m.message_id, m.require_ack) for m in messages]

        outcomes = await asyncio.gather(
            *(
                self._send_framed(message.connection_id, frame, message.options)
                for message, frame in zip(messages, framed, strict=True)
            ),
            return_exceptions=True,
        )

        failures = [
            SendFailure(
                index=index, connection_id=messages[index].connection_id, error=str(outcome)
            )
            for index, outcome in enumerate(outcomes)
            if isinstance(outcome, BaseException)
        ]
        if failures:
            raise SendError(failures)

    async def _send_framed(
        self,
        connection_id: str,
        framed: str,
        options: WebSocketSendOptions | None,
    ) -> None:
        send_id = (options.message_id if options else None) or str(uuid.uuid4())

        await self._registry.send_message(
            connection_id,
            send_id,
            _core_message_type(WebSocketMessageType.BINARY),
            framed,
            _send_context(options),
        )
        logger.debug("sent binary message %s to connection %s", send_id, connection_id)


def _encode_frame(
    route: str,
    message: bytes,
    message_id: str | None,
    require_ack: bool,
) -> str:
    """The frame, composed by the runtime rather than reimplemented here.

    Ignored for type checking because the published runtime SDK does not export
    this yet: PyPI's latest is 0.2.2, from 2026-06-05, and the binding landed
    after it. The .pyi in the runtime repo already declares it, so drop the
    ignore once a release carrying it ships. Until then ``send_binary`` raises
    at the import below rather than working, which is the honest failure — the
    alternative would be reimplementing the format here and letting it drift.
    """
    from celerity_runtime_sdk import (  # type: ignore[attr-defined]
        encode_binary_message,
    )

    framed: str = encode_binary_message(
        route=route,
        message=message,
        message_id=message_id,
        require_ack=require_ack,
    )
    return framed


def _send_context(options: WebSocketSendOptions | None) -> SendContext | None:
    """What the runtime needs beyond the message, where the caller asked for
    anything at all.

    None where it asked for none of it, which is the common case and the one
    that returns once the message has been written to the socket.
    """
    inform_clients = (options.inform_clients_on_loss if options else None) or []
    wait_for_ack = bool(options.wait_for_ack) if options else False
    if not wait_for_ack and not inform_clients:
        return None

    from celerity_runtime_sdk import SendContext

    return SendContext(
        caller=options.caller if options else None,
        wait_for_ack=wait_for_ack,
        inform_clients=inform_clients,
    )


def _core_message_type(message_type: WebSocketMessageType) -> Any:
    from celerity_runtime_sdk import WebSocketMessageType as CoreWebSocketMessageType

    if message_type is WebSocketMessageType.BINARY:
        return CoreWebSocketMessageType.BINARY
    return CoreWebSocketMessageType.JSON
