"""The runtime WebSocket sender."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from unittest.mock import AsyncMock

import pytest

from celerity.handlers.websocket_sender import RuntimeWebSocketSender
from celerity.types.websocket import (
    OutboundMessage,
    SendError,
    WebSocketSendOptions,
)


def _sender() -> tuple[RuntimeWebSocketSender, AsyncMock]:
    registry = AsyncMock()
    return RuntimeWebSocketSender(registry), registry


def _call(registry: AsyncMock) -> tuple[Any, ...]:
    registry.send_message.assert_awaited_once()
    return registry.send_message.await_args.args


class TestRuntimeWebSocketSender:
    async def test_encodes_data_as_json(self) -> None:
        sender, registry = _sender()

        await sender.send_message("conn-1", {"hello": "world"})

        connection_id, message_id, _, message, ctx = _call(registry)
        assert connection_id == "conn-1"
        assert message_id
        assert json.loads(message) == {"hello": "world"}
        # Asking for nothing returns once the message reaches the socket, so
        # there is nothing for the runtime to carry.
        assert ctx is None

    async def test_sends_a_string_as_it_is(self) -> None:
        sender, registry = _sender()

        await sender.send_message("conn-1", "already text")

        assert _call(registry)[3] == "already text"

    async def test_uses_the_message_id_it_was_given(self) -> None:
        sender, registry = _sender()

        await sender.send_message("conn-1", "hi", WebSocketSendOptions(message_id="msg-42"))

        assert _call(registry)[1] == "msg-42"

    # Binary is not something the portable interface can be asked for: it needs
    # a transport that carries binary frames, and a managed WebSocket gateway
    # does not have one. ``send_binary`` on this sender is where it lives.
    async def test_sends_every_portable_message_as_text(self) -> None:
        sender, registry = _sender()

        await sender.send_message("conn-1", {"hello": "world"})

        assert _call(registry)[3] == '{"hello": "world"}'

    # Everything the runtime does for an acknowledgement, waiting for the
    # client, sending again while attempts remain and declaring the message
    # lost, happens only if the request reaches it.
    async def test_carries_a_requested_acknowledgement(self) -> None:
        sender, registry = _sender()

        await sender.send_message("conn-1", "hi", WebSocketSendOptions(wait_for_ack=True))

        ctx = _call(registry)[4]
        assert ctx is not None
        assert ctx.wait_for_ack is True
        assert ctx.inform_clients == []

    async def test_carries_the_clients_to_inform_and_the_caller(self) -> None:
        sender, registry = _sender()

        await sender.send_message(
            "conn-1",
            "hi",
            WebSocketSendOptions(inform_clients_on_loss=["conn-2"], caller="conn-3"),
        )

        ctx = _call(registry)[4]
        assert ctx is not None
        assert ctx.wait_for_ack is False
        assert ctx.inform_clients == ["conn-2"]
        assert ctx.caller == "conn-3"


class TestSendMessages:
    async def test_sends_every_message_and_returns_once_they_are_done(self) -> None:
        sender, registry = _sender()

        await sender.send_messages(
            [
                OutboundMessage("conn-1", "a"),
                OutboundMessage("conn-2", "b", WebSocketSendOptions(wait_for_ack=True)),
            ]
        )

        assert registry.send_message.await_count == 2
        assert registry.send_message.await_args_list[1].args[4].wait_for_ack is True

    # A client cannot deduplicate, so a caller has to be able to retry exactly
    # what failed rather than the whole batch.
    async def test_names_which_messages_failed_by_their_place_in_the_batch(self) -> None:
        sender, registry = _sender()
        registry.send_message.side_effect = [None, RuntimeError("gone"), None]

        with pytest.raises(SendError) as raised:
            await sender.send_messages(
                [
                    OutboundMessage("conn-1", "a"),
                    OutboundMessage("conn-2", "b"),
                    OutboundMessage("conn-3", "c"),
                ]
            )

        assert [(f.index, f.connection_id, f.error) for f in raised.value.failures] == [
            (1, "conn-2", "gone")
        ]
        assert raised.value.failed(1)
        assert not raised.value.failed(0)

    # One message waiting on its client is exactly when a batch should not be
    # sent one after another.
    async def test_does_not_hold_a_message_back_while_an_earlier_one_waits(self) -> None:
        sender, registry = _sender()
        started: list[str] = []
        release = asyncio.Event()

        async def send(connection_id: str, *_args: Any, **_kwargs: Any) -> None:
            started.append(connection_id)
            if connection_id == "conn-slow":
                await release.wait()

        registry.send_message.side_effect = send

        sending = asyncio.create_task(
            sender.send_messages(
                [
                    OutboundMessage("conn-slow", "a", WebSocketSendOptions(wait_for_ack=True)),
                    OutboundMessage("conn-fast", "b"),
                ]
            )
        )

        async with asyncio.timeout(5):
            while "conn-fast" not in started:
                await asyncio.sleep(0)

        release.set()
        await sending
