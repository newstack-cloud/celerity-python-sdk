"""Binary sending, which is a capability of the runtime rather than of the SDK."""

from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from celerity.handlers.websocket_sender import RuntimeWebSocketSender
from celerity.types.websocket import (
    OutboundBinaryMessage,
    SendError,
    WebSocketSendOptions,
    supports_binary,
)


@pytest.fixture
def runtime_module(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Stand in for the runtime binding, which is an optional extra.

    The framing belongs to the runtime, which owns the format and tests the byte
    layout on its own side against the shared conformance vectors. What is left
    here is the handover: that the right parts reach it and that what comes back
    is sent as binary.
    """
    calls: list[dict[str, Any]] = []

    def encode_binary_message(
        route: str,
        message: bytes,
        message_id: str | None = None,
        require_ack: bool = False,
    ) -> str:
        calls.append(
            {
                "route": route,
                "message": message,
                "message_id": message_id,
                "require_ack": require_ack,
            }
        )
        return "ZnJhbWU="

    module = ModuleType("celerity_runtime_sdk")
    module.encode_binary_message = encode_binary_message  # type: ignore[attr-defined]
    module.WebSocketMessageType = SimpleNamespace(JSON="json", BINARY="binary")  # type: ignore[attr-defined]
    module.SendContext = SimpleNamespace  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "celerity_runtime_sdk", module)

    return SimpleNamespace(calls=calls)


def _sender() -> tuple[RuntimeWebSocketSender, AsyncMock]:
    registry = AsyncMock()
    return RuntimeWebSocketSender(registry), registry


class TestSendBinary:
    async def test_frames_through_the_runtime_and_sends_it_as_binary(
        self, runtime_module: SimpleNamespace
    ) -> None:
        sender, registry = _sender()

        await sender.send_binary(
            "conn-1",
            route="price.tick",
            message=b"\xde\xad",
            message_id="m-1",
            require_ack=True,
        )

        assert runtime_module.calls == [
            {
                "route": "price.tick",
                "message": b"\xde\xad",
                "message_id": "m-1",
                "require_ack": True,
            }
        ]
        args = registry.send_message.await_args.args
        assert args[2] == "binary"
        assert args[3] == "ZnJhbWU="

    # The runtime refuses a field it cannot represent rather than truncating it
    # into a frame that would be read as something other than what was meant.
    # That refusal is the caller's answer, not something to swallow.
    async def test_surfaces_a_frame_the_runtime_refuses(
        self, monkeypatch: pytest.MonkeyPatch, runtime_module: SimpleNamespace
    ) -> None:
        module = sys.modules["celerity_runtime_sdk"]

        def refuse(*_args: Any, **_kwargs: Any) -> str:
            raise ValueError("a route can not begin with the byte 0x4, which is reserved")

        monkeypatch.setattr(module, "encode_binary_message", refuse)
        sender, registry = _sender()

        with pytest.raises(ValueError, match="reserved"):
            await sender.send_binary("conn-1", route="\x04ck", message=b"")

        registry.send_message.assert_not_awaited()

    # The runtime's own handle for the send, distinct from the id inside the
    # frame that an acknowledgement names.
    async def test_carries_the_send_options_through(self, runtime_module: SimpleNamespace) -> None:
        sender, registry = _sender()

        await sender.send_binary(
            "conn-1",
            route="a",
            message=b"",
            options=WebSocketSendOptions(message_id="send-1", wait_for_ack=True),
        )

        args = registry.send_message.await_args.args
        assert args[1] == "send-1"
        assert args[4].wait_for_ack is True


class TestSendBinaryMessages:
    async def test_frames_and_sends_every_message_in_the_batch(
        self, runtime_module: SimpleNamespace
    ) -> None:
        sender, registry = _sender()

        await sender.send_binary_messages(
            [
                OutboundBinaryMessage(connection_id="conn-1", route="a", message=b"\x01"),
                OutboundBinaryMessage(connection_id="conn-2", route="b", message=b"\x02"),
            ]
        )

        assert [call["route"] for call in runtime_module.calls] == ["a", "b"]
        assert registry.send_message.await_count == 2

    # Unlike a send that fails on the way, a frame that cannot be composed is a
    # mistake in the calling code. Sending the messages before it would leave
    # the client a partial batch to make sense of while the caller fixes a bug.
    async def test_sends_nothing_when_any_message_cannot_be_framed(
        self, monkeypatch: pytest.MonkeyPatch, runtime_module: SimpleNamespace
    ) -> None:
        module = sys.modules["celerity_runtime_sdk"]

        def refuse(route: str, **_kwargs: Any) -> str:
            if route == "\x04ck":
                raise ValueError("a route can not begin with the byte 0x4, which is reserved")
            return "ZnJhbWU="

        monkeypatch.setattr(module, "encode_binary_message", refuse)
        sender, registry = _sender()

        with pytest.raises(ValueError, match="reserved"):
            await sender.send_binary_messages(
                [
                    OutboundBinaryMessage(connection_id="conn-1", route="a", message=b""),
                    OutboundBinaryMessage(connection_id="conn-2", route="\x04ck", message=b""),
                ]
            )

        registry.send_message.assert_not_awaited()

    # A send that fails is reported per message, because a client cannot
    # deduplicate: a caller has to be able to retry exactly what failed.
    async def test_names_which_messages_failed_by_position(
        self, runtime_module: SimpleNamespace
    ) -> None:
        sender, registry = _sender()
        registry.send_message.side_effect = [None, RuntimeError("connection gone"), None]

        with pytest.raises(SendError) as excinfo:
            await sender.send_binary_messages(
                [
                    OutboundBinaryMessage(connection_id="conn-1", route="a", message=b""),
                    OutboundBinaryMessage(connection_id="conn-2", route="b", message=b""),
                    OutboundBinaryMessage(connection_id="conn-3", route="c", message=b""),
                ]
            )

        failures = excinfo.value.failures
        assert [(f.index, f.connection_id) for f in failures] == [(1, "conn-2")]

    async def test_sends_nothing_for_an_empty_batch(self, runtime_module: SimpleNamespace) -> None:
        sender, registry = _sender()

        await sender.send_binary_messages([])

        registry.send_message.assert_not_awaited()


# Asked of the sender rather than of the deploy target, so an application tests
# for the capability it needs instead of naming an implementation it happens to
# know has it.
class TestSupportsBinary:
    def test_says_yes_to_the_runtime_sender(self) -> None:
        sender, _ = _sender()

        assert supports_binary(sender) is True

    # API Gateway WebSocket APIs carry text frames only, so an application
    # asking whether it can send binary is told no here and yes under the
    # runtime. This is the point of keeping binary off the portable interface:
    # the capability is discoverable rather than something that raises at the
    # send.
    def test_says_no_to_a_sender_whose_transport_carries_text_only(self) -> None:
        from celerity.serverless.aws.websocket_sender import ApiGatewayWebSocketSender

        assert supports_binary(ApiGatewayWebSocketSender("https://ws.example.com/prod")) is False

    # Both methods or neither. A sender carrying one of them is a half-built
    # implementation, and treating it as capable would fail at the call that
    # reaches for the missing one rather than at the check meant to catch it.
    def test_says_no_to_a_half_built_sender(self) -> None:
        class HalfBuilt:
            async def send_message(self, *_args: Any, **_kwargs: Any) -> None: ...
            async def send_messages(self, *_args: Any, **_kwargs: Any) -> None: ...
            async def send_binary(self, *_args: Any, **_kwargs: Any) -> None: ...

        assert supports_binary(HalfBuilt()) is False  # type: ignore[arg-type]
