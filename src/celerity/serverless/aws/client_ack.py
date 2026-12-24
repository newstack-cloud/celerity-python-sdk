"""Client requested acknowledgements, in the JSON form a constrained transport
leaves as the only one.

API Gateway WebSocket APIs carry text frames only — a client sending a binary
frame is rejected and disconnected with close code 1003 — so the capabilities
signal ``[0x1 0x5 0x0 0x0]`` physically cannot reach a client here. Its absence
is what tells the client it is in a constrained environment, where the protocol
specifies acknowledgements as JSON text rather than binary control frames.

See the WebSocket Runtime Protocol, Server Capabilities and Acknowledgements:
https://celerityframework.io/docs/framework/runtime/websocket-runtime-protocol
"""

from __future__ import annotations

import json
from typing import Any


def client_ack_request(json_body: Any) -> str | None:
    """The id of the message the client asked to have acknowledged, if it asked.

    Mirrors the runtime's own reading of an inbound message, deliberately down
    to which shapes it turns down: an opt-in without an id is ignored rather
    than answered, because an acknowledgement names the message it is for and
    there is nothing here to name.

    The opt-in is the boolean ``True``, not anything truthy. A client sending a
    string has not opted in, and answering it would be inventing a protocol the
    client is not speaking.
    """
    if not isinstance(json_body, dict):
        return None

    if json_body.get("ack") is not True:
        return None

    message_id = json_body.get("messageId")
    if not isinstance(message_id, str) or not message_id:
        return None

    return message_id


def compose_client_ack(message_id: str, epoch_seconds: int) -> str:
    """The acknowledgement to send back, as a JSON text message.

    The ``event`` key is the protocol's own rather than the API's configured
    route key, and holds the reserved value ``ack``. An acknowledgement is a
    control message the client recognises, not one the server routes, so it does
    not follow the application's routing configuration — this matches what the
    runtime sends, so a client reads the same thing whichever way the
    application was deployed.

    The timestamp is whole epoch seconds as a string, again as the runtime sends
    it.
    """
    return json.dumps(
        {
            "event": "ack",
            "data": {"messageId": message_id, "timestamp": str(epoch_seconds)},
        }
    )
