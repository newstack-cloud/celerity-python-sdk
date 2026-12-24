"""Client requested acknowledgements on API Gateway, which carries text only."""

from __future__ import annotations

import json
from typing import Any

import pytest

from celerity.serverless.aws.client_ack import client_ack_request, compose_client_ack


# Read against the runtime's own ``ack_request``, so a client sees the same
# answer to the same message whichever way the application was deployed.
class TestClientAckRequest:
    def test_reads_the_id_out_of_a_message_that_asked(self) -> None:
        assert client_ack_request({"event": "orders", "ack": True, "messageId": "m-1"}) == "m-1"

    # "If a message ID is not present, the flag to opt in to acknowledgements
    # will be ignored." An acknowledgement names the message it is for, and a
    # message with no id gives it nothing to name.
    @pytest.mark.parametrize(
        "body",
        [
            {"event": "orders", "ack": True},
            {"event": "orders", "ack": True, "messageId": ""},
        ],
    )
    def test_ignores_an_opt_in_with_no_id(self, body: dict[str, Any]) -> None:
        assert client_ack_request(body) is None

    def test_ignores_a_message_carrying_an_id_but_asking_for_nothing(self) -> None:
        assert client_ack_request({"event": "orders", "messageId": "m-1"}) is None

    # The opt-in is the boolean True, not anything truthy. A client sending a
    # string here has not opted in, and answering it would be inventing a
    # protocol the client is not speaking. Note that in Python 1 == True, so
    # this is an identity check rather than an equality one.
    @pytest.mark.parametrize("ack", ["true", 1, {}, None])
    def test_ignores_an_ack_flag_that_is_not_the_boolean(self, ack: Any) -> None:
        assert client_ack_request({"event": "orders", "ack": ack, "messageId": "m-1"}) is None

    # $connect and $disconnect carry no body, and a text frame that is not JSON
    # reaches the mapper as a bare string.
    @pytest.mark.parametrize("body", [None, "not json", [1, 2], 5])
    def test_ignores_a_body_that_is_not_an_object(self, body: Any) -> None:
        assert client_ack_request(body) is None


class TestComposeClientAck:
    # The shape the protocol specifies for a constrained environment. The
    # ``event`` key is the protocol's own, not the API's configured route key:
    # this is a control message the client recognises rather than one the server
    # routes, and it is what the runtime sends.
    def test_composes_the_acknowledgement_the_protocol_specifies(self) -> None:
        assert json.loads(compose_client_ack("m-1", 1_772_150_400)) == {
            "event": "ack",
            "data": {"messageId": "m-1", "timestamp": "1772150400"},
        }

    # Whole epoch seconds as a string, matching the runtime's
    # ``get_epoch_seconds().to_string()``. A client parsing one and not the
    # other would be reading a different field.
    def test_sends_the_timestamp_as_a_string_of_whole_seconds(self) -> None:
        data = json.loads(compose_client_ack("m-1", 1_772_150_400))["data"]

        assert data["timestamp"] == "1772150400"
        assert isinstance(data["timestamp"], str)
