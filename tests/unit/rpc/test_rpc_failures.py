from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from google.protobuf.struct_pb2 import Struct

from is_wire.core import Channel, Message, StatusCode
from is_wire.rpc import ServiceProvider


@pytest.fixture
def provider():
    return ServiceProvider(Channel.__new__(Channel))


def request():
    message = Message({"value": 1}, reply_to="reply")
    message.subscription_id = "consumer"
    return message


def test_reply_publish_failure_leaves_request_unacked(provider):
    message = request()
    message.ack = MagicMock()
    provider._services["consumer"] = provider.wrap(lambda arg, context: arg, Struct, Struct)
    provider._channel = MagicMock()
    provider._channel.publish.side_effect = ConnectionResetError()
    with pytest.raises(ConnectionResetError):
        provider.serve(message)
    message.ack.assert_not_called()


def test_publish_precedes_ack_and_duplicate_delivery_invokes_handler_again(provider):
    calls = []
    handler = MagicMock(side_effect=lambda arg, context: arg)
    provider._services["consumer"] = provider.wrap(handler, Struct, Struct)
    provider._channel = MagicMock()
    provider._channel.publish.side_effect = lambda reply: calls.append("publish")
    for _ in range(2):
        message = request()
        message.ack = lambda: calls.append("ack")
        provider.serve(message)
    assert calls == ["publish", "ack", "publish", "ack"]
    assert handler.call_count == 2


def test_handler_crash_and_malformed_json_have_distinct_statuses(provider):
    def crash(arg, context):
        raise RuntimeError("handler failure")
    wrapped = provider.wrap(crash, Struct, Struct)
    reply, expired = wrapped(request())
    assert reply.status.code == StatusCode.INTERNAL_ERROR
    assert not expired
    malformed = request()
    malformed.body = b"{broken json"
    reply, expired = wrapped(malformed)
    assert reply.status.code == StatusCode.FAILED_PRECONDITION
    assert not expired


def test_deadline_expiring_in_handler_suppresses_reply_but_acks(provider, monkeypatch):
    message = request()
    message.timeout = 1
    message.created_at = 100
    clock = [100.5]
    monkeypatch.setattr("is_wire.core.message.now", lambda: clock[0])
    def handler(arg, context):
        clock[0] = 102
        return arg
    provider._services["consumer"] = provider.wrap(handler, Struct, Struct)
    provider._channel = MagicMock()
    message.ack = MagicMock()
    provider.serve(message)
    provider._channel.publish.assert_not_called()
    message.ack.assert_called_once()


def test_interceptor_validation_is_atomic_and_supports_duck_types(provider):
    with pytest.raises(TypeError):
        provider.add_interceptor(SimpleNamespace(before_call=lambda context: None))
    assert provider._interceptors_before == []
    assert provider._interceptors_after == []
    provider.add_interceptor(SimpleNamespace(before_call=lambda context: None,
                                            after_call=lambda context: None))
    assert len(provider._interceptors_before) == len(provider._interceptors_after) == 1


def test_invalid_service_contract_does_not_allocate_a_subscription(provider):
    with pytest.raises(TypeError):
        provider.delegate("Service", lambda arg, context: arg, str, Struct)
    with pytest.raises(TypeError):
        provider.delegate("Service", None, Struct, Struct)
    assert provider._subscriptions == []


def test_deadline_expiring_in_after_interceptor_suppresses_reply(provider, monkeypatch):
    message = request()
    message.created_at = 100
    message.timeout = 1
    clock = [100.5]
    monkeypatch.setattr("is_wire.core.message.now", lambda: clock[0])
    provider.add_interceptor(SimpleNamespace(
        before_call=lambda context: None,
        after_call=lambda context: clock.__setitem__(0, 102),
    ))
    provider._services["consumer"] = provider.wrap(lambda arg, context: arg, Struct, Struct)
    provider._channel = MagicMock()
    message.ack = MagicMock()

    provider.serve(message)

    provider._channel.publish.assert_not_called()
    message.ack.assert_called_once()
