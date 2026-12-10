"""Regressions for buffered deliveries and ambiguous writes on a lost transport."""

from unittest.mock import MagicMock

import amqp
import pytest

from is_wire.core import Channel, Message, StreamSubscription, Subscription
from is_wire.core.wire.conversion import InvalidMessageError, WireV1


@pytest.fixture
def channel(monkeypatch):
    connection = MagicMock()
    connection.channel.side_effect = lambda: MagicMock()
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", lambda **kwargs: connection)
    return Channel()


@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize("closing", [False, True])
def test_lost_connection_releases_buffered_deliveries(channel, streaming, closing):
    subscription = (
        StreamSubscription(channel, "cleanup") if streaming
        else Subscription(channel, auto_ack=False, prefetch=1)
    )
    original = subscription._channel
    delivery = amqp.Message(b"old-frame", channel=original)
    delivery.delivery_info = {"delivery_tag": 1, "consumer_tag": subscription.id}
    subscription._on_message(delivery)
    pending = subscription._stream_deliveries if streaming else subscription._deliveries
    assert pending

    if closing:
        channel.close()
    else:
        channel._collect_connection()

    assert not pending
    assert not channel._ready_subscriptions
    original.basic_ack.assert_not_called()
    original.basic_reject.assert_not_called()


@pytest.mark.parametrize("streaming", [False, True])
def test_ambiguous_publish_drops_transport_without_replaying(channel, streaming):
    original = channel._channel
    connection = channel.connection
    original.basic_publish.side_effect = ConnectionResetError()
    publish = channel.publish_stream if streaming else channel.publish

    with pytest.raises(ConnectionResetError):
        publish(Message(b"uncertain"), topic="Event")

    original.basic_publish.assert_called_once()
    connection.collect.assert_called_once()
    assert channel.connection is None
    with pytest.raises(ConnectionError, match="unavailable"):
        publish(Message(b"next"), topic="Event")
    connection.connect.assert_called_once()  # No implicit replay or reconnect.


@pytest.mark.parametrize("timestamp", [-1, float("nan"), float("inf"), 2**64])
def test_invalid_inbound_timestamp_is_an_invalid_envelope(timestamp):
    delivery = amqp.Message(b"payload", timestamp=timestamp)
    delivery.delivery_info = {}
    with pytest.raises(InvalidMessageError):
        WireV1.from_amqp_message(delivery)


@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize("stage", ["queue_declare", "queue_bind", "basic_qos", "basic_consume"])
def test_partial_subscription_creation_collects_transport(channel, streaming, stage):
    existing = Subscription(channel)
    connection = channel.connection
    target = MagicMock() if streaming else channel._channel
    getattr(target, stage).side_effect = TimeoutError("uncertain declaration")
    if streaming:
        connection.channel.return_value = target
        connection.channel.side_effect = None

    with pytest.raises(TimeoutError, match="uncertain declaration"):
        if streaming:
            StreamSubscription(channel, "failed-creation")
        else:
            Subscription(channel, auto_ack=False, prefetch=1)

    connection.collect.assert_called_once()
    assert channel.connection is None
    assert channel._channel is None
    assert channel.subscriptions == [existing]
    assert set(channel._subscriptions_by_id) == {existing.id}
    assert not channel._ready_subscriptions


@pytest.mark.parametrize("streaming", [False, True])
def test_subscriptions_on_closed_channel_fail_before_allocating(channel, streaming):
    connection = channel.connection
    channel.close()
    connection.channel.reset_mock()
    with pytest.raises(ConnectionError, match="closed or unavailable"):
        if streaming:
            StreamSubscription(channel, "closed")
        else:
            Subscription(channel)
    connection.channel.assert_not_called()
    assert not channel.subscriptions


def test_failure_opening_stream_channel_collects_transport(channel):
    connection = channel.connection
    connection.channel.side_effect = ConnectionResetError("opening stream channel")
    with pytest.raises(ConnectionResetError, match="opening stream channel"):
        StreamSubscription(channel, "opening")
    connection.collect.assert_called_once()
    assert channel.connection is None
    assert not channel.subscriptions
