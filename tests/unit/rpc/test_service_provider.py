import os

import pytest
from google.protobuf.struct_pb2 import Struct
from google.protobuf.wrappers_pb2 import Int64Value

from is_wire.core import Channel, Message, Status, StatusCode, Subscription
from is_wire.rpc import LogInterceptor, ServiceProvider

URI = os.getenv('WIRE_RABBITMQ_URI', 'amqp://guest:guest@localhost:5672')
EXCHANGE = os.getenv('WIRE_DEFAULT_EXCHANGE', 'is')


def my_service(request, context):
    value = int(request.fields["value"].number_value)
    if value == 666:
        return Status(StatusCode.FAILED_PRECONDITION, "Cant be zero")
    if value == 10:
        raise RuntimeError("Unexpected error")
    reply = Int64Value(value=value)
    return reply


@pytest.mark.integration
def test_rpc():
    channel = Channel(uri=URI, exchange=EXCHANGE)
    service = ServiceProvider(channel)
    service.add_interceptor(LogInterceptor())
    service.delegate("MyService", my_service, Struct, Int64Value)

    subscription = Subscription(channel)

    def request_serve_consume(number):
        struct = Struct()
        struct.fields["value"].number_value = number
        message = Message(struct)
        message.reply_to = subscription
        message.pack(struct)
        channel.publish(topic="MyService", message=message)

        request = channel.consume(timeout=1.0)
        assert request.acknowledgeable is True
        assert request.body == message.body
        service.serve(request)
        assert request.acknowledgeable is False
        assert request.unpack(Struct) == struct

        return channel.consume(timeout=1.0)

    reply = request_serve_consume(90.0)
    int64 = reply.unpack(Int64Value)
    assert int64.value == 90
    assert reply.status.ok() is True

    reply = request_serve_consume(666.0)
    assert reply.status.ok() is False
    assert reply.status.code == StatusCode.FAILED_PRECONDITION

    reply = request_serve_consume(10.0)
    assert reply.status.ok() is False
    assert reply.status.code == StatusCode.INTERNAL_ERROR

    malformed = Message(content=b"not-a-protobuf", reply_to=subscription)
    channel.publish(malformed, topic="MyService")
    request = channel.consume(timeout=1.0)
    service.serve(request)
    reply = channel.consume(timeout=1.0)
    assert reply.status.code == StatusCode.FAILED_PRECONDITION

    channel.close()


@pytest.mark.integration
def test_serve():
    channel = Channel(uri=URI, exchange=EXCHANGE)
    service = ServiceProvider(channel)
    topic = "MyService"
    service.delegate(topic, my_service, Struct, Int64Value)

    subscription = Subscription(channel)

    sent = Message(content="body".encode('latin'))
    channel.publish(sent, topic=subscription.name)

    recv = channel.consume(timeout=1.0)
    assert recv.subscription_id == subscription.id

    # Tentar atender uma mensagem de outra assinatura deve falhar
    assert service.should_serve(recv) is False
    with pytest.raises(RuntimeError):
        service.serve(recv)

    sent.topic = topic
    channel.publish(message=sent)
    recv = channel.consume(timeout=1.0)

    assert service.should_serve(recv) is True
    service.serve(recv)

    channel.close()


@pytest.mark.integration
def test_delegate():
    channel = Channel(uri=URI, exchange=EXCHANGE)
    service = ServiceProvider(channel)
    service.delegate("MyService", my_service, Struct, Int64Value)
    with pytest.raises(RuntimeError):
        service.delegate("MyService", my_service, Struct, Int64Value)
    channel.close()
