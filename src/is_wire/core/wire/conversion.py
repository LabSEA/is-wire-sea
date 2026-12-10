from math import isfinite

from google.protobuf import json_format

from ..message import Message
from . import wire_pb2
from .content_type import content_type_from_wire, content_type_to_wire
from .status import Status, StatusCode


def _message_to_json(message):
    try:
        return json_format.MessageToJson(
            message,
            indent=0,
            always_print_fields_with_no_presence=True,
        )
    except TypeError:  # Compatibilidade com Protobuf 3 durante a migração do broker.
        return json_format.MessageToJson(
            message,
            indent=0,
            including_default_value_fields=True,
        )


class InvalidMessageError(ValueError):
    """An AMQP envelope cannot be decoded as an IS wire message."""


class WireV1:

    @staticmethod
    def from_amqp_message(amqp_message, acknowledgeable=False):
        try:
            return WireV1._decode_amqp_message(amqp_message, acknowledgeable)
        except (
            ValueError, TypeError, LookupError, OverflowError, json_format.ParseError,
        ) as error:
            raise InvalidMessageError("Invalid IS wire AMQP envelope") from error

    @staticmethod
    def _decode_amqp_message(amqp_message, acknowledgeable):
        message = Message()
        properties = amqp_message.properties

        if not isinstance(amqp_message.body, (bytes, str)):
            raise TypeError("AMQP body must contain bytes or text")
        if not isinstance(amqp_message.body, bytes):
            # auto_decode=False is used internally. Recover an externally decoded
            # body using its declared encoding; legacy binary facades used latin1.
            encoding = properties.get("content_encoding") or (
                "utf-8" if properties.get("content_type") == "application/json" else "latin1"
            )
            message.body = amqp_message.body.encode(encoding)
        else:
            message.body = amqp_message.body

        delivery_info = amqp_message.delivery_info
        if delivery_info.get("routing_key") is not None:
            message.topic = delivery_info["routing_key"]
        if delivery_info.get("consumer_tag") is not None:
            message.subscription_id = delivery_info["consumer_tag"]

        if properties.get("content_type"):
            try:
                message.content_type = content_type_from_wire(properties["content_type"])
            except RuntimeError as error:
                raise ValueError("Unsupported AMQP content type") from error

        if properties.get("correlation_id"):
            message.correlation_id = int(properties["correlation_id"], 16)
            _validate_correlation_id(message.correlation_id)

        if properties.get("reply_to"):
            message.reply_to = properties["reply_to"]

        if properties.get("expiration") is not None:
            message.timeout = int(properties["expiration"]) / 1000.0

        if properties.get("timestamp") is not None:
            timestamp = properties["timestamp"]
            if not isfinite(timestamp) or not 0 <= timestamp < 2**64:
                raise ValueError("timestamp must fit the AMQP uint64 millisecond range")
            message.created_at = timestamp / 1000.0

        if properties.get("application_headers") is not None:
            headers = dict(properties["application_headers"])
            if "rpc-status" in headers:
                encoded_status = headers.pop("rpc-status")
                if not isinstance(encoded_status, (str, bytes)):
                    raise TypeError("rpc-status must contain JSON text")
                status = json_format.Parse(
                    encoded_status,
                    wire_pb2.Status())
                message.status = Status(
                    code=StatusCode(status.code),
                    why=status.why,
                )
            message.metadata = headers

        message._set_delivery(
            amqp_message.channel,
            delivery_info.get("delivery_tag"),
            acknowledgeable,
        )

        return message

    @staticmethod
    def to_amqp_properties(message, *, expiration=None, delivery_mode=None):
        properties = {}
        if not isfinite(message.created_at) or not 0 <= message.created_at * 1000 < 2**64:
            raise ValueError("created_at must fit the AMQP uint64 millisecond timestamp")
        properties["timestamp"] = int(message.created_at * 1000)

        if message.has_content_type():
            properties["content_type"] = content_type_to_wire(
                message.content_type)

        if message.has_correlation_id():
            _validate_correlation_id(message.correlation_id)
            properties["correlation_id"] = f"{message.correlation_id:X}"

        if message.has_reply_to():
            properties["reply_to"] = message.reply_to

        if message.has_timeout():
            properties["expiration"] = str(int(message.timeout * 1000))

        if expiration is not None:
            properties["expiration"] = str(int(expiration * 1000))

        if delivery_mode is not None:
            properties["delivery_mode"] = delivery_mode

        properties["application_headers"] = dict(message.metadata)

        if message.has_status():
            status = wire_pb2.Status(
                code=message.status.code.value,
                why=message.status.why,
            )
            properties["application_headers"][
                "rpc-status"] = _message_to_json(status)

        return properties


def _validate_correlation_id(value):
    if not 0 <= value < 2**64:
        raise ValueError("correlation_id must fit the wire uint64 range")
