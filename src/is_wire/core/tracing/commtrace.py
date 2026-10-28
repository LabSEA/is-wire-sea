"""Optional UDP communication reports compatible with the IS commtrace collector."""

from __future__ import annotations

import json
import logging
import math
import socket
from string import hexdigits
from threading import Lock
from typing import TYPE_CHECKING

from ..utils import now
from .propagation import TextFormatPropagator

if TYPE_CHECKING:
    from ..message import Message


class CommTraceClient:
    """Send best-effort communication timestamps alongside existing B3 traces.

    One report is one JSON UDP datagram. Timestamps are Unix microseconds
    encoded as strings. Message bodies are never included, and reports are never retried.
    The socket is opened lazily and reused; close the client when finished.
    """

    def __init__(
        self, host: str, port: int, *, span_name: str = "frame", timeout: float = 0.0,
    ) -> None:
        if not isinstance(host, str) or not host.strip():
            raise ValueError("commtrace host must be a non-empty string")
        if isinstance(port, bool) or not isinstance(port, int) or not 0 < port <= 65535:
            raise ValueError("commtrace port must be an integer between 1 and 65535")
        _validate_span_name(span_name)
        if (
            isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout) or timeout < 0
        ):
            raise ValueError("commtrace timeout must be finite and non-negative")
        self.host = host.strip()
        self.port = port
        self.span_name = span_name
        self.timeout = timeout
        self._socket = None
        self._address = None
        self._closed = False
        self._failed = False
        self._lock = Lock()

    def send(
        self, message: Message, received_at: float | None = None, *, span_name: str | None = None,
    ) -> bool:
        """Return whether a complete datagram was accepted by the local socket.

        Missing/invalid B3 context, a closed client, and UDP/DNS failures return
        False. Argument errors raise TypeError/ValueError. This does not confirm
        receipt by the collector. Both sampled and unsampled contexts keep
        their original B3 sampling decision.
        """
        from ..message import Message

        if not isinstance(message, Message):
            raise TypeError("message must be an is_wire Message")
        if received_at is None:
            received_at = now()
        name = self.span_name if span_name is None else span_name
        _validate_span_name(name)
        with self._lock:
            if self._closed:
                return False
            context = message.extract_tracing()
            if context is None:
                return False
            propagator = TextFormatPropagator
            parent_id = str(message.metadata.get(propagator.parent_span_id_key, "")).lower()
            if len(parent_id) != 16 or any(c not in hexdigits for c in parent_id):
                parent_id = "0" * 16
            report = {
                "timestamp_send": _timestamp_us(message.created_at, "message.created_at"),
                "timestamp_rcvd": _timestamp_us(received_at, "received_at"),
                propagator.flags_key: (
                    "1" if str(message.metadata.get(propagator.flags_key, "0")) == "1" else "0"
                ),
                propagator.parent_span_id_key: parent_id,
                propagator.sampled_key: "1" if context.sampled else "0",
                propagator.span_id_key: context.span_id,
                propagator.trace_id_key: context.trace_id,
                "spanname": name,
            }
            payload = json.dumps(report, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            try:
                if self._socket is None:
                    self._open_socket()
                sent = self._socket.sendto(payload, self._address)
                if sent != len(payload):
                    raise OSError("Incomplete commtrace UDP datagram")
            except OSError as error:
                # Log once per failure episode, without trace IDs or payloads.
                if not self._failed:
                    logging.getLogger(__name__).warning(
                        "Commtrace UDP report failed (%s)", type(error).__name__
                    )
                self._failed = True
                return False
            self._failed = False
            return True

    def _open_socket(self):
        addresses = socket.getaddrinfo(
            self.host, self.port, type=socket.SOCK_DGRAM, proto=socket.IPPROTO_UDP,
        )
        if not addresses:
            raise OSError("No commtrace UDP destination found")
        family, kind, protocol, _, address = addresses[0]
        udp_socket = socket.socket(family, kind, protocol)
        try:
            udp_socket.settimeout(self.timeout)
        except BaseException:
            udp_socket.close()
            raise
        self._socket = udp_socket
        self._address = address

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            udp_socket, self._socket = self._socket, None
            if udp_socket is not None:
                udp_socket.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
        return False


def _validate_span_name(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("commtrace span_name must be a non-empty string")


def _timestamp_us(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a Unix timestamp in seconds")
    if not math.isfinite(value) or value < 0 or not math.isfinite(value * 1_000_000):
        raise ValueError(f"{name} must be finite, non-negative and convertible to microseconds")
    return str(int(value * 1_000_000))
