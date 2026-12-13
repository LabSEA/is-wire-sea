"""Read one synchronized batch using the library's public API."""

import argparse
import json
import os

from is_wire.core import Channel, SyncedSubscription


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topics", nargs="+", help="tópicos exatos")
    parser.add_argument(
        "--uri", default=os.getenv("WIRE_RABBITMQ_URI", "amqp://guest:guest@localhost:5672")
    )
    parser.add_argument(
        "--window-ms", type=float, default=70, help="janela de coleta (padrão: 70)"
    )
    parser.add_argument("--max-skew-ms", type=float, help="diferença máxima entre timestamps")
    parser.add_argument("--max-age-ms", type=float, help="idade máxima na saída do lote")
    parser.add_argument(
        "--low-latency", action="store_true", help="devolve o primeiro lote completo"
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--message-timestamp",
        dest="envelope_timestamp",
        action="store_false",
        help="usa o timestamp do payload (padrão)",
    )
    source.add_argument("--envelope-timestamp", action="store_true", help="usa Message.created_at")
    source.add_argument(
        "--require-camera-timestamp",
        action="store_true",
        help="exige timestamp de captura da câmera no payload",
    )
    parser.set_defaults(envelope_timestamp=False)
    args = parser.parse_args()

    def envelope_timestamp(message):
        return round(message.created_at * 1000) * 1_000_000

    timestamp_ns = envelope_timestamp if args.envelope_timestamp else None
    with (
        Channel(args.uri) as channel,
        SyncedSubscription(
            channel,
            args.topics,
            timestamp_ns=timestamp_ns,
            require_camera_timestamp=args.require_camera_timestamp,
        ) as subscription,
    ):
        batch = subscription.consume(
            args.window_ms,
            max_skew_ms=args.max_skew_ms,
            max_age_ms=args.max_age_ms,
            low_latency=args.low_latency,
        )
    summary = (
        None
        if batch is None
        else [{"topic": message.topic, "payload_bytes": len(message.body)} for message in batch]
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
