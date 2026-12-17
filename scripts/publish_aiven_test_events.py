"""Publish synthetic Kafka events to the FactoryPulse Aiven test topic."""

from __future__ import annotations

import argparse
import getpass
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for path in (ROOT / "src", ROOT / ".local-deps", ROOT / ".build-deps"):
    sys.path.insert(0, str(path))


def main() -> None:
    from factorypulse.events import generate_events, serialize

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap",
        default=os.environ.get("FACTORYPULSE_KAFKA_BOOTSTRAP"),
        help="Broker host:port (or set FACTORYPULSE_KAFKA_BOOTSTRAP)",
    )
    parser.add_argument("--topic", default="factory.events")
    parser.add_argument("--count", type=int, default=5)
    parser.add_argument(
        "--username",
        default=os.environ.get("FACTORYPULSE_KAFKA_USERNAME"),
        help="Aiven service username (or set FACTORYPULSE_KAFKA_USERNAME)",
    )
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be at least one")
    if not args.bootstrap or not args.username:
        parser.error(
            "Set --bootstrap and --username, or configure FACTORYPULSE_KAFKA_BOOTSTRAP "
            "and FACTORYPULSE_KAFKA_USERNAME"
        )

    ca_file = ROOT / "build" / "aiven-ca.pem"
    if not ca_file.is_file():
        raise FileNotFoundError(f"Aiven CA certificate not found: {ca_file}")

    from kafka import KafkaProducer

    password = getpass.getpass("Aiven Kafka password (input hidden): ")
    if not password:
        raise ValueError("Kafka password cannot be empty")
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-512",
        sasl_plain_username=args.username,
        sasl_plain_password=password,
        ssl_cafile=str(ca_file),
        ssl_check_hostname=True,
        retries=5,
        acks="all",
        value_serializer=lambda value: value.encode("utf-8"),
    )
    try:
        for event in generate_events(args.count, seed=42):
            producer.send(args.topic, value=serialize(event)).get(timeout=30)
        producer.flush(timeout=30)
    finally:
        producer.close(timeout=30)
        password = ""
    print(f"Published {args.count} synthetic events to {args.topic} over SASL_SSL")


if __name__ == "__main__":
    main()
