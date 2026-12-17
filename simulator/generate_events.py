"""Generate JSONL or publish validated events to Kafka."""

import argparse
import logging
import os
import signal
import time

from factorypulse.events import generate_events, serialize


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=20, help="0 runs continuously")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--interval", type=float, default=0.0)
    parser.add_argument("--output", default="-")
    parser.add_argument("--kafka", help="bootstrap servers; omit for JSONL")
    parser.add_argument("--topic", default="factory.events")
    parser.add_argument(
        "--security-protocol", choices=("PLAINTEXT", "SASL_SSL"), default="PLAINTEXT"
    )
    parser.add_argument(
        "--mechanism", choices=("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"), default="SCRAM-SHA-256"
    )
    args = parser.parse_args()
    if args.count < 0 or args.interval < 0:
        parser.error("count and interval must be nonnegative")
    logging.basicConfig(level=logging.INFO)
    stopped = False

    def stop(*_):
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    producer = None
    output = None
    try:
        if args.kafka:
            from kafka import KafkaProducer

            security = {"security_protocol": args.security_protocol}
            if args.security_protocol == "SASL_SSL":
                username = os.environ.get("FACTORYPULSE_KAFKA_USERNAME")
                password = os.environ.get("FACTORYPULSE_KAFKA_PASSWORD")
                if not username or not password:
                    raise ValueError(
                        "Set FACTORYPULSE_KAFKA_USERNAME and FACTORYPULSE_KAFKA_PASSWORD"
                    )
                security.update(
                    sasl_mechanism=args.mechanism,
                    sasl_plain_username=username,
                    sasl_plain_password=password,
                    ssl_check_hostname=True,
                )
                if os.environ.get("FACTORYPULSE_KAFKA_CA_FILE"):
                    security["ssl_cafile"] = os.environ["FACTORYPULSE_KAFKA_CA_FILE"]
            producer = KafkaProducer(
                bootstrap_servers=args.kafka,
                retries=5,
                acks="all",
                value_serializer=lambda v: v.encode(),
                **security,
            )
        elif args.output != "-":
            output = open(args.output, "w", encoding="utf-8")
        for event in generate_events(args.count or None, args.seed):
            if stopped:
                break
            encoded = serialize(event)
            if producer:
                producer.send(args.topic, value=encoded).get(timeout=30)
            elif output:
                output.write(encoded + "\n")
            else:
                print(encoded)
            if args.interval:
                time.sleep(args.interval)
    finally:
        if producer:
            producer.flush(timeout=30)
            producer.close()
        if output:
            output.close()
        logging.info("Simulator stopped")


if __name__ == "__main__":
    main()
