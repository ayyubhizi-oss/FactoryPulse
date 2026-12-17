import argparse
import logging

from kafka import KafkaConsumer

parser = argparse.ArgumentParser()
parser.add_argument("--bootstrap", default="127.0.0.1:9092")
parser.add_argument("--topic", default="factory.events")
args = parser.parse_args()
logging.basicConfig(level=logging.INFO)
consumer = KafkaConsumer(
    args.topic,
    bootstrap_servers=args.bootstrap,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    consumer_timeout_ms=30000,
)
try:
    for record in consumer:
        logging.info(
            "%s %s:%s key=%r value=%r",
            record.topic,
            record.partition,
            record.offset,
            record.key,
            record.value,
        )
finally:
    consumer.close()
