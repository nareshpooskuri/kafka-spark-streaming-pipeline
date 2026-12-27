"""Publish sample events to Kafka topic `events`."""
import json
import os
import time

from kafka import KafkaProducer


def main():
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    with open("data/events.jsonl") as fh:
        for line in fh:
            if line.strip():
                producer.send("events", json.loads(line))
                time.sleep(0.5)
    producer.flush()


if __name__ == "__main__":
    main()
