"""
producer.py
Generates fake "events" (like a user clicking a button or making a purchase)
and sends them to a Kafka topic, one every second.

Run with: python producer.py
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "user_events"

EVENT_TYPES = ["click", "purchase", "login", "logout", "page_view"]


def build_fake_event():
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice(EVENT_TYPES),
        "user_id": f"user_{random.randint(1, 50)}",
        "payload": json.dumps({"detail": "sample event data"}),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Producer started. Sending events to topic '{TOPIC}'... (Ctrl+C to stop)")

    try:
        while True:
            event = build_fake_event()
            producer.send(TOPIC, value=event)
            print(f"Sent: {event}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping producer.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
