"""
consumer.py
Reads events from the Kafka topic and writes each one into Cassandra.

Run with: python consumer.py
(Run this in a separate terminal while producer.py is running)
"""

import json
import uuid
from datetime import datetime

from cassandra.cluster import Cluster
from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC = "user_events"
CASSANDRA_HOST = "127.0.0.1"
KEYSPACE = "events_ks"


def get_cassandra_session():
    cluster = Cluster([CASSANDRA_HOST])
    session = cluster.connect()
    session.set_keyspace(KEYSPACE)
    return session


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="event_writer_group",
    )

    session = get_cassandra_session()

    insert_stmt = session.prepare(
        """
        INSERT INTO events (event_id, event_type, user_id, payload, created_at)
        VALUES (?, ?, ?, ?, ?)
        """
    )

    print(f"Consumer started. Listening on topic '{TOPIC}'... (Ctrl+C to stop)")

    try:
        for message in consumer:
            event = message.value
            session.execute(
                insert_stmt,
                (
                    uuid.UUID(event["event_id"]),
                    event["event_type"],
                    event["user_id"],
                    event["payload"],
                    datetime.fromisoformat(event["created_at"]),
                ),
            )
            print(f"Wrote to Cassandra: {event['event_id']}")
    except KeyboardInterrupt:
        print("\nStopping consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
