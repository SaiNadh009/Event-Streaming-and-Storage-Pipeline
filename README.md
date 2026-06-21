# Event Streaming and Storage Pipeline

A small pipeline that simulates real-time events (clicks, purchases, logins),
streams them through Kafka, and stores them in Cassandra — with a monitoring
script that alerts if the consumer falls behind.

## How it works
1. `producer.py` generates fake events and sends them to a Kafka topic.
2. `consumer.py` reads events from that topic and writes them into Cassandra.
3. `monitor.sh` checks how far behind the consumer is ("lag") and prints an alert
   if it crosses a threshold — this is what you'd use in production to catch
   a pipeline that's falling behind.

## Requirements
- Docker + Docker Compose
- Python 3.9+

## Setup

```bash
# 1. Start Kafka, Zookeeper, and Cassandra
docker-compose up -d

# 2. Wait ~30 seconds for Cassandra to be healthy, then create the schema
docker exec -it cassandra cqlsh -f /cassandra/init.cql
# (if that path isn't mounted, just copy the contents of cassandra/init.cql
#  into: docker exec -it cassandra cqlsh)

# 3. Install Python dependencies
pip install -r requirements.txt

# 4. In one terminal, start the consumer (it writes to Cassandra)
python consumer.py

# 5. In another terminal, start the producer (it generates events)
python producer.py

# 6. In a third terminal, run the lag monitor
chmod +x monitor.sh
./monitor.sh
```

## Verify data landed in Cassandra

```bash
docker exec -it cassandra cqlsh
USE events_ks;
SELECT * FROM events LIMIT 10;
```

## Tear down

```bash
docker-compose down -v
```

## Tech used
Python, Kafka, Cassandra, Docker Compose, Shell scripting
