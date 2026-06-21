#!/bin/bash
#
# monitor.sh
# Checks how far behind the consumer group is (the "lag") and
# prints an alert if it crosses a threshold.
#
# Run with: ./monitor.sh
# (Run this while producer.py and consumer.py are both running)

GROUP="event_writer_group"
THRESHOLD=50   # alert if lag exceeds this many messages
CONTAINER="kafka"

while true; do
    LAG_OUTPUT=$(docker exec "$CONTAINER" kafka-consumer-groups \
        --bootstrap-server localhost:9092 \
        --describe --group "$GROUP" 2>/dev/null)

    if [ -z "$LAG_OUTPUT" ]; then
        echo "[$(date '+%H:%M:%S')] No data yet — is the consumer running?"
    else
        TOTAL_LAG=$(echo "$LAG_OUTPUT" | awk 'NR>1 {sum+=$6} END {print sum+0}')
        echo "[$(date '+%H:%M:%S')] Current total consumer lag: $TOTAL_LAG messages"

        if [ "$TOTAL_LAG" -gt "$THRESHOLD" ]; then
            echo "  ALERT: Lag of $TOTAL_LAG exceeds threshold of $THRESHOLD!"
        fi
    fi

    sleep 10
done
