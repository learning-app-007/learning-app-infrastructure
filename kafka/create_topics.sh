#!/bin/bash

set -e

container=${1:-kafka}

for topic in user-events progress-events; do
    # Keep the container path intact when running with Git Bash on Windows.
    MSYS_NO_PATHCONV=1 docker exec "$container" /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --create \
        --if-not-exists \
        --topic "$topic" \
        --partitions 2 \
        --replication-factor 1
done
