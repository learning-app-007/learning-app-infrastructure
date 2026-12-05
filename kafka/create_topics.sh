#!/bin/bash

set -e

docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create \
    --if-not-exists \
    --topic user-events \
    --partitions 2 \
    --replication-factor 1
