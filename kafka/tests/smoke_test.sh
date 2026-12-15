#!/usr/bin/env bash

set -euo pipefail

container=${1:-kafka}

kafka_cli() {
    local tool=$1
    shift
    MSYS_NO_PATHCONV=1 docker exec -i "$container" "/opt/kafka/bin/$tool" \
        --bootstrap-server localhost:9092 "$@"
}

for topic in user-events progress-events; do
    description=$(kafka_cli kafka-topics.sh --describe --topic "$topic")
    if ! grep -Eq '(^|[[:space:]])PartitionCount:[[:space:]]+2([[:space:]]|$)' <<< "$description"; then
        printf 'Expected two partitions for %s\n%s\n' "$topic" "$description" >&2
        exit 1
    fi
done

# The test broker starts with an empty progress-events topic.
event_id="kafka-smoke-$(date +%s)-$$"
payload=$(printf '{"specversion":"1.0","id":"%s","source":"/learning-app/progress","type":"learning-app.progress.LessonCompleted","datacontenttype":"application/json","data":{"user_id":1,"lesson_id":"python-basics"}}' "$event_id")
expected="1|$payload"

printf '%s\n' "$expected" | kafka_cli kafka-console-producer.sh --topic progress-events \
    --sync --property parse.key=true --property 'key.separator=|' \
    --producer-property max.block.ms=10000 \
    --producer-property request.timeout.ms=5000 --producer-property delivery.timeout.ms=10000

received=$(kafka_cli kafka-console-consumer.sh --topic progress-events --from-beginning \
    --max-messages 1 --timeout-ms 15000 --property print.key=true --property 'key.separator=|')

if [[ "$received" != "$expected" ]]; then
    printf 'Unexpected Kafka message\nExpected: %s\nReceived: %s\n' "$expected" "$received" >&2
    exit 1
fi

printf 'Both topics have two partitions and LessonCompleted round-tripped with its key and payload.\n'
