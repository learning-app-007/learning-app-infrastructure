import json
from confluent_kafka import Consumer

TOPIC = "user-events"

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "python-example",
    "auto.offset.reset": "latest"
})

# Subscribe to the topic.
consumer.subscribe([TOPIC])

print(f"Listening for events on {TOPIC}...")

try:
    while True:

        # Poll Kafka for the next available message.
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        # Deserialize the received event.
        event = json.loads(msg.value().decode("utf-8"))

        print(
            f"Partition: {msg.partition()} | "
            f"Offset: {msg.offset()} | "
            f"Key: {msg.key().decode('utf-8') if msg.key() else None}"
        )

        print(event)

except KeyboardInterrupt:
    print("Stopping consumer...")

finally:
    consumer.close()