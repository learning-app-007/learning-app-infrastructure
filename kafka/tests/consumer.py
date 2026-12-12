import argparse
import json
from confluent_kafka import Consumer

parser = argparse.ArgumentParser()
parser.add_argument("topic", nargs="?", choices=["user-events", "progress-events"], default="user-events")
topic = parser.parse_args().topic

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "python-example" if topic == "user-events" else "python-progress-example",
    "auto.offset.reset": "latest" if topic == "user-events" else "earliest"
})

# Subscribe to the topic.
consumer.subscribe([topic])

print(f"Listening for events on {topic}...")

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
