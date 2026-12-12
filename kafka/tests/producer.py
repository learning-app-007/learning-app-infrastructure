import argparse
import json
from uuid import uuid4

from confluent_kafka import KafkaException, Producer

parser = argparse.ArgumentParser()
parser.add_argument("topic", nargs="?", choices=["user-events", "progress-events"], default="user-events")
topic = parser.parse_args().topic
user_id = 1
delivery_errors = []

producer = Producer({
    "bootstrap.servers": "127.0.0.1:9092"
})


# Callback executed when Kafka confirms or rejects message delivery.
def delivery_report(err, msg):
    if err is not None:
        delivery_errors.append(err)
    else:
        print(
            f"Delivered to {msg.topic()} "
            f"[partition {msg.partition()}] "
            f"at offset {msg.offset()}"
        )


# Define an example application event.
event = {
    "event_type": "UserCreated",
    "user_id": user_id,
    "name": "Test User"
}
headers = None
if topic == "progress-events":
    event = {
        "specversion": "1.0",
        "id": str(uuid4()),
        "source": "/learning-app/progress",
        "type": "learning-app.progress.LessonCompleted",
        "datacontenttype": "application/json",
        "data": {"user_id": user_id, "lesson_slug": "python-basics"}
    }
    headers = {"content-type": "application/cloudevents+json"}

# Publish the event using the user ID as the message key.
producer.produce(
    topic=topic,
    key=str(user_id),
    value=json.dumps(event),
    headers=headers,
    callback=delivery_report
)

# Wait for pending messages to be delivered.
if producer.flush(10) != 0:
    raise TimeoutError("Kafka delivery timed out")
if delivery_errors:
    raise KafkaException(delivery_errors[0])
