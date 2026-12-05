import json
from confluent_kafka import Producer

TOPIC = "user-events"

producer = Producer({
    "bootstrap.servers": "localhost:9092"
})


# Callback executed when Kafka confirms or rejects message delivery.
def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered to {msg.topic()} "
            f"[partition {msg.partition()}] "
            f"at offset {msg.offset()}"
        )


# Define an example application event.
event = {
    "event_type": "UserCreated",
    "user_id": 1,
    "name": "Test User"
}

# Publish the event using the user ID as the message key.
producer.produce(
    topic=TOPIC,
    key=str(event["user_id"]),
    value=json.dumps(event),
    callback=delivery_report
)

# Wait for pending messages to be delivered.
producer.flush()