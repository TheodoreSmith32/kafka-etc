from confluent_kafka import Producer
import json

conf = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(conf)

topic = "test-theo"

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(
            f"✅ Delivered to {msg.topic()} "
            f"[{msg.partition()}] @ offset {msg.offset()}"
        )

message = {
    "event": "USER_CREATED",
    "user_id": 101,
    "source": "python-venv"
}

producer.produce(
    topic=topic,
    key="user-101",
    value=json.dumps(message),
    callback=delivery_report
)

producer.flush()
