from confluent_kafka import Producer
import json

conf = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(conf)

topic = "student-topic"

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(
            f"✅ Delivered to {msg.topic()} "
            f"[{msg.partition()}] @ offset {msg.offset()}"
        )

message = {
    "stundent_name": "yeni",
    "student_id": 111,
    "age": 25
}

producer.produce(
    topic=topic,
    key="105",
    value=json.dumps(message),
    callback=delivery_report
)

producer.flush()
