from confluent_kafka import Consumer

consumer_conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "student-consumer",
    "auto.offset.reset": "earliest"
}

topics = [
    "student-topic"
]

consumer = Consumer(consumer_conf)
consumer.subscribe(topics)

print("Consuming from:", topics)

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        print(f"[{msg.topic()}] {msg.value().decode('utf-8')}")

except KeyboardInterrupt:
    pass
finally:
    consumer.close()