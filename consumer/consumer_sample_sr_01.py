from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer

TOPIC = "student-topic-sr"

# Schema Registry config
schema_registry_conf = {
    "url": "http://localhost:8081"
}

schema_registry_client = SchemaRegistryClient(schema_registry_conf)

json_deserializer = JSONDeserializer(schema_str=None,schema_registry_client=schema_registry_client)

# Consumer config
consumer_conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "student-sr-consumer",
    "auto.offset.reset": "earliest",
    "value.deserializer": json_deserializer
}

consumer = DeserializingConsumer(consumer_conf)
consumer.subscribe([TOPIC])

print("Consuming JSON Schema messages from student-topic...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        # Value is already deserialized into dict
        print(msg.value())

except KeyboardInterrupt:
    pass
finally:
    consumer.close()