from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
import json



# Load JSON Schema
with open("student_schema.json") as f:
    schema_str = f.read()

schema_registry_conf = {
    "url": "http://localhost:8081"
}

schema_registry_client = SchemaRegistryClient(schema_registry_conf)

json_serializer = JSONSerializer(
    schema_str,
    schema_registry_client
)


producer_conf = {
    "bootstrap.servers": "localhost:9092",
    "value.serializer": json_serializer
}

producer = SerializingProducer(producer_conf)


student_event = {
    "student_id": "S001",
    "name": "Alice",
    "age": 21,
    "major": "Computer Science"
}


TOPIC = "student-topic-sr"

producer.produce(
    topic=TOPIC,
    value=student_event
)

producer.flush()
print("JSON Schema message produced")