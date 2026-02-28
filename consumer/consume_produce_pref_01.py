from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer
import argparse
from confluent_kafka import Producer
import json





#ADD ARGS FOR RESET CONSUMER
parser = argparse.ArgumentParser()
parser.add_argument(
    "--reset",
    action="store_true",
    help="Reset consumer offset to earliest"
)
args = parser.parse_args()
auto_offset = "earliest" if args.reset else "latest"


# Schema Registry config
schema_registry_conf = {
    "url": "http://localhost:8081"
}

schema_registry_client = SchemaRegistryClient(schema_registry_conf)

json_deserializer = JSONDeserializer(schema_str=None,schema_registry_client=schema_registry_client)


# Consumer config
consumer_conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "py_transaction_consumer_06",
    "auto.offset.reset": "earliest",
    "value.deserializer": json_deserializer,
    "enable.auto.commit": True
}
TOPIC = "transaction-topic-05"

#PRODUCER CONF
producer_conf = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(producer_conf)

topic_produce = "transaction_produce_01"

#delivery_report_produce
def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(
            f"✅ Delivered to {msg.topic()} "
            f"[{msg.partition()}] @ offset {msg.offset()}"
        )

#function on assign reset offset
def on_assign_callback(consumer, partitions):
    if args.reset:
        print("Reset offsets → earliest")
        for p in partitions:
            p.offset = 0
    consumer.assign(partitions)


consumer = DeserializingConsumer(consumer_conf)
consumer.subscribe([TOPIC],on_assign=on_assign_callback)

print(
    f"Consuming from {TOPIC} | "
    f"{'RESET to earliest' if args.reset else 'normal mode (latest)'}"
)

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        value_data = msg.value()
        trx_id = value_data.get("trx_id")
        amount = value_data.get("amount")
        currency = value_data.get("currency")
        # print(trx_id , amount , currency)

        message_produce = {
            'transaction_id' : trx_id,
            'amount' : amount,
            'currency' : currency
        }


        producer.produce(
            topic=topic_produce,
            key=None,
            value=json.dumps(message_produce),
            callback=delivery_report
        )
        producer.flush()

except KeyboardInterrupt:
    pass
finally:
    consumer.close()
