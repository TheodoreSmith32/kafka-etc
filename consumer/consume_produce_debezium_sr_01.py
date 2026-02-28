from confluent_kafka import DeserializingConsumer
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer,JSONSerializer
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

# Schema Registry config
schema_registry_conf = {
    "url": "http://localhost:8081"
}

schema_registry_client = SchemaRegistryClient(schema_registry_conf)

json_deserializer = JSONDeserializer(schema_str=None,schema_registry_client=schema_registry_client)

# Consumer config
consumer_conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "consumer-python-trx-05",        
    "value.deserializer": json_deserializer,
    "enable.auto.commit": True,
    "auto.offset.reset": "earliest"
}

#Topic will be consume
TOPIC = "transaction-topic-06"




consumer = DeserializingConsumer(consumer_conf)
consumer.subscribe([TOPIC],on_assign=on_assign_callback)




#PRODUCER CONF
producer_conf = {
    "bootstrap.servers": "localhost:9092"
}

# Load JSON Schema
with open("transaction_schema.json") as f:
    schema_str = f.read()

json_serializer = JSONSerializer(
    schema_str,
    schema_registry_client
)    

producer_conf = {
    "bootstrap.servers": "localhost:9092",
    "value.serializer": json_serializer
}
producer = SerializingProducer(producer_conf)

topic_produce = "transaction_filter_theo"




print(f"Consuming JSON Schema messages from topic{TOPIC}...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue
        message_data = msg.value()

        #EXTRACT EACH VALUE
        trx_id = message_data["trx_id"]
        amount = int(message_data["amount"])
        status = message_data["status"]

        # Value is already deserialized into dict
        # print(msg.value())
        # print(f"TRX_ID : {trx_id}")
        # # print(f"AMOUNT : {amount}")
        # # print(f"STATUS : {status}")

        if amount >= 1000 :
            #print(f"Amount is large than 1000 : {amount} ")
            value = message_data
            print(value)
            producer.produce(
                topic=topic_produce,
                key=None,
                value=value,
                on_delivery=delivery_report
            )
            producer.flush()


except KeyboardInterrupt:
    pass
finally:
    consumer.close()