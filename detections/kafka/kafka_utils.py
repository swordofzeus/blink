from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Consumer
import time
import uuid
from detections.constants import KAFKA_BROKER


KAFKA_GROUP = "detection_consumer_group"


def create_consumer_and_subscribe(topic, offset="earliest"):
    """ Creates a Kafka consumer for a given topic. """
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": f"{topic}_consumer_group",
        "auto.offset.reset": offset
    })
    consumer.subscribe([topic])
    return consumer


def create_kafka_consumer(topic: str):
    """ Kafka consumer generator for motion & object detections """
    unique_group = f"detection_consumer_{uuid.uuid4().hex}"  # Unique group per request
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": unique_group,  # Unique consumer group per request
        "auto.offset.reset": "earliest"
    })
    consumer.subscribe([topic])

    try:
        while True:
            msg = consumer.poll(timeout=0.5)  # Reduce timeout for faster response
            if msg is not None and msg.value():
                yield msg.value().decode("utf-8") + "\n"
            time.sleep(0.1)  # Maintain 10Hz rate
    finally:
        consumer.close()
