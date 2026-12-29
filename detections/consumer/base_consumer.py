import time
from abc import ABC, abstractmethod
from confluent_kafka import Consumer, Producer, KafkaException
from confluent_kafka.admin import AdminClient
import json
import pandas as pd
from detections.constants import KAFKA_BROKER, KAFKA_MOTION_TOPIC, KAFKA_OBJECT_TOPIC
from detections.kafka.kafka_utils import create_consumer_and_subscribe
import logging

logger = logging.getLogger(__name__)

class BaseConsumer(ABC):
    """Abstract Base Class for Kafka Consumers (DataFrame-based)."""

    def __init__(self, output_topic: str):
        self.output_topic = output_topic
        self.producer = Producer({"bootstrap.servers": KAFKA_BROKER})

        # Create a single AdminClient instance for topic checks
        self.admin_client = AdminClient({"bootstrap.servers": KAFKA_BROKER})

        # Initialize consumers with topic existence check
        self.motion_consumer = self._create_consumer_with_topic_check(KAFKA_MOTION_TOPIC)
        self.object_consumer = self._create_consumer_with_topic_check(KAFKA_OBJECT_TOPIC)

        self.motion_df = pd.DataFrame(columns=["timestamp", "bounding_box", "velocity"])  # stores history of motion
        self.object_df = pd.DataFrame(columns=["timestamp", "object_type", "bounding_box"])  # stores history of objects
        self.time_window = 500

    def _create_consumer_with_topic_check(self, topic: str, max_retries: int = 10, retry_delay: float = 5.0):
        """Creates a Kafka consumer after ensuring the topic exists."""
        retries = 0
        while retries < max_retries:
            try:
                # Check if the topic exists using the pre-initialized AdminClient
                topic_metadata = self.admin_client.list_topics(timeout=10)
                if topic in topic_metadata.topics:
                    logger.info(f"Topic '{topic}' exists. Creating consumer...")
                    consumer = create_consumer_and_subscribe(topic)
                    return consumer
                else:
                    logger.warning(f"Topic '{topic}' does not exist (attempt {retries + 1}/{max_retries}). Retrying...")
                    retries += 1
                    time.sleep(retry_delay)
            except KafkaException as e:
                logger.warning(f"Error checking topic '{topic}': {e}. Retrying...")
                retries += 1
                time.sleep(retry_delay)

        raise KafkaException(f"Topic '{topic}' does not exist after {max_retries} retries")

    def compute_iou(self, boxA, boxB):
        """Computes Intersection over Union (IoU) between two bounding boxes."""
        xA = max(boxA[0][0], boxB[0][0])
        yA = max(boxA[0][1], boxB[0][1])
        xB = min(boxA[1][0], boxB[1][0])
        yB = min(boxA[1][1], boxB[1][1])

        interArea = max(0, xB - xA) * max(0, yB - yA)
        boxAArea = (boxA[1][0] - boxA[0][0]) * (boxA[1][1] - boxA[0][1])
        boxBArea = (boxB[1][0] - boxB[0][0]) * (boxB[1][1] - boxB[0][1])

        iou = interArea / float(boxAArea + boxBArea - interArea)
        return iou

    @abstractmethod
    def synchronize_data(self, motion_data, object_data):
        """Abstract method for synchronizing motion & object detections."""
        pass

    def __iter__(self):
        """Allows the consumer to be used as an iterator."""
        return self

    def __next__(self):
        """Polls Kafka, updates DataFrames, and synchronizes data."""
        motion_msg = self.motion_consumer.poll(timeout=0.1)
        object_msg = self.object_consumer.poll(timeout=0.1)

        if not motion_msg and not object_msg:
            logger.debug("No new data")
            return

        motion_data = (
            json.loads(motion_msg.value().decode("utf-8"))
            if motion_msg and motion_msg.value()
            else None
        )
        object_data = (
            json.loads(object_msg.value().decode("utf-8"))
            if object_msg and object_msg.value()
            else None
        )

        if motion_data:
            new_motion = pd.DataFrame([motion_data])
            self.motion_df = pd.concat([self.motion_df, new_motion], ignore_index=True)

        if object_data:
            new_object = pd.DataFrame([object_data])
            self.object_df = pd.concat([self.object_df, new_object], ignore_index=True)

        latest_object = (
            self.object_df.iloc[-1].to_dict() if not self.object_df.empty else None
        )
        motion_candidates = self.motion_df.copy()

        synced_data = self.synchronize_data(motion_candidates, latest_object)

        if synced_data:
            self.producer.produce(
                self.output_topic,
                key=str(synced_data["timestamp"]),
                value=json.dumps(synced_data),
            )
            self.producer.flush()
            return synced_data

        raise StopIteration