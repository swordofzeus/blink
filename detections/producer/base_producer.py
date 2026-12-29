from abc import ABC, abstractmethod
import pandas as pd
import json
import time
import random
import logging
from confluent_kafka import Producer
from detections.data import get_data_path
from detections.constants import KAFKA_BROKER

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BaseProducer(ABC):
    """
    Abstract Base Class for Kafka Producers implementing an iterator pattern.
    Reads data from a parquet file and streams it to a Kafka topic.
    """

    def __init__(
        self,
        data_file: str,
        topic: str,
        kafka_bootstrap_servers: str = KAFKA_BROKER,
        irregular: bool = False,
    ):
        """
        Initializes the producer with a data source and Kafka topic.

        Args:
            data_file (str): Name of the parquet file containing the data.
            topic (str): Kafka topic to publish messages to.
            kafka_bootstrap_servers (str, optional): Kafka broker address. Defaults to KAFKA_BROKER.
            irregular (bool, optional): If True, adds random ±5% variation to the sleep interval. Defaults to False.
        """
        self.df: pd.DataFrame = pd.read_parquet(get_data_path(data_file))
        self.index: int = 0
        self.topic: str = topic
        self.producer: Producer = Producer({"bootstrap.servers": kafka_bootstrap_servers})
        self.irregular: bool = irregular

        logger.info(f"Producer initialized for topic '{self.topic}' with {len(self.df)} records.")

    @abstractmethod
    def format_message(self, row: dict) -> dict:
        """
        Abstract method to format data before sending to Kafka.

        Args:
            row (dict): A single row of data.

        Returns:
            dict: Formatted message to send to Kafka.
        """
        pass

    def __iter__(self):
        """
        Allows the producer to be used as an iterator.

        Returns:
            BaseProducer: The iterator instance.
        """
        return self

    def __next__(self) -> dict:
        """
        Retrieves the next row, formats it, sends it to Kafka, and returns it.

        Returns:
            dict: The message sent to Kafka.

        Raises:
            StopIteration: When all rows have been processed.
        """
        if self.index >= len(self.df):
            raise StopIteration

        row = self.df.iloc[self.index].to_dict()
        message = self.format_message(row)

        self.producer.produce(
            self.topic, key=str(message["timestamp"]), value=json.dumps(message)
        )
        self.producer.flush()

        logger.debug(f"Produced message to {self.topic}: {message}")

        self.index += 1
        return message

    def run(self, interval: float = 0.1):
        """
        Runs the producer in a loop, writing messages to Kafka at a fixed or irregular interval.

        Args:
            interval (float): Base time in seconds between messages.
        """
        for message in self:
            logger.info(f"Produced to {self.topic}: {message}")

            sleep_time = interval
            if self.irregular:
                variation = interval * 0.05  # ±5% of the interval
                sleep_time += random.uniform(-variation, variation)

            time.sleep(sleep_time)
