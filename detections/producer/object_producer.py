import pandas as pd
from detections.producer.base_producer import BaseProducer
from detections.data import get_data_path
from detections.constants import KAFKA_BROKER, KAFKA_OBJECT_TOPIC, OBJECT_DATA_FILE


class ObjectProducer(BaseProducer):
    """Kafka Producer for Object Detection Data"""

    def __init__(
        self,
        data_file: str = OBJECT_DATA_FILE,
        topic: str = KAFKA_OBJECT_TOPIC,
        kafka_bootstrap_servers: str = KAFKA_BROKER,
        irregular: bool = False,
    ):
        super().__init__(
            data_file=data_file,
            topic=topic,
            irregular=irregular,
            kafka_bootstrap_servers=kafka_bootstrap_servers,
        )
        self.object_types = self.load_object_types()

    def load_object_types(self):
        """Load object type mappings from object_types.parquet"""
        object_types_df = pd.read_parquet(get_data_path("object_types.parquet"))
        return dict(
            zip(object_types_df.iloc[:, 1], object_types_df.iloc[:, 0])
        )  # {id: name}

    def format_message(self, row):
        object_id = row["object_type"]
        object_name = self.object_types.get(
            object_id, "unknown"
        )  # Default to "unknown"

        return {
            "timestamp": int(row["time"].timestamp() * 1000),  # Convert to milliseconds
            "object_type": object_name,  # Use human-readable name
            "bounding_box": [
                list(coord) for coord in row["bounding_box"]
            ],  # Convert to list
        }
