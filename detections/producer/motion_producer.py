from detections.producer.base_producer import BaseProducer
from detections.constants import KAFKA_MOTION_TOPIC, MOTION_DATA_FILE


class MotionProducer(BaseProducer):
    """Kafka Producer for Motion Data"""

    def __init__(self):
        super().__init__(MOTION_DATA_FILE, topic=KAFKA_MOTION_TOPIC)

    def format_message(self, row):
        return {
            "timestamp": int(row["time"]),  # Convert to milliseconds
            "bounding_box": [
                list(coord) for coord in row["bounding_box"]
            ],  # Ensure list format
            "velocity": tuple(row["velocity"]),  # Extract velocity as (x, y)
        }
