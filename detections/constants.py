import os
from dotenv import load_dotenv

DOT_ENV_FILE = os.getenv("DOT_ENV", ".env.local")
load_dotenv(DOT_ENV_FILE)
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
MOTION_PRODUCER_FREQ = float(os.getenv("MOTION_PRODUCER_FREQ", 0.01))
OBJECT_IOU_THRESHOLD = float(os.getenv("OBJECT_IOU_THRESHOLD", 0.1))
KAFKA_OBJECT_TOPIC = os.getenv("KAFKA_OBJECT_TOPIC", "object_detections")
OBJECT_DATA_FILE = os.getenv("OBJECT_DATA_FILE", "object_detections.parquet")
KAFKA_MOTION_TOPIC = os.getenv("KAFKA_MOTION_TOPIC", "motion_detections")
MOTION_DATA_FILE = os.getenv("MOTION_DATA_FILE", "motion_data.parquet")
OBJECT_AND_MOTION_TOPIC = os.getenv("OBJECT_AND_MOTION_TOPIC","object_and_motion")
CONSUMER_OUTPUT_RATE = os.getenv("CONSUMER_OUTPUT_RATE",0.10)