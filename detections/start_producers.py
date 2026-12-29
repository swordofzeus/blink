import multiprocessing
import logging
from detections.producer.motion_producer import MotionProducer
from detections.producer.object_producer import ObjectProducer
from detections.constants import MOTION_PRODUCER_FREQ

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def run_motion_producer():
    """Run the motion producer as a separate process."""
    producer = MotionProducer()
    producer.run(interval=MOTION_PRODUCER_FREQ)

def run_object_producer():
    """Run the object detection producer as a separate process."""
    producer = ObjectProducer(irregular=True)
    producer.run(interval=0.1)

if __name__ == "__main__":
    logger.info("Starting Kafka producers using multiprocessing...")

    # Start both producers in separate processes
    motion_process = multiprocessing.Process(target=run_motion_producer)
    object_process = multiprocessing.Process(target=run_object_producer)

    motion_process.start()
    object_process.start()

    # Keep processes alive
    motion_process.join()
    object_process.join()
