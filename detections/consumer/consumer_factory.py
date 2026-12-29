import multiprocessing
import time
import logging
from detections.consumer.kalman_consumer import KalmanTrackingConsumer
from detections.consumer.temporal_consumer import TemporalConsumer
from detections.consumer.tracking_strategy import TrackingStrategy
from detections.constants import CONSUMER_OUTPUT_RATE

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ConsumerFactory:
    """Factory class to create and start tracking consumers."""

    @staticmethod
    def create_consumer(strategy: TrackingStrategy):
        """
        Returns a tracking consumer based on the chosen strategy.

        Args:
            strategy (TrackingStrategy): The tracking strategy to use.

        Returns:
            BaseConsumer: An instance of the corresponding consumer.
        """
        if strategy == TrackingStrategy.KALMAN:
            return KalmanTrackingConsumer()
        elif strategy == TrackingStrategy.TEMPORAL:
            return TemporalConsumer()
        else:
            raise ValueError(f"Unsupported strategy: {strategy}")

    @staticmethod
    def start_consumer_process(strategy: TrackingStrategy) -> multiprocessing.Process:
        """
        Starts the consumer in a separate process.

        Args:
            strategy (TrackingStrategy): The tracking strategy to use.

        Returns:
            multiprocessing.Process: The process running the consumer.
        """
        def run():
            consumer = ConsumerFactory.create_consumer(strategy)
            for data in consumer:
                start_time = time.time()  # Record start time

                logger.info(f"Processed: {data}")  # Log output

                # Calculate sleep time to maintain 10Hz
                processing_time = time.time() - start_time
                sleep_time = max(0, CONSUMER_OUTPUT_RATE - processing_time)  # Ensure non-negative sleep time
                time.sleep(sleep_time)

        process = multiprocessing.Process(target=run, daemon=True)
        process.start()
        return process  # Return process so caller can manage it
