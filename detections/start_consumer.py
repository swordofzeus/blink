import argparse
import multiprocessing
import logging
from detections.consumer.consumer_factory import ConsumerFactory
from detections.consumer.tracking_strategy import TrackingStrategy

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def parse_args() -> argparse.Namespace:
    """
    Parses command-line arguments for selecting a tracking strategy.

    Returns:
        argparse.Namespace: Parsed command-line arguments.
    """
    parser = argparse.ArgumentParser(description="Start a tracking consumer process.")
    parser.add_argument(
        "--strategy",
        type=str,
        choices=[s.value for s in TrackingStrategy],
        required=True,
        help="Tracking strategy to use: 'kalman' or 'temporal'."
    )
    return parser.parse_args()

def run_consumer(strategy: TrackingStrategy) -> None:
    """
    Runs the specified consumer process.

    Args:
        strategy (TrackingStrategy): The tracking strategy to use.
    """
    logger.info(f"Starting {strategy.value} consumer process...")
    consumer_process = ConsumerFactory.start_consumer_process(strategy)
    consumer_process.join()  # Keeps the process running

if __name__ == "__main__":
    args = parse_args()

    # Convert string argument to TrackingStrategy Enum
    strategy = TrackingStrategy[args.strategy.upper()]

    logger.info(f"Initializing {strategy.value} consumer using multiprocessing...")

    # Start the consumer process
    consumer_process = multiprocessing.Process(target=run_consumer, args=(strategy,))
    consumer_process.start()
    consumer_process.join()
