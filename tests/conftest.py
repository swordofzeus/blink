import pytest
from detections.consumer.base_consumer import BaseConsumer

@pytest.fixture
def dummy_consumer():
    """Fixture to create a dummy consumer since BaseConsumer is abstract."""
    class DummyConsumer(BaseConsumer):
        def synchronize_data(self, motion_data, object_data):
            return {}

    return DummyConsumer("test_topic")

import pytest
from detections.consumer.kalman_consumer import KalmanTrackingConsumer

@pytest.fixture
def kalman_consumer():
    return KalmanTrackingConsumer()