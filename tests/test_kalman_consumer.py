import pytest
import pandas as pd
import numpy as np
import time

def test_assign_object_id(kalman_consumer):
    """Tests assign_object_id function for stable object IDs."""
    boxA = [[0, 0], [1, 1]]
    boxB = [
        [0.05, 0.05],
        [1.05, 1.05],
    ]  # Slightly shifted but should be the same object
    obj_type = "vehicle"

    id1 = kalman_consumer.assign_object_id(boxA, obj_type)
    id2 = kalman_consumer.assign_object_id(boxB, obj_type)

    assert id1 == id2, f"Expected same ID, got {id1} and {id2}"
    assert id1.startswith("vehicle-"), "ID should follow 'type-UUID' format."


def test_predict_next_position(kalman_consumer):
    """Tests predict_next_position function with Kalman Filter tracking."""
    object_id = "test_vehicle"
    initial_position = np.array([5, 5])

    kalman_consumer.update_filter(object_id, initial_position)
    predicted_position = kalman_consumer.predict_next_position(object_id)

    assert predicted_position is not None, "Predicted position should not be None."
    assert len(predicted_position) == 2, "Predicted position should be 2D [x, y]."


import pytest
import numpy as np
import time
from detections.consumer.kalman_consumer import KalmanTrackingConsumer


@pytest.fixture
def kalman_consumer():
    """Fixture to create a KalmanTrackingConsumer instance with preloaded motion data."""
    consumer = KalmanTrackingConsumer()

    # Simulated motion data
    motion_data = [
        {
            "timestamp": int(time.time() * 1000) - 100,
            "bounding_box": [[0.9, 0.9], [2.1, 2.1]],  # Close enough for IoU
            "velocity": [1, 1],
        }
    ]

    consumer.motion_df = pd.DataFrame(motion_data)
    return consumer





def test_synchronize_data_no_object(kalman_consumer):
    """Test synchronize_data when no object is detected."""
    result = kalman_consumer.synchronize_data(None, None)
    assert result == {
        "timestamp": int(time.time() * 1000),
        "motion": None,
        "object": None,
    }


def test_synchronize_data_object_no_motion(kalman_consumer):
    """Test when an object is detected but no motion data exists."""
    object_data = {
        "timestamp": int(time.time() * 1000),
        "object_type": "vehicle",
        "bounding_box": [[0, 0], [1, 1]],
    }

    result = kalman_consumer.synchronize_data([], object_data)

    assert "object_id" in result["object"]
    assert result["object"]["velocity"] == [0, 0]
    assert result["motion"] is None


def test_synchronize_data_object_and_motion(kalman_consumer):
    """Test when both object and motion data exist, ensuring they match correctly."""
    object_data = {
        "timestamp": int(time.time() * 1000),
        "object_type": "human",
        "bounding_box": [[1, 1], [2, 2]],
    }

    result = kalman_consumer.synchronize_data([], object_data)

    assert "object_id" in result["object"]
    assert "velocity" in result["object"]
    assert result["object"]["velocity"] == [1, 1]
    assert result["motion"] is not None
    assert "confidence" in result["object"]
