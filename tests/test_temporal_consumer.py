import pytest
import numpy as np
import pandas as pd
import time
from detections.consumer.temporal_consumer import TemporalConsumer


@pytest.fixture
def temporal_consumer():
    """Fixture to create a TemporalConsumer instance."""
    return TemporalConsumer()


def test_assign_object_id_different_objects(temporal_consumer):
    """Ensures different objects get different IDs."""
    obj_data_1 = {"object_type": "car", "bounding_box": [[0, 0], [2, 2]]}
    obj_data_2 = {"object_type": "truck", "bounding_box": [[3, 3], [5, 5]]}  # Different type

    id1 = temporal_consumer.assign_object_id(obj_data_1)
    id2 = temporal_consumer.assign_object_id(obj_data_2)

    assert id1 != id2, "Different objects should have different IDs"


def test_synchronize_data_no_object(temporal_consumer):
    """Ensures no data is returned when no object is detected."""
    result = temporal_consumer.synchronize_data([], None)
    assert result == {"timestamp": int(time.time() * 1000), "motion": None, "object": None}


def test_synchronize_data_object_no_motion(temporal_consumer):
    """Ensures object is assigned an ID even if no motion exists."""
    object_data = {
        "timestamp": int(time.time() * 1000),
        "object_type": "pedestrian",
        "bounding_box": [[1, 1], [3, 3]],
    }

    result = temporal_consumer.synchronize_data([], object_data)

    assert "object_id" in result["object"], "Object ID should be assigned"
    assert result["motion"] is None


def test_synchronize_data_object_with_motion(temporal_consumer):
    """Ensures motion is assigned when a matching motion exists."""
    object_data = {
        "timestamp": int(time.time() * 1000),
        "object_type": "bike",
        "bounding_box": [[5, 5], [6, 6]],
    }

    motion_data = [{
        "timestamp": object_data["timestamp"] - 100,
        "bounding_box": [[4.9, 4.9], [6.1, 6.1]],  # Close enough for IoU
        "velocity": [2, -1]
    }]

    # Ensure motion data is set in DataFrame
    temporal_consumer.motion_df = pd.DataFrame(motion_data)
    result = temporal_consumer.synchronize_data(motion_data, object_data)

    assert "object_id" in result["object"], "Object ID should be assigned"
    assert "velocity" in result["object"], "Velocity should be assigned"
    assert result["object"]["velocity"] == [2, -1], "Expected motion velocity to be applied"
    assert result["motion"] is not None, "Motion should be assigned"
    assert "confidence" in result["object"], "Confidence score should be included"
