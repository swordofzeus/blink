import pytest
from detections.consumer.base_consumer import BaseConsumer

@pytest.mark.parametrize(
    "boxA, boxB, expected_iou",
    [
        (
            [[0, 0], [2, 2]],  # Box A
            [[1, 1], [3, 3]],  # Box B
            1 / 7  # Expected IoU = intersection area (1) / union area (7)
        ),
        (
            [[0, 0], [2, 2]],
            [[2, 2], [4, 4]],  # No overlap
            0.0
        ),
        (
            [[1, 1], [3, 3]],
            [[1, 1], [3, 3]],  # Same box
            1.0
        ),
        (
            [[0, 0], [5, 5]],
            [[1, 1], [4, 4]],  # One box inside another
            9 / 25  # Intersection (3x3) / Union (5x5)
        )
    ]
)
def test_compute_iou(dummy_consumer, boxA, boxB, expected_iou):
    """Tests the compute_iou function with different bounding box cases."""
    iou = dummy_consumer.compute_iou(boxA, boxB)
    assert round(iou, 4) == round(expected_iou, 4), f"Expected {expected_iou}, got {iou}"
