import logging
import numpy as np
import time
from filterpy.kalman import KalmanFilter
from detections.consumer.base_consumer import BaseConsumer
import uuid
from detections.constants import OBJECT_AND_MOTION_TOPIC

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class KalmanTrackingConsumer(BaseConsumer):
    """
    Tracks objects using a Kalman Filter for smoother motion tracking.
    """

    def __init__(self, id_threshold=0.1, kafka_topic=OBJECT_AND_MOTION_TOPIC):
        """
        Initializes the KalmanTrackingConsumer with Kalman Filters for tracking.
        """
        super().__init__(kafka_topic)
        self.kalman_filters = {}  # Stores {object_id: KalmanFilter}
        self.object_tracks = {}  # Stores {object_id: {"position", "velocity"}}
        self.id_threshold = id_threshold  # Distance threshold for ID reassignment

        logger.info("KalmanTrackingConsumer initialized.")

    def create_kalman_filter(self, initial_position: np.ndarray) -> KalmanFilter:
        """
        Initializes a Kalman Filter for tracking an object.

        Args:
            initial_position (np.ndarray): Initial position of the object.

        Returns:
            KalmanFilter: A configured Kalman Filter instance.
        """
        kf = KalmanFilter(dim_x=4, dim_z=2)
        kf.F = np.array([[1, 0, 1, 0],
                         [0, 1, 0, 1],
                         [0, 0, 1, 0],
                         [0, 0, 0, 1]])  # State transition matrix
                                         # Models how the state (position and velocity) evolves over time.
                                         # x_new = x_old + velocity_x * Δt (assumes Δt = 1). (1 & 2)
                                         # Keep velocity constant (no acceleration). (3 & 4)
        kf.H = np.array([[1, 0, 0, 0],
                         [0, 1, 0, 0]])  # Measurement function Maps the state (position + velocity) to the measurement (position only)
        kf.P *= 1000  # Covariance matrix. Represents uncertainty in the state estimate (position and velocity).
        kf.R = np.array([[1, 0], [0, 1]])  # Measurement noise. Represents noise in sensor measurements. Measurements have independent noise.
        kf.x = np.array([[initial_position[0]], [initial_position[1]], [0], [0]])  # Initial state
        return kf

    def predict_next_position(self, object_id: str) -> np.ndarray:
        """
        Predicts the next position of an object using its Kalman Filter.

        Args:
            object_id (str): The unique ID of the object.

        Returns:
            np.ndarray: Predicted position as [x, y].
        """
        if object_id not in self.kalman_filters:
            return None
        self.kalman_filters[object_id].predict()
        return self.kalman_filters[object_id].x[:2].flatten()

    def update_filter(self, object_id: str, measured_position: np.ndarray):
        """
        Updates the Kalman Filter with a new measured position.

        Args:
            object_id (str): The unique ID of the object.
            measured_position (np.ndarray): The new measured position.
        """
        if object_id not in self.kalman_filters:
            self.kalman_filters[object_id] = self.create_kalman_filter(measured_position)
        self.kalman_filters[object_id].update(measured_position)

    def assign_object_id(self, obj_box: list, obj_type: str) -> str:
        """
        Assigns a stable object ID based on proximity and object type.

        Args:
            obj_box (list): Bounding box of the object.
            obj_type (str): Type of the object.

        Returns:
            str: Assigned unique object ID.
        """
        obj_center = np.mean(obj_box, axis=0)

        for existing_id, tracked_obj in self.object_tracks.items():
            tracked_center = np.array(tracked_obj["position"])

            if np.linalg.norm(obj_center - tracked_center) < self.id_threshold:
                return existing_id  # Reuse existing ID

        new_id = f"{obj_type}-{uuid.uuid5(uuid.NAMESPACE_DNS, str(obj_center))}"
        self.object_tracks[new_id] = {"position": obj_center, "type": obj_type}

        logger.info("Assigned new object ID: %s", new_id)
        return new_id

    def synchronize_data(self, latest_motion, latest_object):
        """
        Matches object detections with motion using Kalman Filters.
        """
        if latest_object is None:
            return {"timestamp": int(time.time() * 1000), "motion": None, "object": None}

        obj_box = latest_object["bounding_box"]
        obj_type = latest_object["object_type"]
        obj_timestamp = int(latest_object["timestamp"])
        obj_center = np.mean(obj_box, axis=0)

        object_id = self.assign_object_id(obj_box, obj_type)
        latest_object["object_id"] = object_id

        self.update_filter(object_id, obj_center)
        predicted_position = self.predict_next_position(object_id)

        if predicted_position is None:
            predicted_position = obj_center

        logging.debug(f"Total motion entries before filtering: {len(self.motion_df)}")

        self.motion_df["timestamp"] = self.motion_df["timestamp"].astype(int)

        motion_candidates = self.motion_df[
            (self.motion_df["timestamp"] >= obj_timestamp - 500) &
            (self.motion_df["timestamp"] <= obj_timestamp + 500)
        ].copy()

        logging.debug(f"Filtered motion candidates: {len(motion_candidates)}")

        if motion_candidates.empty:
            logging.info(f"No motion found for object {object_id}, setting velocity to [0, 0].")
            latest_object["velocity"] = [0, 0]
            return {"timestamp": obj_timestamp, "motion": None, "object": latest_object}

        motion_candidates = motion_candidates.dropna(subset=["bounding_box"])

        try:
            motion_candidates["iou"] = motion_candidates["bounding_box"].apply(lambda box: self.compute_iou(obj_box, box))
        except Exception as e:
            logging.error(f"Error computing IoU: {e}")
            return {"timestamp": obj_timestamp, "motion": None, "object": latest_object}

        best_motion = motion_candidates.sort_values(by="iou", ascending=False).iloc[0]
        confidence = best_motion["iou"]

        best_velocity = best_motion.get("velocity", [0, 0])

        if isinstance(best_velocity, np.ndarray):
            best_velocity = best_velocity.tolist()

        logging.info(f"Selected motion match for {object_id}: {best_motion} with IoU: {confidence}")

        if confidence >= 0.1:
            logging.info(f"Applying velocity {best_velocity} to object {object_id}")

            latest_object["velocity"] = best_velocity
            latest_object["confidence"] = confidence
            latest_object["extra"] = {"predicted_position": predicted_position.tolist()}

            self.motion_df = self.motion_df[self.motion_df["timestamp"] != best_motion["timestamp"]]
        else:
            logging.info(f"No good motion match for object {object_id}, keeping velocity [0, 0].")
            latest_object["velocity"] = [0, 0]

        self.object_df = self.object_df[self.object_df["timestamp"] != obj_timestamp]

        return {
            "timestamp": obj_timestamp,
            "motion": best_motion.to_dict() if confidence >= 0.1 else None,
            "object": latest_object
        }
