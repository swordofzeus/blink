import numpy as np
import pandas as pd
import hashlib
import time
from detections.consumer.base_consumer import BaseConsumer
from detections.constants import OBJECT_AND_MOTION_TOPIC

class TemporalConsumer(BaseConsumer):
    """
    Synchronizes motion and object detections using a temporal window.
    Assigns persistent object IDs based on bounding box similarity.
    """

    def __init__(self, kafka_topic=OBJECT_AND_MOTION_TOPIC):
        """
        Initializes the TemporalConsumer with tracking and DataFrame storage.
        """
        super().__init__(kafka_topic)
        self.time_window: int = 500  # milliseconds
        self.object_tracks: dict = {}  # Stores active objects with IDs

        self.motion_df: pd.DataFrame = pd.DataFrame(columns=["timestamp", "bounding_box", "velocity"])
        self.object_df: pd.DataFrame = pd.DataFrame(columns=["timestamp", "object_id", "object_type", "bounding_box"])

    def assign_object_id(self, obj: dict) -> str:
        """
        Finds an existing object ID if the object matches a previously tracked one,
        otherwise assigns a new persistent ID.

        Args:
            obj (dict): Object detection data containing bounding box and type.

        Returns:
            str: Persistent object ID.
        """
        obj_box = obj["bounding_box"]
        obj_type = obj["object_type"]

        best_match_id = None
        highest_iou = 0.0

        for object_id, track in self.object_tracks.items():
            if track["object_type"] != obj_type:
                continue

            iou = self.compute_iou(obj_box, track["bounding_box"])
            if iou > highest_iou:
                highest_iou = iou
                best_match_id = object_id

        if highest_iou > 0.5:  # If IoU is high enough, reuse existing ID
            self.object_tracks[best_match_id]["bounding_box"] = obj_box  # Update tracked bounding box
            return best_match_id

        # Assign a new object ID using a deterministic hash based on object type + center point
        obj_center = tuple(np.mean(obj_box, axis=0))
        new_id = f"{obj_type}-{hash(obj_center) % (10**8)}"

        self.object_tracks[new_id] = {"object_type": obj_type, "bounding_box": obj_box}
        return new_id

    def synchronize_data(self, latest_motion: list, latest_object: dict) -> dict:
        """
        Matches object detections with motion data, assigns a persistent ID,
        and returns a synchronized data structure.

        Args:
            latest_motion (list): Motion detection data within the timeframe.
            latest_object (dict): Latest detected object.

        Returns:
            dict: Synchronized data containing timestamp, motion, and object details.
        """
        if latest_object is None:
            return {"timestamp": int(time.time() * 1000), "motion": None, "object": None}

        obj_box = latest_object["bounding_box"]
        obj_timestamp = latest_object["timestamp"]

        # Ensure an object ID is always assigned
        object_id = self.assign_object_id(latest_object)
        latest_object["object_id"] = object_id

        # Filter motion data within the defined time window
        motion_candidates = self.motion_df[
            (self.motion_df["timestamp"] >= obj_timestamp - self.time_window) &
            (self.motion_df["timestamp"] <= obj_timestamp + self.time_window)
        ].copy()

        if motion_candidates.empty:
            return {"timestamp": obj_timestamp, "motion": None, "object": latest_object}

        motion_candidates["iou"] = motion_candidates["bounding_box"].apply(lambda box: self.compute_iou(obj_box, box))
        best_motion = motion_candidates.sort_values(by="iou", ascending=False).iloc[0]
        confidence = best_motion["iou"]

        if confidence < 0.1:  # Ignore weak matches
            return {"timestamp": obj_timestamp, "motion": None, "object": latest_object}

        # Assign motion-based velocity and confidence to the object
        latest_object["velocity"] = best_motion["velocity"]
        latest_object["confidence"] = confidence

        # Remove processed object and motion from DataFrames
        self.object_df = self.object_df[self.object_df["timestamp"] != obj_timestamp]
        self.motion_df = self.motion_df[self.motion_df["timestamp"] != best_motion["timestamp"]]

        return {
            "timestamp": obj_timestamp,
            "motion": best_motion.to_dict(),
            "object": latest_object,
        }
