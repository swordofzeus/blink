from fastapi import APIRouter
from fastapi.responses import StreamingResponse
from detections.kafka.kafka_utils import create_kafka_consumer
from detections.constants import KAFKA_OBJECT_TOPIC, KAFKA_MOTION_TOPIC,OBJECT_AND_MOTION_TOPIC

router = APIRouter()


@router.get("/motion")
async def event_motion_detections() -> StreamingResponse:
    """
    This returns a stream of json objects.

    Each JSON object contains the time, and any detected motion"""
    return StreamingResponse(create_kafka_consumer(KAFKA_MOTION_TOPIC), media_type="text/event-stream")


@router.get("/objects")
async def event_object_detections() -> StreamingResponse:
    """
    This returns a stream of json objects.

    Implement this endpoint.

    Each JSON object contains the time, and any detected objects"""
    ...
    return StreamingResponse(create_kafka_consumer(KAFKA_OBJECT_TOPIC), media_type="text/event-stream")


@router.get("/")
async def event_detections() -> StreamingResponse:
    """
    This returns a stream of json objects.

    Implement this endpoint.

    Each JSON object contains the time, and any detected motion and/or objects
    """
    return StreamingResponse(create_kafka_consumer(OBJECT_AND_MOTION_TOPIC), media_type="text/event-stream")
