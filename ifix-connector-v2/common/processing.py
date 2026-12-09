import json
import logging
from datetime import datetime, timezone

from .events import InvalidEvent, transform


logger = logging.getLogger(__name__)


def _elapsed_ms(start, end):
    if not start or start.tzinfo is None or start.utcoffset() is None:
        return None
    return round((end - start.astimezone(timezone.utc)).total_seconds() * 1000)


def _grid_time(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def process(event, config, records, publisher):
    try:
        output = transform(event)
    except InvalidEvent as error:
        record = records.write(event, "invalid", str(error))
        logger.error(json.dumps({"event": "invalid", "record": record, "reason": str(error)}))
        return "invalid"

    record = records.write(event, "received")
    collision = records.check_topic(output.topic, output.original_equipo)
    if collision is not None:
        logger.error(json.dumps({
            "event": "topic_collision", "topic": output.topic,
            "first_equipo": collision, "other_equipo": output.original_equipo,
        }))
    logger.info(json.dumps({"event": "publication_start", "record": record, "topic": output.topic}))
    publisher(output.topic, output.payload, config)
    now = datetime.now(timezone.utc)
    logger.info(json.dumps({
        "event": "broker_ack", "record": record, "topic": output.topic,
        "enqueued_to_ack_ms": _elapsed_ms(event.enqueued_time, now),
        "event_grid_to_ack_ms": _elapsed_ms(_grid_time(output.event_grid_time), now),
        "partition_id": event.partition_id,
        "sequence_number": event.sequence_number,
    }))
    return "published"
