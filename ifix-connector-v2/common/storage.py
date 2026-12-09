import base64
import hashlib
import json
import math
import uuid
from collections.abc import Mapping
from datetime import datetime, timezone
from decimal import Decimal

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import ContentSettings


def _encode_property(value):
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"type": "bytes", "value": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, datetime):
        return {"type": "datetime", "value": value.isoformat()}
    if isinstance(value, uuid.UUID):
        return {"type": "uuid", "value": str(value)}
    if isinstance(value, Decimal):
        return {"type": "decimal", "value": str(value)}
    if isinstance(value, float) and not math.isfinite(value):
        return {"type": "float", "value": str(value)}
    if isinstance(value, (str, int, float, bool)) or value is None:
        return {"type": "scalar", "value": value}
    if isinstance(value, (list, tuple)):
        return {"type": "list", "value": [_encode_property(item) for item in value]}
    if isinstance(value, Mapping):
        return {"type": "map", "value": [
            {"key": _encode_property(k), "value": _encode_property(v)}
            for k, v in value.items()
        ]}
    raise TypeError(f"Unsupported Event Hubs property type: {type(value).__name__}")


class BlobRecords:
    def __init__(self, service, container):
        self.service = service
        self.container = container

    def _blob(self, name):
        return self.service.get_blob_client(container=self.container, blob=name)

    def write(self, event, status, reason=None):
        now = datetime.now(timezone.utc)
        name = f"{status}/{now:%Y/%m/%d}/{uuid.uuid4().hex}.json"
        record = {
            "status": status,
            "reason": reason,
            "recorded_at_utc": now.isoformat(),
            "body_base64": base64.b64encode(event.body).decode("ascii"),
            "properties": _encode_property(event.properties or {}),
            "enqueued_time": event.enqueued_time.isoformat() if event.enqueued_time else None,
            "sequence_number": event.sequence_number,
            "offset": event.offset,
            "partition_key": event.partition_key,
            "partition_id": event.partition_id,
        }
        self._blob(name).upload_blob(
            json.dumps(record, ensure_ascii=False).encode("utf-8"),
            overwrite=False,
            content_settings=ContentSettings(content_type="application/json"),
        )
        return name

    def check_topic(self, topic, original_equipo):
        topic_id = hashlib.sha256(topic.encode("utf-8")).hexdigest()
        blob = self._blob(f"topic-map/{topic_id}.json")
        entry = json.dumps({"topic": topic, "original_equipo": original_equipo}).encode("utf-8")
        try:
            blob.upload_blob(entry, overwrite=False)
            return None
        except ResourceExistsError:
            stored = json.loads(blob.download_blob().readall())
            if stored["topic"] != topic:
                raise RuntimeError("topic-map hash mismatch")
            return stored["original_equipo"] if stored["original_equipo"] != original_equipo else None
