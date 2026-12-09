import base64
import binascii
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from collections.abc import Mapping


logger = logging.getLogger(__name__)


class InvalidEvent(ValueError):
    pass


@dataclass(frozen=True)
class InputEvent:
    body: bytes
    properties: Mapping | None = None
    enqueued_time: datetime | None = None
    sequence_number: int | None = None
    offset: str | int | None = None
    partition_key: str | None = None
    partition_id: str | None = None


@dataclass(frozen=True)
class OutputEvent:
    original_equipo: str
    topic: str
    payload: str
    event_grid_time: str | None


def _object(body):
    try:
        data = json.loads(body.decode("utf-8") if isinstance(body, bytes) else body)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidEvent("invalid JSON UTF-8") from error
    if not isinstance(data, dict):
        raise InvalidEvent("payload must be a JSON object")
    return data


def _binary_attributes(properties):
    attributes = {}
    for key, value in (properties or {}).items():
        if isinstance(key, bytes):
            try:
                key = key.decode("utf-8")
            except UnicodeDecodeError:
                continue
        if not isinstance(key, str):
            continue
        prefix = next((p for p in ("cloudEvents_", "cloudEvents:") if key.startswith(p)), None)
        if prefix:
            name = key[len(prefix):]
            if name in attributes:
                raise InvalidEvent("duplicate CloudEvent attribute in AMQP properties")
            if isinstance(value, bytes):
                try:
                    value = value.decode("utf-8")
                except UnicodeDecodeError as error:
                    raise InvalidEvent("invalid CloudEvent AMQP attribute") from error
            attributes[name] = value
    if attributes and (
        attributes.get("specversion") != "1.0"
        or not all(isinstance(attributes.get(k), str) and attributes[k] for k in ("id", "source", "type"))
    ):
        raise InvalidEvent("incomplete CloudEvent AMQP attributes")
    return attributes


def transform(event):
    attrs = _binary_attributes(event.properties)
    data = _object(event.body)
    if not attrs and data.get("specversion") == "1.0" and all(
        isinstance(data.get(k), str) and data[k] for k in ("id", "source", "type")
    ):
        attrs = data
        if ("data" in data) == ("data_base64" in data):
            raise InvalidEvent("CloudEvent requires exactly one of data or data_base64")
        if "data_base64" in data:
            try:
                decoded = base64.b64decode(data["data_base64"], validate=True)
            except (ValueError, TypeError, binascii.Error) as error:
                raise InvalidEvent("invalid CloudEvent data_base64") from error
            data = _object(decoded)
        elif isinstance(data["data"], dict):
            data = data["data"]
        elif isinstance(data["data"], str):
            data = _object(data["data"])
        else:
            raise InvalidEvent("CloudEvent data must be a JSON object")

    original = data.get("Equipo")
    if not isinstance(original, str) or not original.strip():
        raise InvalidEvent("Equipo must be non-empty text")
    normalized = original.replace("DMR", "SMR")
    if any(c in normalized for c in ("/", "+", "#", "\0")):
        raise InvalidEvent("Equipo contains disallowed topic characters")
    topic = "devices/" + normalized.replace(" ", "_").replace("-", "_")
    try:
        if len(topic.encode("utf-8")) > 65535:
            raise InvalidEvent("MQTT topic exceeds UTF-8 length limit")
    except UnicodeEncodeError as error:
        raise InvalidEvent("MQTT topic is not valid UTF-8") from error
    data["Equipo"] = normalized
    for key, value in data.items():
        if key not in ("Equipo", "Fecha"):
            try:
                data[key] = float(value)
            except (TypeError, ValueError):
                logger.warning("Could not convert field %r to float", key)
    grid_time = attrs.get("time") if attrs.get("type") == "MQTT.EventPublished" else None
    if not isinstance(grid_time, str):
        grid_time = None
    return OutputEvent(original, topic, json.dumps(data), grid_time)
