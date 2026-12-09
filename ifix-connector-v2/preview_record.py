import argparse
import base64
import json
import uuid
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from common.events import InputEvent, InvalidEvent, transform


def decode_property(item):
    kind, value = item["type"], item["value"]
    if kind == "bytes":
        return base64.b64decode(value, validate=True)
    if kind == "datetime":
        return datetime.fromisoformat(value)
    if kind == "uuid":
        return uuid.UUID(value)
    if kind == "decimal":
        return Decimal(value)
    if kind == "float":
        return float(value)
    if kind == "scalar":
        return value
    if kind == "list":
        return [decode_property(part) for part in value]
    if kind == "map":
        return {decode_property(part["key"]): decode_property(part["value"]) for part in value}
    raise ValueError(f"Unknown property type: {kind}")


def preview(record):
    event = InputEvent(
        body=base64.b64decode(record["body_base64"], validate=True),
        properties=decode_property(record["properties"]),
    )
    result = transform(event)
    return {"topic": result.topic, "payload": result.payload}


def main():
    parser = argparse.ArgumentParser(description="Preview an archived QAS event; never publishes.")
    parser.add_argument("record", type=Path)
    args = parser.parse_args()
    record = json.loads(args.record.read_text(encoding="utf-8"))
    try:
        result = preview(record)
    except InvalidEvent as error:
        parser.exit(1, f"Archived event remains invalid: {error}\n")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
