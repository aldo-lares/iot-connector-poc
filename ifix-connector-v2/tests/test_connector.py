import base64
import importlib.util
import json
import os
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from azure.core.exceptions import ResourceExistsError
from azure.eventhub import EventData

import container_app
import function_app
import preview_record
from common.config import load_config
from common.events import InputEvent, InvalidEvent, transform
from common.processing import process
from common.storage import BlobRecords


FUNCTION = function_app.app.get_functions()[0]
BODY = b'{"Equipo":"DMR-07 A","Fecha":"<marca de tiempo>","Variable1":"45.2","Variable2":3}'
CE = {"specversion": "1.0", "id": "test", "source": "test", "type": "MQTT.EventPublished"}
ENV = {
    "ALLOW_QAS_PUBLICATION": "true",
    "EventHubConnection__fullyQualifiedNamespace": "example.servicebus.windows.net",
    "EVENTHUB_NAME": "test",
    "EVENTHUB_CONSUMER_GROUP": "test",
    "RECORDS_ACCOUNT_URL": "https://example.blob.core.windows.net",
    "RECORDS_CONTAINER": "test",
    "MQTT_BROKER": "localhost",
    "MQTT_USERNAME": "test-user",
    "MQTT_PASSWORD": "test-only",
}


class EventTests(unittest.TestCase):
    def test_contract_matches_existing_connector_byte_for_byte(self):
        source = Path(__file__).resolve().parents[2] / "ifix-connector" / "connector.py"
        spec = importlib.util.spec_from_file_location("previous_connector", source)
        previous = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(previous)
        expected_topic, expected_payload = previous.transform_event(BODY.decode())
        events = [
            InputEvent(BODY),
            InputEvent(json.dumps({**CE, "data": json.loads(BODY)}).encode()),
            InputEvent(json.dumps({**CE, "data": BODY.decode()}).encode()),
            InputEvent(json.dumps({**CE, "data_base64": base64.b64encode(BODY).decode()}).encode()),
            InputEvent(BODY, {b"cloudEvents_specversion": b"1.0", b"cloudEvents_id": b"test",
                              b"cloudEvents_source": b"test", b"cloudEvents_type": b"MQTT.EventPublished"}),
            InputEvent(BODY, {"cloudEvents:specversion": "1.0", "cloudEvents:id": "test",
                              "cloudEvents:source": "test", "cloudEvents:type": "MQTT.EventPublished"}),
        ]
        for event in events:
            with self.subTest(event=event):
                result = transform(event)
                self.assertEqual((result.topic, result.payload.encode()), (expected_topic, expected_payload.encode()))
                self.assertEqual(result.original_equipo, "DMR-07 A")

    def test_invalid_inputs_are_not_published(self):
        samples = [
            InputEvent(b"\xff"), InputEvent(b"[]"), InputEvent(b"{}"),
            InputEvent(b'{"Equipo":42}'), InputEvent(b'{"Equipo":"DMR/07"}'),
            InputEvent(json.dumps({**CE, "data_base64": "??"}).encode()),
            InputEvent(json.dumps({**CE, "data": {}, "data_base64": ""}).encode()),
            InputEvent(BODY, {"cloudEvents_specversion": "1.0"}),
        ]
        for event in samples:
            with self.subTest(event=event), self.assertRaises(InvalidEvent):
                transform(event)

    def test_equipment_time_is_not_used_to_filter(self):
        for date in ("<marca de tiempo>", "otra marca", None):
            event = InputEvent(json.dumps({"Equipo": "DMR", "Fecha": date}).encode())
            output = transform(event)
            self.assertEqual(json.loads(output.payload)["Fecha"], date)

    def test_multiple_payloads_match_the_existing_contract(self):
        source = Path(__file__).resolve().parents[2] / "ifix-connector" / "connector.py"
        spec = importlib.util.spec_from_file_location("previous_connector_extra", source)
        previous = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(previous)
        samples = [
            {"Equipo": "DMR", "Variable1": 0, "Fecha": None},
            {"Equipo": "DMR-07 A", "Fecha": "x", "Variable1": "not-a-number"},
            {"Equipo": "SMR 07", "Fecha": "x", "Variable1": -3.25, "Variable2": "0"},
        ]
        for sample in samples:
            body = json.dumps(sample).encode()
            with self.subTest(sample=sample):
                result = transform(InputEvent(body))
                self.assertEqual((result.topic, result.payload), previous.transform_event(body.decode()))

    def test_event_grid_time_only_for_grid_envelope(self):
        event = InputEvent(json.dumps({**CE, "time": "2026-01-01T00:00:00Z", "data": json.loads(BODY)}).encode())
        self.assertEqual(transform(event).event_grid_time, "2026-01-01T00:00:00Z")
        event = InputEvent(json.dumps({**CE, "type": "custom", "time": "2026-01-01T00:00:00Z", "data": json.loads(BODY)}).encode())
        self.assertIsNone(transform(event).event_grid_time)


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.event = InputEvent(BODY)
        self.records = Mock()
        self.records.write.return_value = "record-id"
        self.records.check_topic.return_value = None
        self.publisher = Mock()
        self.config = Mock()

    def test_archive_collision_check_and_publication_order(self):
        calls = Mock()
        calls.attach_mock(self.records, "records")
        calls.attach_mock(self.publisher, "publisher")
        process(self.event, self.config, self.records, self.publisher)
        self.assertEqual([x[0] for x in calls.mock_calls], [
            "records.write", "records.check_topic", "publisher"
        ])
        self.assertEqual(self.records.write.call_args.args[1], "received")

    def test_invalid_is_recorded_with_reason_without_publication(self):
        with self.assertLogs("common.processing", level="ERROR"):
            self.assertEqual(process(InputEvent(b"invalid"), self.config, self.records, self.publisher), "invalid")
        self.assertEqual(self.records.write.call_args.args[1], "invalid")
        self.assertTrue(self.records.write.call_args.args[2])
        self.publisher.assert_not_called()

    def test_failed_record_does_not_publish(self):
        self.records.write.side_effect = RuntimeError("storage failure")
        with self.assertRaises(RuntimeError):
            process(self.event, self.config, self.records, self.publisher)
        self.publisher.assert_not_called()

    def test_collision_is_visible_but_does_not_suppress(self):
        self.records.check_topic.return_value = "SMR_07_A"
        with self.assertLogs("common.processing", level="ERROR") as logs:
            process(self.event, self.config, self.records, self.publisher)
        self.assertIn("topic_collision", logs.output[0])
        self.publisher.assert_called_once()

    def test_qa_gate_and_tls_storage_validation(self):
        with patch.dict(os.environ, ENV, clear=True):
            self.assertEqual(load_config().mqtt_port, 8883)
        for overrides in ({"ALLOW_QAS_PUBLICATION": "false"}, {"MQTT_PASSWORD": ""},
                          {"RECORDS_ACCOUNT_URL": "http://example.test"}):
            with patch.dict(os.environ, {**ENV, **overrides}, clear=True), self.assertRaises(ValueError):
                load_config()


class BlobRecordTests(unittest.TestCase):
    def test_invalid_record_preserves_body_reason_and_properties(self):
        service = Mock()
        blob = service.get_blob_client.return_value
        records = BlobRecords(service, "test")
        event = InputEvent(b"\xff", {b"cloudEvents_id": b"test"}, sequence_number=3, partition_id="0")
        name = records.write(event, "invalid", "invalid JSON")
        record = json.loads(blob.upload_blob.call_args.args[0])
        self.assertEqual(base64.b64decode(record["body_base64"]), b"\xff")
        self.assertEqual(record["reason"], "invalid JSON")
        self.assertEqual(record["partition_id"], "0")
        self.assertEqual(record["properties"]["type"], "map")
        self.assertTrue(name.startswith("invalid/"))

    def test_topic_collision_is_durable_and_atomic(self):
        service = Mock()
        blob = service.get_blob_client.return_value
        records = BlobRecords(service, "test")
        blob.upload_blob.side_effect = ResourceExistsError("already exists")
        blob.download_blob.return_value.readall.return_value = json.dumps({
            "topic": "devices/SMR_07_A", "original_equipo": "SMR_07_A"
        }).encode()
        self.assertEqual(records.check_topic("devices/SMR_07_A", "DMR-07 A"), "SMR_07_A")
        self.assertIsNone(records.check_topic("devices/SMR_07_A", "SMR_07_A"))

    def test_archived_event_can_be_previewed_without_publishing(self):
        service = Mock()
        blob = service.get_blob_client.return_value
        props = {b"cloudEvents_specversion": b"1.0", b"cloudEvents_id": b"test",
                 b"cloudEvents_source": b"test", b"cloudEvents_type": b"MQTT.EventPublished"}
        BlobRecords(service, "test").write(InputEvent(BODY, props), "received")
        record = json.loads(blob.upload_blob.call_args.args[0])
        result = preview_record.preview(record)
        self.assertEqual(result["topic"], "devices/SMR_07_A")
        self.assertEqual(json.loads(result["payload"])["Variable1"], 45.2)


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.context = Mock()
        self.context.partition_id = "0"
        self.event = SimpleNamespace(
            body=[BODY], properties={}, enqueued_time=None, sequence_number=1,
            offset="1", partition_key=None,
        )

    def test_container_does_not_checkpoint_before_success(self):
        p = container_app.PartitionProcessor(Mock(), Mock(), wait=Mock())
        with patch.object(container_app, "process", side_effect=[RuntimeError("broker unavailable"), "published"]) as run:
            p.on_event(self.context, self.event)
        self.assertEqual(run.call_count, 2)
        self.context.update_checkpoint.assert_called_once_with(self.event)
        p.wait.assert_called_once_with(5)

    def test_checkpoint_retry_does_not_republish(self):
        p = container_app.PartitionProcessor(Mock(), Mock(), wait=Mock())
        self.context.update_checkpoint.side_effect = [RuntimeError("storage unavailable"), None]
        with patch.object(container_app, "process", return_value="published") as run:
            p.on_event(self.context, self.event)
        run.assert_called_once()
        self.assertEqual(self.context.update_checkpoint.call_count, 2)

    def test_unexpected_error_blocks_later_checkpoint_on_partition(self):
        p = container_app.PartitionProcessor(Mock(), Mock(), wait=Mock())
        with patch.object(container_app, "process", side_effect=ValueError("unexpected")):
            with self.assertRaises(ValueError):
                p.on_event(self.context, self.event)
            with self.assertRaisesRegex(RuntimeError, "blocked"):
                p.on_event(self.context, self.event)
        self.context.update_checkpoint.assert_not_called()

    def test_function_trigger_retry_is_infinite(self):
        trigger = json.loads(FUNCTION.get_function_json())["bindings"][0]
        self.assertEqual(trigger["cardinality"], "ONE")
        self.assertEqual(FUNCTION.get_settings_dict("retry_policy")["max_retry_count"], "-1")

    def test_function_adapter_forwards_binary_metadata(self):
        event = SimpleNamespace(
            get_body=lambda: BODY, metadata={"Properties": {b"cloudEvents_id": b"test"}},
            enqueued_time=None, sequence_number=1, offset="1", partition_key=None,
        )
        service = Mock()
        service.__enter__ = Mock(return_value=service)
        service.__exit__ = Mock(return_value=False)
        with patch.object(function_app, "load_config", return_value=Mock()), \
                patch.object(function_app, "DefaultAzureCredential"), \
                patch.object(function_app, "BlobServiceClient", return_value=service), \
                patch.object(function_app, "process") as run:
            FUNCTION.get_user_function()(event)
        self.assertEqual(run.call_args.args[0].properties, event.metadata["Properties"])

    def test_empty_container_callback_does_not_checkpoint(self):
        p = container_app.PartitionProcessor(Mock(), Mock())
        p.on_event(self.context, None)
        self.context.update_checkpoint.assert_not_called()

    def test_container_accepts_actual_eventdata(self):
        p = container_app.PartitionProcessor(Mock(), Mock())
        event = EventData(BODY)
        with patch.object(container_app, "process", return_value="published") as run:
            p.on_event(self.context, event)
        self.assertEqual(run.call_args.args[0].body, BODY)
        self.context.update_checkpoint.assert_called_once_with(event)


if __name__ == "__main__":
    unittest.main()
