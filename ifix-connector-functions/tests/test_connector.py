import base64
import json
import os
import unittest
from unittest.mock import Mock, patch

import azure.functions as func

import archive
import connector
import function_app


BODY = b'{"Equipo":"DMR-07 A","Fecha":"<marca de tiempo>","Variable1":"45.2","Variable2":3}'
CONFIG = {
    "ALLOW_QAS_PUBLICATION": "true",
    "ARCHIVE_ACCOUNT_URL": "https://example.blob.core.windows.net",
    "ARCHIVE_CONTAINER": "test-events",
    "MQTT_BROKER": "localhost",
    "MQTT_USERNAME": "test-user",
    "MQTT_PASSWORD": "test-only",
}


class TransformTests(unittest.TestCase):
    def test_direct_and_cloudevents_preserve_contract(self):
        envelope = {"specversion": "1.0", "id": "1", "source": "test", "type": "test"}
        bodies = [
            BODY,
            json.dumps({**envelope, "data": json.loads(BODY)}).encode(),
            json.dumps({**envelope, "data": BODY.decode()}).encode(),
            json.dumps({**envelope, "data_base64": base64.b64encode(BODY).decode()}).encode(),
        ]
        for body in bodies:
            with self.subTest(body=body):
                topic, payload = connector.transform_event(body)
                self.assertEqual(topic, "devices/SMR_07_A")
                self.assertEqual(json.loads(payload), {
                    "Equipo": "SMR-07 A", "Fecha": "<marca de tiempo>",
                    "Variable1": 45.2, "Variable2": 3.0,
                })

    def test_direct_payload_with_data_field_is_not_an_envelope(self):
        topic, payload = connector.transform_event(b'{"Equipo":"DMR","data":"3"}')
        self.assertEqual(topic, "devices/SMR")
        self.assertEqual(json.loads(payload)["data"], 3.0)

    def test_unconvertible_value_is_preserved(self):
        with self.assertLogs(connector.logger, level="WARNING"):
            _, payload = connector.transform_event(b'{"Equipo":"DMR","Variable1":"x"}')
        self.assertEqual(json.loads(payload)["Variable1"], "x")

    def test_invalid_inputs_are_rejected(self):
        envelope = {"specversion": "1.0", "id": "1", "source": "test", "type": "test"}
        bodies = [
            b"\xff", '{"Equipo":"DMR"}'.encode("utf-16"), b"not-json", b"[]", b"{}", b'{"Equipo":42}',
            b'{"Equipo":"DMR/07"}', b'{"Equipo":"DMR+#"}',
            json.dumps({**envelope, "data_base64": "??"}).encode(),
            json.dumps({**envelope, "data": {}, "data_base64": ""}).encode(),
            json.dumps({**envelope, "data": []}).encode(),
        ]
        for body in bodies:
            with self.subTest(body=body), self.assertRaises(connector.InvalidEvent):
                connector.transform_event(body)


class ConfigurationTests(unittest.TestCase):
    def test_qas_opt_in_and_authentication_required(self):
        with patch.dict(os.environ, CONFIG, clear=True):
            config = connector.load_config()
            self.assertEqual(config.mqtt_port, 8883)
        for overrides in (
            {"ALLOW_QAS_PUBLICATION": "false"},
            {"MQTT_PASSWORD": ""},
            {"MQTT_USERNAME": "", "MQTT_PASSWORD": ""},
            {"MQTT_PORT": "0"},
            {"ARCHIVE_ACCOUNT_URL": "http://example.test"},
            {"ARCHIVE_ACCOUNT_URL": "https://example.test?secret=value"},
        ):
            with self.subTest(overrides=overrides):
                with patch.dict(os.environ, {**CONFIG, **overrides}, clear=True):
                    with self.assertRaises(ValueError):
                        connector.load_config()


class ProcessingTests(unittest.TestCase):
    def setUp(self):
        self.event = func.EventHubEvent(body=BODY, sequence_number=42, offset="123")
        self.config = Mock()
        self.archive = Mock(return_value="archive-id")
        self.publisher = Mock()

    def test_archive_precedes_publish(self):
        calls = Mock()
        calls.attach_mock(self.archive, "archive")
        calls.attach_mock(self.publisher, "publisher")
        function_app.process_event(self.event, self.config, self.archive, self.publisher)
        self.assertEqual([call[0] for call in calls.mock_calls], ["archive", "publisher"])
        self.assertEqual(self.publisher.call_args.args[0], "devices/SMR_07_A")

    def test_archive_failure_stops_publication(self):
        self.archive.side_effect = RuntimeError("archive unavailable")
        with self.assertRaises(RuntimeError):
            function_app.process_event(self.event, self.config, self.archive, self.publisher)
        self.publisher.assert_not_called()

    def test_invalid_event_is_archived_without_publishing(self):
        event = func.EventHubEvent(body=b"invalid")
        with self.assertLogs(function_app.logger, level="ERROR"):
            function_app.process_event(event, self.config, self.archive, self.publisher)
        self.archive.assert_called_once()
        self.publisher.assert_not_called()

    def test_publication_failure_propagates_for_retry(self):
        self.publisher.side_effect = RuntimeError("broker unavailable")
        with self.assertLogs(function_app.logger, level="INFO"):
            with self.assertRaises(RuntimeError):
                function_app.process_event(self.event, self.config, self.archive, self.publisher)
        self.archive.assert_called_once()

    def test_trigger_has_single_event_and_infinite_retry(self):
        function = function_app.app.get_functions()[0]
        binding = json.loads(function.get_function_json())
        trigger = next(item for item in binding["bindings"] if item["type"] == "eventHubTrigger")
        self.assertEqual(trigger["cardinality"], "ONE")
        retry = function.get_settings_dict("retry_policy")
        self.assertEqual(retry["strategy"], "exponential_backoff")
        self.assertEqual(retry["max_retry_count"], "-1")

    def test_archive_contains_original_bytes_and_metadata(self):
        credential = Mock()
        service = Mock()
        blob = Mock()
        service.__enter__ = Mock(return_value=service)
        service.__exit__ = Mock(return_value=False)
        service.get_blob_client.return_value = blob
        self.config.archive_account_url = "https://example.test"
        self.config.archive_container = "test-events"
        with patch.object(archive, "DefaultAzureCredential", return_value=credential), \
                patch.object(archive, "BlobServiceClient", return_value=service):
            blob_name = archive.archive_event(self.event, self.config)
        record = json.loads(blob.upload_blob.call_args.args[0])
        self.assertEqual(base64.b64decode(record["body_base64"]), BODY)
        self.assertEqual(record["sequence_number"], 42)
        self.assertEqual(record["offset"], "123")
        self.assertEqual(service.get_blob_client.call_args.kwargs["blob"], blob_name)
        credential.close.assert_called_once()


class MqttTests(unittest.TestCase):
    def test_qos_one_requires_ack_and_cleans_up(self):
        with patch.dict(os.environ, CONFIG, clear=True):
            config = connector.load_config()
        client = Mock()
        client.loop_start.side_effect = lambda: client.on_connect(
            client, None, None, Mock(is_failure=False), None
        )
        result = client.publish.return_value
        result.rc = 0
        result.is_published.return_value = True
        with patch.object(connector.mqtt, "Client", return_value=client):
            connector.publish("devices/SMR", "{}", config)
            client.publish.assert_called_with("devices/SMR", "{}", qos=1, retain=False)
            client.tls_set.assert_called_once()
            result.is_published.return_value = False
            with self.assertRaisesRegex(RuntimeError, "not confirmed"):
                connector.publish("devices/SMR", "{}", config)
        self.assertEqual(client.disconnect.call_count, 2)
        self.assertEqual(client.loop_stop.call_count, 2)

    def test_connection_rejected_without_publishing(self):
        with patch.dict(os.environ, CONFIG, clear=True):
            config = connector.load_config()
        client = Mock()
        client.loop_start.side_effect = lambda: client.on_connect(
            client, None, None, Mock(is_failure=True), None
        )
        with patch.object(connector.mqtt, "Client", return_value=client):
            with self.assertRaisesRegex(RuntimeError, "rejected"):
                connector.publish("devices/SMR", "{}", config)
        client.publish.assert_not_called()
        client.loop_stop.assert_called_once()


if __name__ == "__main__":
    unittest.main()
