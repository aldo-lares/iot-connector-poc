import importlib
import json
import os
import sys
import types
import unittest
from unittest.mock import Mock, patch


azure = types.ModuleType("azure")
eventhub = types.ModuleType("azure.eventhub")
eventhub.EventHubConsumerClient = Mock()
paho = types.ModuleType("paho")
paho_mqtt = types.ModuleType("paho.mqtt")
mqtt = types.ModuleType("paho.mqtt.client")
mqtt.MQTT_ERR_SUCCESS = 0

with patch.dict(sys.modules, {
    "azure": azure,
    "azure.eventhub": eventhub,
    "paho": paho,
    "paho.mqtt": paho_mqtt,
    "paho.mqtt.client": mqtt,
}):
    connector = importlib.import_module("connector")


class ConnectorTests(unittest.TestCase):
    def test_transform_event(self):
        topic, payload = connector.transform_event(
            '{"Equipo":"DMR-1 A","Fecha":"2026-01-01","Temperatura":"23.5"}'
        )
        self.assertEqual(topic, "devices/SMR_1_A")
        self.assertEqual(json.loads(payload), {
            "Equipo": "SMR-1 A", "Fecha": "2026-01-01", "Temperatura": 23.5
        })

    def test_invalid_equipment_is_rejected(self):
        for body in ('[]', '{}', '{"Equipo":""}', '{"Equipo":"a/b"}'):
            with self.subTest(body=body), self.assertRaises(ValueError):
                connector.transform_event(body)

    def test_config_requires_secrets_and_defaults_to_tls(self):
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(ValueError):
            connector.load_config()
        with patch.dict(os.environ, {"CONN_STR": "fake", "MQTT_BROKER": "localhost"}, clear=True):
            config = connector.load_config()
            self.assertTrue(config["tls"])
            self.assertEqual(config["port"], 8883)
            self.assertEqual(config["consumer_group"], "$Default")
        with patch.dict(os.environ, {
            "CONN_STR": "fake", "MQTT_BROKER": "localhost", "MQTT_USERNAME": "user"
        }, clear=True), self.assertRaises(ValueError):
            connector.load_config()

    def test_unconfirmed_publication_interrupts_batch(self):
        event = Mock()
        event.body_as_str.return_value = '{"Equipo":"DMR-1","value":"3"}'
        context = Mock()
        client = Mock()
        client.publish.return_value.rc = 0
        client.publish.return_value.is_published.return_value = True
        connector.process_batch(client, context, [event])
        client.publish.assert_called_once()
        self.assertEqual(client.publish.call_args.kwargs["qos"], 1)
        client.publish.return_value.is_published.return_value = False
        with self.assertRaises(RuntimeError):
            connector.process_batch(client, context, [event])

        client.publish.return_value.rc = 4
        with self.assertRaises(RuntimeError):
            connector.process_batch(client, context, [event])

    def test_invalid_events_are_skipped(self):
        event = Mock()
        event.body_as_str.return_value = "not json"
        context = Mock()
        client = Mock()
        with self.assertLogs(connector.logger, level="WARNING"):
            connector.process_batch(client, context, [event])
        client.publish.assert_not_called()
    def test_main_waits_for_mqtt_and_cleans_up(self):
        client = Mock()
        client.loop_start.side_effect = lambda: client.on_connect(client, None, {}, 0)
        consumer = Mock()
        consumer.__enter__ = Mock(return_value=consumer)
        consumer.__exit__ = Mock(return_value=False)
        eventhub.EventHubConsumerClient.from_connection_string.return_value = consumer
        env = {"CONN_STR": "fake", "MQTT_BROKER": "localhost"}
        with patch.dict(os.environ, env, clear=True), patch.object(mqtt, "Client", return_value=client, create=True):
            connector.main("@latest")
        client.tls_set.assert_called_once_with(ca_certs=None)
        self.assertEqual(consumer.receive_batch.call_args.kwargs["starting_position"], "@latest")
        client.disconnect.assert_called_once()
        client.loop_stop.assert_called_once()

    def test_main_rejects_failed_mqtt_connection(self):
        client = Mock()
        client.loop_start.side_effect = lambda: client.on_connect(client, None, {}, 5)
        env = {"CONN_STR": "fake", "MQTT_BROKER": "localhost"}
        with patch.dict(os.environ, env, clear=True), patch.object(mqtt, "Client", return_value=client, create=True):
            with self.assertRaisesRegex(RuntimeError, "connection rejected"):
                connector.main("@latest")
        client.disconnect.assert_called_once()
        client.loop_stop.assert_called_once()


if __name__ == "__main__":
    unittest.main()
