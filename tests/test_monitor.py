import http.client
import json
import threading
import unittest
from http.server import ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import Mock, patch

import monitor


class MonitorTests(unittest.TestCase):
    def test_subscription_and_disconnect_status(self):
        state = monitor.Monitor()
        client = Mock()
        client.subscribe.return_value = (0, 1)
        state.on_connect(client, None, None, 0)
        self.assertEqual(state.snapshot()["status"], "subscribing")
        client.subscribe.assert_called_once_with("devices/#", qos=1)
        state.on_subscribe(client, None, 1, [1])
        self.assertEqual(state.snapshot()["status"], "connected")
        state.on_disconnect(client, None, 0)
        self.assertEqual(state.snapshot()["status"], "disconnected")

    def test_rejected_subscription_is_not_connected(self):
        state = monitor.Monitor()
        with self.assertLogs(level="ERROR"):
            state.on_subscribe(None, None, 1, [128])
        self.assertEqual(state.snapshot()["status"], "disconnected")

    def test_connection_failure_is_visible(self):
        state = monitor.Monitor()
        with self.assertLogs(level="WARNING"):
            state.on_connect_fail(None, None)
        self.assertEqual(state.snapshot()["status"], "disconnected")

    def test_messages_are_bounded_and_truncated(self):
        state = monitor.Monitor()
        for i in range(101):
            state.on_message(None, None, SimpleNamespace(topic="devices/a", payload=str(i).encode()))
        snapshot = state.snapshot()
        self.assertEqual(snapshot["count"], 101)
        self.assertEqual(len(snapshot["messages"]), 100)
        self.assertEqual(snapshot["messages"][0]["payload"], "100")
        self.assertEqual(snapshot["messages"][-1]["payload"], "1")
        state.on_message(None, None, SimpleNamespace(topic="devices/a", payload=b"x" * 17000))
        self.assertTrue(state.snapshot()["messages"][0]["payload"].endswith("[contenido truncado]"))

    def test_http_endpoint_only_accepts_local_host(self):
        state = monitor.Monitor()
        server = ThreadingHTTPServer(("127.0.0.1", 0), monitor.make_handler(state))
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=3)
            connection.request("GET", "/api/events")
            response = connection.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(json.loads(response.read())["status"], "connecting")
            connection.request("GET", "/api/events", headers={"Host": "example.com"})
            response = connection.getresponse()
            self.assertEqual(response.status, 403)
            response.read()
            connection.close()
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_monitor_mqtt_configuration_does_not_require_event_hubs(self):
        with patch.dict("os.environ", {"MQTT_BROKER": "localhost"}, clear=True):
            self.assertEqual(monitor.load_mqtt_config()["broker"], "localhost")


if __name__ == "__main__":
    unittest.main()
