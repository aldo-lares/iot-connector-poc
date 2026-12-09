import json
import logging
import os
import threading
import uuid
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import paho.mqtt.client as mqtt

from connector import load_mqtt_config


PAGE = Path(__file__).with_name("monitor.html")


class Monitor:
    def __init__(self):
        self.lock = threading.Lock()
        self.status = "connecting"
        self.count = 0
        self.messages = deque(maxlen=100)

    def on_connect(self, client, _userdata, _flags, result):
        with self.lock:
            self.status = "subscribing" if result == 0 else "disconnected"
        if result == 0:
            subscription_result, _ = client.subscribe("devices/#", qos=1)
            if subscription_result != mqtt.MQTT_ERR_SUCCESS:
                with self.lock:
                    self.status = "disconnected"
                logging.error("MQTT subscription failed: %s", subscription_result)
        else:
            logging.error("MQTT connection rejected: %s", result)

    def on_subscribe(self, _client, _userdata, _mid, granted_qos):
        with self.lock:
            self.status = "connected" if granted_qos and all(qos != 128 for qos in granted_qos) else "disconnected"
        if self.status == "disconnected":
            logging.error("MQTT subscription was rejected")

    def on_disconnect(self, _client, _userdata, result):
        with self.lock:
            self.status = "disconnected"
        if result:
            logging.warning("MQTT disconnected: %s", result)

    def on_connect_fail(self, _client, _userdata):
        with self.lock:
            self.status = "disconnected"
        logging.warning("MQTT connection failed; retrying")

    def on_message(self, _client, _userdata, message):
        payload = message.payload[:16384].decode("utf-8", errors="replace")
        if len(message.payload) > 16384:
            payload += "\n[contenido truncado]"
        with self.lock:
            self.count += 1
            self.messages.appendleft({
                "topic": message.topic,
                "payload": payload,
                "received_at": datetime.now(timezone.utc).isoformat(),
            })

    def snapshot(self):
        with self.lock:
            return {"status": self.status, "count": self.count, "messages": list(self.messages)}


def make_handler(monitor):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            host = self.headers.get("Host", "")
            try:
                hostname = urlsplit("//" + host).hostname
            except ValueError:
                hostname = None
            if hostname not in ("localhost", "127.0.0.1"):
                self.send_error(403)
                return
            path = urlsplit(self.path).path
            if path == "/":
                content = PAGE.read_bytes()
                content_type = "text/html; charset=utf-8"
            elif path == "/api/events":
                content = json.dumps(monitor.snapshot()).encode("utf-8")
                content_type = "application/json; charset=utf-8"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, _format, *_args):
            pass

    return Handler


def main():
    logging.basicConfig(level=logging.INFO)
    config = load_mqtt_config()
    port = int(os.environ.get("MONITOR_PORT", "8080"))
    if not 1 <= port <= 65535:
        raise ValueError("MONITOR_PORT must be between 1 and 65535")
    monitor = Monitor()
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(monitor))
    client = mqtt.Client(client_id="monitor-" + uuid.uuid4().hex)
    if config["username"]:
        client.username_pw_set(config["username"], config["password"])
    if config["tls"]:
        client.tls_set(ca_certs=config["ca_cert"])
    client.on_connect = monitor.on_connect
    client.on_connect_fail = monitor.on_connect_fail
    client.on_subscribe = monitor.on_subscribe
    client.on_disconnect = monitor.on_disconnect
    client.on_message = monitor.on_message
    client.connect_async(config["broker"], config["port"], 60)
    client.loop_start()
    try:
        print("Monitor: http://127.0.0.1:%s" % port, flush=True)
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
