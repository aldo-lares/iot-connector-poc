import threading
import uuid

import paho.mqtt.client as mqtt


def publish(topic, payload, config):
    connected = threading.Event()
    result_codes = []
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="ifix-qas-" + uuid.uuid4().hex,
        reconnect_on_failure=False,
    )
    if config.mqtt_username:
        client.username_pw_set(config.mqtt_username, config.mqtt_password)
    client.tls_set(
        ca_certs=config.mqtt_ca_cert,
        certfile=config.mqtt_client_cert,
        keyfile=config.mqtt_client_key,
    )

    def on_connect(_client, _userdata, _flags, reason_code, _properties):
        result_codes.append(reason_code)
        connected.set()

    client.on_connect = on_connect
    client.connect(config.mqtt_broker, config.mqtt_port, keepalive=60)
    client.loop_start()
    try:
        if not connected.wait(timeout=10):
            raise RuntimeError("MQTT connection was not confirmed")
        if result_codes[0].is_failure:
            raise RuntimeError(f"MQTT connection rejected: {result_codes[0]}")
        result = client.publish(topic, payload, qos=1, retain=False)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publication failed with code {result.rc}")
        result.wait_for_publish(timeout=10)
        if not result.is_published():
            raise RuntimeError("MQTT publication was not confirmed")
    finally:
        client.disconnect()
        client.loop_stop()
