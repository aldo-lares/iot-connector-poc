import json
import logging
import os
import threading
import uuid

from azure.eventhub import EventHubConsumerClient
import paho.mqtt.client as mqtt


logger = logging.getLogger(__name__)


def load_mqtt_config():
    broker = os.environ.get("MQTT_BROKER")
    if not broker:
        raise ValueError("MQTT_BROKER must be set")

    tls_value = os.environ.get("MQTT_TLS", "true").lower()
    if tls_value not in ("true", "false"):
        raise ValueError("MQTT_TLS must be true or false")
    username = os.environ.get("MQTT_USERNAME")
    password = os.environ.get("MQTT_PASSWORD")
    if bool(username) != bool(password):
        raise ValueError("MQTT_USERNAME and MQTT_PASSWORD must be set together")
    ca_cert = os.environ.get("MQTT_CA_CERT")
    if ca_cert and tls_value == "false":
        raise ValueError("MQTT_CA_CERT requires MQTT_TLS=true")

    port = int(os.environ.get("MQTT_PORT", "8883"))
    if not 1 <= port <= 65535:
        raise ValueError("MQTT_PORT must be between 1 and 65535")
    return {
        "broker": broker,
        "port": port,
        "tls": tls_value == "true",
        "ca_cert": ca_cert,
        "username": username,
        "password": password,
    }


def load_config():
    connection_string = os.environ.get("CONN_STR")
    if not connection_string:
        raise ValueError("CONN_STR must be set")
    config = load_mqtt_config()
    config["connection_string"] = connection_string
    config["consumer_group"] = os.environ.get("CONSUMER_GROUP", "$Default")
    return config


def transform_event(body):
    data = json.loads(body)
    if not isinstance(data, dict):
        raise ValueError("event must be a JSON object")
    equipo = data.get("Equipo")
    if not isinstance(equipo, str) or not equipo.strip():
        raise ValueError("event must contain a non-empty Equipo")
    equipo = equipo.replace("DMR", "SMR")
    if any(character in equipo for character in ("/", "+", "#", "\0")):
        raise ValueError("Equipo contains invalid MQTT topic characters")
    data["Equipo"] = equipo
    for key, value in data.items():
        if key not in ("Equipo", "Fecha"):
            try:
                data[key] = float(value)
            except (TypeError, ValueError):
                logger.warning("Could not convert field %r to float", key)
    topic = "devices/" + equipo.replace(" ", "_").replace("-", "_")
    return topic, json.dumps(data)


def process_batch(mqtt_client, _partition_context, events):
    for event in events:
        try:
            topic, payload = transform_event(event.body_as_str())
        except (json.JSONDecodeError, ValueError) as error:
            logger.warning("Skipping invalid event: %s", error)
            continue
        result = mqtt_client.publish(topic, payload, qos=1)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError("MQTT publication failed with code %s" % result.rc)
        result.wait_for_publish(timeout=10)
        if not result.is_published():
            raise RuntimeError("MQTT publication was not confirmed")


def main(starting_position):
    logging.basicConfig(level=logging.INFO)
    config = load_config()
    mqtt_client = mqtt.Client(client_id="ifix-" + uuid.uuid4().hex)
    if config["username"]:
        mqtt_client.username_pw_set(config["username"], config["password"])
    if config["tls"]:
        mqtt_client.tls_set(ca_certs=config["ca_cert"])
    connected = threading.Event()
    connection_result = []

    def on_connect(_client, _userdata, _flags, result):
        connection_result.append(result)
        connected.set()

    mqtt_client.on_connect = on_connect
    mqtt_client.connect(config["broker"], config["port"], 60)
    mqtt_client.loop_start()
    try:
        if not connected.wait(timeout=10):
            raise RuntimeError("MQTT connection was not confirmed")
        if connection_result[0] != 0:
            raise RuntimeError("MQTT connection rejected with code %s" % connection_result[0])
        consumer = EventHubConsumerClient.from_connection_string(
            conn_str=config["connection_string"],
            consumer_group=config["consumer_group"],
        )
        with consumer:
            consumer.receive_batch(
                on_event_batch=lambda context, events: process_batch(
                    mqtt_client, context, events
                ),
                starting_position=starting_position,
            )
    finally:
        mqtt_client.disconnect()
        mqtt_client.loop_stop()
