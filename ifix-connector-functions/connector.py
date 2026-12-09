import base64
import binascii
import json
import logging
import os
import threading
import uuid
from dataclasses import dataclass
from urllib.parse import urlsplit

import paho.mqtt.client as mqtt


logger = logging.getLogger(__name__)


class InvalidEvent(ValueError):
    pass


@dataclass(frozen=True)
class Config:
    archive_account_url: str
    archive_container: str
    mqtt_broker: str
    mqtt_port: int
    mqtt_username: str | None
    mqtt_password: str | None
    mqtt_ca_cert: str | None
    mqtt_client_cert: str | None
    mqtt_client_key: str | None


def load_config():
    if os.environ.get("ALLOW_QAS_PUBLICATION") != "true":
        raise ValueError("ALLOW_QAS_PUBLICATION=true is required for isolated QAS only")

    def required(name):
        value = os.environ.get(name)
        if not value:
            raise ValueError(f"{name} must be set")
        return value

    username, password = os.environ.get("MQTT_USERNAME"), os.environ.get("MQTT_PASSWORD")
    cert, key = os.environ.get("MQTT_CLIENT_CERT"), os.environ.get("MQTT_CLIENT_KEY")
    if bool(username) != bool(password) or bool(cert) != bool(key):
        raise ValueError("MQTT credentials and client certificate/key must be paired")
    if not username and not cert:
        raise ValueError("MQTT authentication is required")
    port = int(os.environ.get("MQTT_PORT", "8883"))
    if not 1 <= port <= 65535:
        raise ValueError("MQTT_PORT must be between 1 and 65535")
    archive_account_url = required("ARCHIVE_ACCOUNT_URL")
    parsed_url = urlsplit(archive_account_url)
    if (parsed_url.scheme != "https" or not parsed_url.hostname or parsed_url.username
            or parsed_url.password or parsed_url.query or parsed_url.fragment):
        raise ValueError("ARCHIVE_ACCOUNT_URL must be an HTTPS account URL without credentials")
    return Config(
        archive_account_url=archive_account_url,
        archive_container=required("ARCHIVE_CONTAINER"),
        mqtt_broker=required("MQTT_BROKER"),
        mqtt_port=port,
        mqtt_username=username,
        mqtt_password=password,
        mqtt_ca_cert=os.environ.get("MQTT_CA_CERT"),
        mqtt_client_cert=cert,
        mqtt_client_key=key,
    )


def _json_object(body):
    try:
        data = json.loads(body.decode("utf-8") if isinstance(body, bytes) else body)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidEvent("el cuerpo no es JSON UTF-8 válido") from error
    if not isinstance(data, dict):
        raise InvalidEvent("el cuerpo debe ser un objeto JSON")
    return data


def transform_event(body):
    data = _json_object(body)
    if data.get("specversion") == "1.0" and all(
        key in data for key in ("id", "source", "type")
    ):
        if ("data" in data) == ("data_base64" in data):
            raise InvalidEvent("CloudEvent debe contener data o data_base64, no ambos")
        if "data_base64" in data:
            try:
                body = base64.b64decode(data["data_base64"], validate=True)
            except (ValueError, TypeError, binascii.Error) as error:
                raise InvalidEvent("data_base64 no es base64 válido") from error
            data = _json_object(body)
        elif isinstance(data["data"], dict):
            data = data["data"]
        elif isinstance(data["data"], str):
            data = _json_object(data["data"])
        else:
            raise InvalidEvent("data debe contener un objeto JSON")

    equipo = data.get("Equipo")
    if not isinstance(equipo, str) or not equipo.strip():
        raise InvalidEvent("Equipo debe ser texto no vacío")
    equipo = equipo.replace("DMR", "SMR")
    if any(character in equipo for character in ("/", "+", "#", "\0")):
        raise InvalidEvent("Equipo contiene caracteres MQTT no permitidos")
    data["Equipo"] = equipo
    for key, value in data.items():
        if key not in ("Equipo", "Fecha"):
            try:
                data[key] = float(value)
            except (TypeError, ValueError):
                logger.warning("No se pudo convertir el campo %r a float", key)
    topic = "devices/" + equipo.replace(" ", "_").replace("-", "_")
    return topic, json.dumps(data)


def publish(topic, payload, config):
    connected = threading.Event()
    connection_result = []
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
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
        connection_result.append(reason_code)
        connected.set()

    client.on_connect = on_connect
    client.connect(config.mqtt_broker, config.mqtt_port, keepalive=60)
    client.loop_start()
    try:
        if not connected.wait(timeout=10):
            raise RuntimeError("MQTT connection was not confirmed")
        if connection_result[0].is_failure:
            raise RuntimeError(f"MQTT connection rejected: {connection_result[0]}")
        result = client.publish(topic, payload, qos=1, retain=False)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publication failed with code {result.rc}")
        result.wait_for_publish(timeout=10)
        if not result.is_published():
            raise RuntimeError("MQTT publication was not confirmed")
    finally:
        client.disconnect()
        client.loop_stop()
