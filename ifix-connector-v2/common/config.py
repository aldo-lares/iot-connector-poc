import os
from dataclasses import dataclass
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Config:
    eventhub_namespace: str
    eventhub_name: str
    consumer_group: str
    storage_url: str
    records_container: str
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
        raise ValueError("MQTT username/password and certificate/key must be paired")
    if not username and not cert:
        raise ValueError("MQTT authentication is required")
    port = int(os.environ.get("MQTT_PORT", "8883"))
    if not 1 <= port <= 65535:
        raise ValueError("MQTT_PORT must be between 1 and 65535")
    storage_url = required("RECORDS_ACCOUNT_URL")
    parsed = urlsplit(storage_url)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment):
        raise ValueError("RECORDS_ACCOUNT_URL must be an HTTPS account URL without credentials")
    return Config(
        eventhub_namespace=required("EventHubConnection__fullyQualifiedNamespace"),
        eventhub_name=required("EVENTHUB_NAME"),
        consumer_group=required("EVENTHUB_CONSUMER_GROUP"),
        storage_url=storage_url,
        records_container=required("RECORDS_CONTAINER"),
        mqtt_broker=required("MQTT_BROKER"),
        mqtt_port=port,
        mqtt_username=username,
        mqtt_password=password,
        mqtt_ca_cert=os.environ.get("MQTT_CA_CERT"),
        mqtt_client_cert=cert,
        mqtt_client_key=key,
    )
