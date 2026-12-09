import logging

import azure.functions as func

from archive import archive_event
from connector import InvalidEvent, load_config, publish, transform_event


logger = logging.getLogger(__name__)
app = func.FunctionApp()


def process_event(event, config, archive, publisher):
    archive_id = archive(event, config)
    try:
        topic, payload = transform_event(event.get_body())
    except InvalidEvent as error:
        logger.error("Evento inválido archivado en %s: %s", archive_id, error)
        return

    logger.info("Evento archivado en %s; iniciando publicación MQTT", archive_id)
    publisher(topic, payload, config)
    logger.info("Broker confirmó evento archivado en %s", archive_id)


@app.function_name(name="IfixConnector")
@app.event_hub_message_trigger(
    arg_name="event",
    event_hub_name="%EVENTHUB_NAME%",
    consumer_group="%EVENTHUB_CONSUMER_GROUP%",
    connection="EventHubConnection",
    cardinality="one",
)
@app.retry(
    strategy="exponential_backoff",
    max_retry_count="-1",
    minimum_interval="00:00:05",
    maximum_interval="00:01:00",
)
def ifix_connector(event: func.EventHubEvent):
    process_event(event, load_config(), archive_event, publish)
