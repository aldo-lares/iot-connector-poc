import azure.functions as func
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient

from common.config import load_config
from common.events import InputEvent
from common.mqtt import publish
from common.processing import process
from common.storage import BlobRecords


app = func.FunctionApp()


@app.function_name(name="IfixConnectorV2")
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
    config = load_config()
    metadata = event.metadata or {}
    properties = metadata.get("Properties", metadata.get("properties"))
    incoming = InputEvent(
        body=event.get_body(),
        properties=properties,
        enqueued_time=event.enqueued_time,
        sequence_number=event.sequence_number,
        offset=event.offset,
        partition_key=event.partition_key,
    )
    credential = DefaultAzureCredential(exclude_interactive_browser_credential=True)
    try:
        with BlobServiceClient(config.storage_url, credential=credential) as service:
            process(incoming, config, BlobRecords(service, config.records_container), publish)
    finally:
        credential.close()
