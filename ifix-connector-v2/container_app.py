import logging
import os
import threading

from azure.core.exceptions import AzureError
from azure.eventhub import EventHubConsumerClient
from azure.eventhub.extensions.checkpointstoreblob import BlobCheckpointStore
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient

from common.config import load_config
from common.events import InputEvent
from common.mqtt import publish
from common.processing import process
from common.storage import BlobRecords


logger = logging.getLogger(__name__)


class PartitionProcessor:
    def __init__(self, config, records, publisher=publish, wait=None):
        self.config = config
        self.records = records
        self.publisher = publisher
        self.wait = wait or threading.Event().wait
        self._inflight = set()
        self._lock = threading.Lock()

    def on_event(self, context, event):
        if event is None:
            return
        partition_id = context.partition_id
        with self._lock:
            if partition_id in self._inflight:
                raise RuntimeError(f"Partition {partition_id} blocked after an unhandled error")
            self._inflight.add(partition_id)
        incoming = InputEvent(
            body=b"".join(event.body),
            properties=event.properties,
            enqueued_time=event.enqueued_time,
            sequence_number=event.sequence_number,
            offset=event.offset,
            partition_key=event.partition_key,
            partition_id=partition_id,
        )
        processed = False
        while True:
            try:
                if not processed:
                    process(incoming, self.config, self.records, self.publisher)
                    processed = True
                context.update_checkpoint(event)
            except (AzureError, OSError, RuntimeError) as error:
                logger.error("Partition %s paused; processing/checkpoint failed: %s", partition_id, error)
                self.wait(5)
                continue
            with self._lock:
                self._inflight.remove(partition_id)
            return


def main():
    logging.basicConfig(level=logging.INFO)
    config = load_config()
    checkpoint_container = os.environ.get("CHECKPOINT_CONTAINER")
    if not checkpoint_container:
        raise ValueError("CHECKPOINT_CONTAINER must be set")
    credential = DefaultAzureCredential(exclude_interactive_browser_credential=True)
    try:
        store = BlobCheckpointStore(
            blob_account_url=config.storage_url,
            container_name=checkpoint_container,
            credential=credential,
        )
        with BlobServiceClient(config.storage_url, credential=credential) as service:
            records = BlobRecords(service, config.records_container)
            processor = PartitionProcessor(config, records)

            def on_error(context, error):
                partition = context.partition_id if context else "load-balancing"
                logger.error("Event Hubs error in %s: %s", partition, error)

            with EventHubConsumerClient(
                fully_qualified_namespace=config.eventhub_namespace,
                eventhub_name=config.eventhub_name,
                consumer_group=config.consumer_group,
                credential=credential,
                checkpoint_store=store,
            ) as consumer:
                consumer.receive(
                    on_event=processor.on_event,
                    on_error=on_error,
                    starting_position="-1",
                    prefetch=1,
                )
    finally:
        credential.close()


if __name__ == "__main__":
    main()
