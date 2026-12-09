import base64
import json
import uuid
from datetime import datetime, timezone

from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient, ContentSettings


def archive_event(event, config):
    now = datetime.now(timezone.utc)
    blob_name = f"{now:%Y/%m/%d}/{uuid.uuid4().hex}.json"
    enqueued_time = event.enqueued_time
    record = {
        "body_base64": base64.b64encode(event.get_body()).decode("ascii"),
        "archived_at_utc": now.isoformat(),
        "enqueued_time": enqueued_time.isoformat() if enqueued_time else None,
        "sequence_number": event.sequence_number,
        "offset": event.offset,
        "partition_key": event.partition_key,
    }
    credential = DefaultAzureCredential(exclude_interactive_browser_credential=True)
    try:
        with BlobServiceClient(config.archive_account_url, credential=credential) as service:
            blob = service.get_blob_client(container=config.archive_container, blob=blob_name)
            blob.upload_blob(
                json.dumps(record, ensure_ascii=False).encode("utf-8"),
                overwrite=False,
                content_settings=ContentSettings(content_type="application/json"),
            )
    finally:
        credential.close()
    return blob_name
