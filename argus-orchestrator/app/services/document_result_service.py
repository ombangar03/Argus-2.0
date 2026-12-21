import logging

from datetime import datetime, timezone
from typing import Union

from app.platform.mongodb import rss_items
from app.schemas.document_result import DocumentResult

logger = logging.getLogger(__name__)

async def process_document_result(
    result_payload: Union[DocumentResult, dict]
) -> dict:
    #validate incoming payload
    if isinstance(result_payload, dict):
        result = DocumentResult.model_validate(result_payload)
    else:
        result = result_payload

    now = datetime.now(timezone.utc)

    update_data = {
        "document_id": result.document_id,
        "extraction_status": result.status,
        "extractor_name": result.extractor_name,
        "page_count": result.page_count,
        "char_count": result.char_count,
        "is_scanned": result.is_scanned,
        "full_text": result.full_text,
        "extraction_error": result.error_message,
        "processed_at": result.processed_at,
        "updated_at": now
    }

    update_result = await rss_items.update_one(
        {
            "item_hash": result.item_hash,
            "request_id": result.request_id,
        },
        {
            "$set": update_data
        }
    )

    if update_result.matched_count == 0:
        logger. error(
            "RSS article not found for item_hash: %s",
            result.item_hash
        )

        raise ValueError(
            "Document result saved successfully. document_id=%s status=%s",
            result.document_id,
            result.status,
        )

    logger.info(
        "Document result saved successfully. document_id=%s status=%s",
        result.document_id,
        result.status
    )

    return {
        "document_id": result.document_id,
        "item_hash": result.item_hash,
        "status": result.status,
        "update": True
    }