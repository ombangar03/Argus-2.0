
import asyncio
import json

from pydantic import ValidationError

from app.core.redis import redis_client
from app.workers.document_worker import DocumentWorker


async def main():
    worker = DocumentWorker()

    await worker.create_consumer_group()

    sample_data = {
        "document_id": "doc_test456",
        "request_id": "req_test456",
        "item_hash": "test_hash_456",
        "source": "sebi",
        "source_type": "sebi_orders",
        "title": "Test SEBI Document",
        "pdf_url": "https://example.com/sample.pdf",
        "detail_url": "https://example.com/details",
        "metadata": {"date_str": "Dec 17, 2026"},
    }

    message_id = await redis_client.xadd(
        worker.stream,
        {"payload": json.dumps(sample_data)},
    )

    print("Published:", message_id)

    messages = await worker.read_message()

    for stream_name, stream_messages in messages:
        for msg_id, message_data in stream_messages:

            try:
                document = worker.parse_message(message_data)

                print("\nValidation successful!")
                print("Document ID:", document.document_id)
                print("Title:", document.title)
                print("PDF URL:", document.pdf_url)

                # Test-only acknowledgement after validation.
                await worker.acknowledge_message(msg_id)
                print("Message acknowledged:", msg_id)

            except (ValueError, ValidationError) as error:
                print("Message validation failed:", error)

    await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
