
import asyncio

from app.core.redis import redis_client
from app.workers.document_worker import DocumentWorker


async def main():
    worker = DocumentWorker()

    await worker.create_consumer_group()

    # Publish a sample message
    message_id = await redis_client.xadd(
        worker.stream,
        {
            "document_id": "doc_test123",
            "pdf_url": "https://example.com/sample.pdf",
        },
    )

    print("Message published:", message_id)

    # Read the message
    messages = await worker.read_message()

    print("\nReceived messages:")
    print(messages)

    await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
