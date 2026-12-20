
import asyncio
import json
from uuid import uuid4

from app.core.config import settings
from app.core.redis import redis_client


async def main():
    payload = {
        "document_id": f"doc_test_{uuid4().hex[:8]}",
        "request_id": "req_6bda711bd356",
        "item_hash": "ea24518056042697ee96444c3ba4727c7b75d7202dc9f6d81358a1866daaf62a",
        "source": "sebi",
        "source_type": "sebi_orders",
        "title": "Appeal No. 7168 of 2026 filed by Ravi",
        "pdf_url": "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/1795777814839.pdf",
        "detail_url": "https://www.sebi.gov.in/enforcement/orders/nov-2026/appeal-no-7168-of-2026-filed-by-ravi_105979.html",
        "published_at": "2026-11-27T00:00:00Z",
        "metadata": {
            "date_str": "Nov 27, 2026"
        }
    }

    try:
        message_id = await redis_client.xadd(
            settings.PREPROCESSOR_STREAM,
            {"payload": json.dumps(payload)}
        )

        print("Document published successfully!")
        print("Redis message ID:", message_id)
        print("Document ID:", payload["document_id"])

    finally:
        await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
