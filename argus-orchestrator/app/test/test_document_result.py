
import asyncio

from app.services.document_result_service import process_document_result


async def main():

    test_payload = {
        "document_id": "6afb0ab8532bddcffeff4504",
        "request_id": "req_864ec554a1ba",
        "item_hash": "c24f8f77a0ba4c17466c8e4492115531bd2c6686b0994e75b3f8cc65e2de4c12",
        "status": "success",
        "extractor_name": "pypdf",
        "page_count": 5,
        "char_count": 12000,
        "is_scanned": False,
        "full_text": "This is a MongoDB integration test.",
        "error_message": None
    }

    result = await process_document_result(test_payload)

    print("MongoDB Update Result:")
    print(result)


if __name__ == "__main__":
    asyncio.run(main())
