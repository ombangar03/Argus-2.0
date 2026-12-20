# 1. Listen to queue:preprocessor:documents.
# 2. Receive document requests.
# 3. Parse the JSON payload.
# 4. Validate it using DocumentRequest.
# 5. Pass the request to the extraction pipeline.
# 6. Acknowledge the Redis message after successful processing.

import json
import asyncio 
from uuid import uuid4

from pydantic import ValidationError
from redis.exceptions import ResponseError


from app.core.config import settings
from app.core.redis import redis_client

from app.schemas.document_request import DocumentRequest
from app.schemas.document_result import DocumentResult

from app.extractors.pdf_extractor import PDFExtractor
from app.services.download_service import download_pdf

class DocumentWorker:

    def __init__(self):
        self.stream = settings.PREPROCESSOR_STREAM
        self.group = settings.PREPROCESSOR_GROUP
        self.consumer = f"preprocessor-{uuid4().hex[:8]}"

        self.pdf_extractor = PDFExtractor()
        self.stop_event = asyncio.Event()

    async def create_consumer_group(self):
        try:
            await redis_client.xgroup_create(
                name=self.stream,
                groupname=self.group,
                id="0",
                mkstream=True,
            )
            print(f"Consumer group created: {self.group}")

        except ResponseError as error:
            if "BUSYGROUP" in str(error):
                print(f"Consumer group already exists: {self.group}")

            else:
                raise

    
    async def read_message(self):
        message = await redis_client.xreadgroup(
            groupname=self.group,
            consumername=self.consumer,
            streams={self.stream: ">"},
            count=5,
            block=5000,
        )

        return message

    def parse_message(self, message_data: dict) -> DocumentRequest:
        payload = message_data.get("payload")

        if not payload:
            raise ValueError("Redis message does not contain a payload.")

        try:
            document_data = json.loads(payload)
        except  json.JSONDecodeError as error:
            raise ValueError("Invalid JSON payload.") from error

        return DocumentRequest.model_validate(document_data)

    
    async def acknowledge_message(self, message_id: str):
        await redis_client.xack(
            self.stream,
            self.group,
            message_id,
        )

    async def process_document(self, document: DocumentRequest):

        file_bytes = await download_pdf(document.pdf_url)
        print(f"PDF downloaded: {len(file_bytes)} bytes.")

        extraction_result = await asyncio.to_thread(
            self.pdf_extractor.extract,
            file_bytes
        )

        print("PDF extraction completed.")
        print("Pages:", extraction_result.page_count)
        print("Characters:", extraction_result.char_count)


        return extraction_result

    
    async def publish_result(self, result: DocumentResult):
        payload = result.model_dump_json()

        message_id = await redis_client.xadd(
            settings.PREPROCESSOR_RESULT_STREAM,
            {"payload": payload},
        )

        print(f"Processing result published: {message_id}")

        return message_id
 

    
    async def handle_message(self, message_id: str, message_data: dict):

        try:
            document = self.parse_message(message_data)
            print(f"Processing document: {document.document_id}")

            extraction_result = await self.process_document(document)

            result = DocumentResult(
                document_id=document.document_id,
                request_id=document.request_id,
                item_hash=document.item_hash,
                status="success",
                extractor_name=extraction_result.extractor_name,
                page_count=extraction_result.page_count,
                char_count=extraction_result.char_count,
                is_scanned=extraction_result.is_scanned,
                full_text=extraction_result.full_text,
            )   

            await self.publish_result(result)

            await self.acknowledge_message(message_id)

            print(f"Document processed successfully: {document.document_id}")

            return result 

        except (ValueError, ValidationError) as error:
            print(f"Invalid document request: {error}")
            raise

        except Exception as error:
            print(f"Document processing failed: {error}")
            raise 


    async def start(self):

        await self.create_consumer_group()

        print(f"Document worker started: {self.consumer}")

        while not self.stop_event.is_set():

            try:
                message = await self.read_message()

                for stream_name, stream_message in message:

                    for message_id, message_data in stream_message:

                        try:
                            await self.handle_message(
                                message_id,
                                message_data
                            )

                        except Exception:
                            # failed message pending for recovery.
                            continue 

            except Exception as error:
                print(f"Worker error: {error}")
                await asyncio.sleep(2)

        
    async def stop(self):
        self.stop_event.set()
        print("Document worker stopping...")