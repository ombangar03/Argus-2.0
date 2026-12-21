# 1. setup_consumer_group() — create or verify the Redis consumer group.
# 2. process_message() — validate the result and call our MongoDB service.
# 3. consume_messages() — continuously read new messages.
# 4. start() — initialize dependencies and start the worker.

import logging
import json
import asyncio

from app.platform.mongodb import check_mongodb
from app.platform.redis import check_redis

from pydantic import ValidationError

from app.schemas.document_result import DocumentResult
from app.services.document_result_service import process_document_result

from redis.exceptions import ResponseError

from app.core.config import settings
from app.platform.redis import redis_client



logger = logging.getLogger(__name__)



class DocumentResultWorker:

    def __init__(self):
        self.stream_name = settings.document_result_stream
        self.group_name = settings.document_consumer_group
        self.consumer_name = settings.document_consumer_name

        self._is_running = False
        self._stop_event = asyncio.Event()

        self.recovery_consumer_name = f"{self.consumer_name}-recovery"

        self.claim_idle_ms = settings.document_result_claim_idle_ms
        self.recovery_interval = settings.document_result_recovery_interval

        self.batch_size = 5

    async def setup_consumer_group(self):

        try:
            await redis_client.xgroup_create(
                name=self.stream_name,
                groupname=self.group_name,
                id="0",
                mkstream=True,
            )

            logger.info(
                "Document result consumer group created: %s",
                self.group_name
            )

        except ResponseError as exc:

            if "BUSYGROUP" in str(exc):
                logger.info(
                    "Document result consumer group already exists: %s",
                    self.group_name
                )
            else:
                raise


    async def process_message(self, message_id: str, message_data: dict):

        try:
            #extract payload from redis message
            payload = message_data.get("payload")

            if not payload:
                raise ValueError("Redis message does not contain payload.")

            #parse json
            document_data = json.loads(payload)

            # validate using DocumentResult schema
            result = DocumentResult.model_validate(document_data)

            response = await process_document_result(result)

            logger.info(
                "Document result processed successfully: %s",
                result.document_id
            )

            #acknowledge redis message after successfully mongodb update.
            await redis_client.xack(
                self.stream_name,
                self.group_name,
                message_id
            )

            return response

        except (ValueError, ValidationError, json.JSONDecodeError):

            logger.exception(
                "Invalid document result. Redis message ID: %s",
                message_id
            )
            raise

        except Exception:
            logger.exception(
                "Failed to process document result. Redis message ID: %s",
                message_id
            )

            raise


    async def consume_messages(self):
        logger.info(
            "Listening for document results on stream: %s",
            self.stream_name
        )

        while self._is_running and not self._stop_event.is_set():

            try:
                messages = await redis_client.xreadgroup(
                    groupname=self.group_name,
                    consumername=self.consumer_name,
                    streams={self.stream_name: ">"},
                    count=5,
                    block=5000
                )

                if not messages:
                    continue

                for stream_name, stream_messages in messages:

                    for message_id, message_data in stream_messages:
                        try:
                            await self.process_message(
                                message_id,
                                message_data
                            )

                        except Exception:
                            logger.exception(
                                "Document result processing failed: %s",
                                message_id
                            )

            except asyncio.CancelledError:
                logger.info(
                    "Document Result Worker received cancellation."
                )
                raise

            except Exception:
                logger.exception("Document result consumer error.")
                await asyncio.sleep(2)
    
    
    async def start(self):

        self._is_running = True
        self._stop_event.clear()

        logger.info("Starting Document Result Worker...")

        try:
        #check mongodb connection
            mongo_status = await check_mongodb()

            if not mongo_status:
                raise ConnectionError("MongoDB connection Failed.")

        #check redis conenction
            redis_status = await check_redis()

            if not redis_status:
                raise ConnectionError("Redis connection failed.")

            await self.setup_consumer_group()

            logger.info(
                "Document Result Worker started successfully"
            )

            await self.consume_messages()
        
        finally:
            self._is_running = False
            logger.info("Document Result Worker loop has exited.")



    def stop(self):
        logger.info("Stopping Document Result Worker gracefully....")

        self._is_running = False
        self._stop_event.set()


        