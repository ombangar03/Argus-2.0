# 1. Listen to queue:preprocessor:documents.
# 2. Receive document requests.
# 3. Parse the JSON payload.
# 4. Validate it using DocumentRequest.
# 5. Pass the request to the extraction pipeline.
# 6. Acknowledge the Redis message after successful processing.

from uuid import uuid4

from redis.exceptions import ResponseError

from app.core.config import settings
from app.core.redis import redis_client


class DocumentWorker:

    def __init__(self):
        self.stream = settings.PREPROCESSOR_STREAM
        self.group = settings.PREPROCESSOR_GROUP
        self.consumer = f"preprocessor-{uuid4().hex[:8]}"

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