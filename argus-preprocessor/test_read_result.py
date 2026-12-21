
import asyncio

from app.core.config import settings
from app.core.redis import redis_client


async def main():
    try:
        print("Redis result stream:", settings.PREPROCESSOR_RESULT_STREAM)

        entries = await redis_client.xrevrange(
            name=settings.PREPROCESSOR_RESULT_STREAM,
            count=5,
        )

        if not entries:
            print("Result stream is empty!")
            return

        for message_id, fields in entries:
            print("\nRedis Message ID:", message_id)
            print("Available fields:", list(fields.keys()))

            if "payload" in fields:
                print("Payload preview:", fields["payload"][:300])

    finally:
        await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
