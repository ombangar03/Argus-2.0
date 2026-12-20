import asyncio
from app.core.config import settings
from app.core.redis import redis_client


async def main():
    try:
        pending = await redis_client.xpending_range(
            name=settings.PREPROCESSOR_STREAM,
            groupname=settings.PREPROCESSOR_GROUP,
            min="1797571813674-0",
            max="1797571813674-0",
            count=1,
        )

        print("Pending message:", pending)

    finally:
        await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(main())