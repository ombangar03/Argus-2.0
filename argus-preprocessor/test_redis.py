
import asyncio

from app.core.redis import check_redis, close_redis


async def main():
    await check_redis()
    await close_redis()


if __name__ == "__main__":
    asyncio.run(main())
