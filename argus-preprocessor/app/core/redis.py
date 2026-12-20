import redis.asyncio as redis

from app.core.config import settings

redis_client = redis.Redis(
    host=settings.REDIS_HOST,
    port=settings.REDIS_PORT,
    db=settings.REDIS_DB,
    password=settings.REDIS_PASSWORD,
    decode_responses=True,
    socket_timeout=15,
    socket_connect_timeout=5,
    health_check_interval=30,
)


async def check_redis():
    try:
        await redis_client.ping()
        print("Redis connection successful!")

    except redis.RedisError as error:
        print(f"Redis connection failed: {error}")
        raise

async def close_redis():
    await redis_client.aclose()
    print("Redis connection closed.")