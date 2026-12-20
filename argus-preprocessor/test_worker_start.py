
import asyncio

from app.core.redis import redis_client
from app.workers.document_worker import DocumentWorker


async def main():
    worker = DocumentWorker()

    try:
        await worker.start()

    except asyncio.CancelledError:
        print("Worker task cancelled.")

    finally:
        await worker.stop()
        await redis_client.aclose()
        print("Redis connection closed.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Worker stopped by user.")
