import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI

from app.api.health import router as health_router
from app.core.logging import setup_logging
from app.workers.request_worker import RequestWorker
from app.workers.result_worker import ResultWorker

from app.workers.document_result_worker import DocumentResultWorker
# from app.workers.scheduler_worker import SchedulerWorker

setup_logging()

request_worker = RequestWorker(poll_interval=2.0)
result_worker = ResultWorker(block_ms=2000, batch_size=10)
document_result_worker = DocumentResultWorker()
# scheduler_worker = SchedulerWorker()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start and stop the Orchestrator background workers."""

    print("Argus Orchestrator starting up on Port 8000...")

    background_tasks = [
        asyncio.create_task(request_worker.start(), name="request-worker"),
        asyncio.create_task(result_worker.start(), name="result-worker"),
        asyncio.create_task(document_result_worker.start(), name="document-result-worker"),
        # asyncio.create_task(scheduler_worker.run(), name="scheduler-worker"),
    ]

    try:
        yield
    finally:
        print("Argus Orchestrator shutting down...")

        # Signal each worker to stop.
        request_worker.stop()
        result_worker.stop()
        document_result_worker.stop()
        # await scheduler_worker.stop()

        # Wait for the workers to finish their shutdown.
        await asyncio.gather(*background_tasks, return_exceptions=True)

        print("Argus Orchestrator shutdown complete.")



app = FastAPI(
    title="Argus Orchestrator",
    version="2.0",
    lifespan=lifespan
)

app.include_router(health_router)


@app.get("/")
async def root():
    return {
        "service": "argus-orchestrator",
        "status": "running"
    }

