il# Argus 2.0: System Architecture, Data Flow & Implementation Roadmap

---

## 1. Executive Summary: What is Argus?

**Argus** is an automated, real-time media and financial market intelligence and surveillance platform. Its mission is to continuously monitor external data sources, normalize incoming content, enrich it with AI classifications (sentiment, entity recognition, relevance), and deliver actionable intelligence to analyst dashboards.

### Key Capabilities
- **Multi-Source Ingestion**: Monitors news feeds, RSS channels, regulatory circulars (SEBI, MCX), social media (Twitter/X, Reddit, Telegram), and live exchange price tickers (NSE, BSE).
- **Data Normalization & Deduplication**: Normalizes disparate formats into unified document schemas with deterministic content hashing to prevent duplicates.
- **Microservice Isolation**: Decouples fragile web scrapers and external API crawlers from the persistent database using Redis Streams.
- **Strict Data Integrity**: Implements a single-writer architecture where only the orchestrator persists data to MongoDB.

---

## 2. Core Architecture & Design Philosophy

Argus 2.0 is designed as a distributed, event-driven system:

```mermaid
graph TD
    subgraph Storage & Persistence
        DB[(MongoDB\nPersistent Single Source of Truth)]
    end

    subgraph Message Broker
        Redis[(Redis 7 Streams\nJob Queues & Consumer Groups)]
    end

    subgraph Orchestration Layer
        Orch[argus-orchestrator\nFastAPI + Background Workers]
        Orch -->|ONLY Service that Writes| DB
        Orch -->|Publishes Tasks\nXADD queue:connector:rss| Redis
        Redis -->|Consumes Results\nXREADGROUP connector:rss:results| Orch
    end

    subgraph Connector Layer [Stateless & Scalable N-Replicas]
        Conn1[argus-connector Replica 1\nRSS Worker]
        Conn2[argus-connector Replica 2\nRSS Worker]
        Redis -->|Consumes Tasks\nXREADGROUP queue:connector:rss| Conn1
        Redis -->|Consumes Tasks\nXREADGROUP queue:connector:rss| Conn2
        Conn1 -->|Publishes Results\nXADD connector:rss:results| Redis
        Conn2 -->|Publishes Results\nXADD connector:rss:results| Redis
    end

    subgraph External Data Sources
        Web[External RSS Feeds / News Sites]
        Conn1 -->|HTTP GET / Parse| Web
        Conn2 -->|HTTP GET / Parse| Web
    end
```

### The Three Golden Rules

1. **Single Database Writer (`argus-orchestrator`)**:
   - Web scraping is inherently volatile. Network timeouts, Cloudflare blocks, and rate limits cause workers to fail and retry frequently.
   - If dozens of connector workers each maintained persistent MongoDB connections and executed ad-hoc writes, database lock contention, unindexed queries, and connection pool exhaustion would bring the system down.
   - Therefore, **only `argus-orchestrator` writes to MongoDB**. Connectors are completely decoupled from MongoDB.

2. **Stateless, Redis-Only Connectors (`argus-connector`)**:
   - Connectors only interact with Redis.
   - They fetch a job ticket from a Redis Stream, scrape/parse the target, push the structured result onto a result stream, and acknowledge the job.
   - Because they carry zero local state and have no direct database dependencies, you can scale them horizontally (from 1 to 50 worker containers) instantly.

3. **Redis Streams with Consumer Groups**:
   - Unlike basic Redis Pub/Sub (which loses messages if a subscriber is offline) or simple Redis Lists (which lack built-in consumer tracking), **Redis Streams** provide:
     - **Consumer Groups** (`XREADGROUP`): Distributes tasks across multiple worker instances with load balancing.
     - **Acknowledgements** (`XACK`): Guarantees that a message is only marked finished when processing succeeds.
     - **Pending Entries List (PEL)**: Allows dead-letter recovery if a worker crashes before finishing a job.

---

## 3. The Vertical Slice: End-to-End RSS Pipeline Flow

Argus 2.0 starts with a clean vertical slice: the **RSS ingestion pipeline**.

```mermaid
sequenceDiagram
    autonumber
    actor Trigger as Seed Script / API
    participant Mongo as MongoDB (rss_requests & rss_items)
    participant OrchReq as Orchestrator (request_service / worker)
    participant Redis as Redis Streams
    participant ConnWorker as Connector (rss_worker)
    participant Feed as External RSS URL (e.g. agmetalminer)
    participant OrchRes as Orchestrator (result_service / worker)

    Trigger->>Mongo: Insert request doc (url="...", status="pending")
    
    loop Polling Loop / Event Trigger
        OrchReq->>Mongo: find_one_and_update(status="pending" -> "processing")
        Mongo-->>OrchReq: Returns claimed request document
    end

    OrchReq->>Redis: XADD queue:connector:rss {request_id, url, platform: "rss"}
    OrchReq->>Mongo: update_one(stream_message_id=id)

    Redis-->>ConnWorker: XREADGROUP consumes task (stream: queue:connector:rss)
    ConnWorker->>Feed: httpx.AsyncClient.get(url)
    Feed-->>ConnWorker: Raw XML / RSS string
    ConnWorker->>ConnWorker: feedparser.parse() -> extract title, link, published_at, summary
    ConnWorker->>ConnWorker: Compute sha256 item_hash for deduplication
    ConnWorker->>Redis: XADD connector:rss:results {request_id, status: "success", items: [...]}
    ConnWorker->>Redis: XACK queue:connector:rss (group: rss_connectors)

    Redis-->>OrchRes: XREADGROUP consumes results (stream: connector:rss:results)
    OrchRes->>Mongo: bulk_write: UpdateOne(filter={item_hash}, update={$set: item}, upsert=True) -> rss_items
    OrchRes->>Mongo: update_one(request_id, {status: "completed", items_count: N, completed_at: now}) -> rss_requests
    OrchRes->>Redis: XACK connector:rss:results (group: orchestrator-results)
```

---

## 4. Current State Audit: What Exists vs. What Is Missing

### 4.1 Infrastructure State
| Component | Status | Details |
| :--- | :--- | :--- |
| **Python Environments** | ✅ Ready | Python 3.11 `venv` configured for both services with all dependencies installed. |
| **MongoDB** | ✅ Running | Running locally on `mongodb://localhost:27017` as a Windows service. |
| **Redis** | ⚠️ Offline | Connection refused on `localhost:6379`. **Must be started before running workers.** |

### 4.2 Codebase Breakdown (`argus-2.0`)

#### `argus-orchestrator`
- `app/main.py`: FastAPI server setup with `/health` and `/` endpoints. *(Needs background worker lifespan integration)*.
- `app/core/config.py`: Application settings using `pydantic-settings`.
- `app/platform/mongodb.py`: Motor AsyncIO client connecting to `rss_requests` and `rss_items`.
- `app/platform/redis.py`: Async Redis client with ping check.
- `app/schemas/request.py`: `RSSRequests` schema (`request_id`, `url`, `platform`).
- `app/services/request_service.py`: `dispatch_rss_request()` implemented with atomic claim.
- `scripts/add_rss_request.py`: Script to seed pending RSS requests into MongoDB.
- 🟡 `app/workers/request_worker.py`: **Empty** *(needs periodic dispatch loop)*.
- 🟡 `app/schemas/result.py`: **Empty** *(needs incoming result schema)*.
- 🟡 `app/services/result_service.py`: **Empty** *(needs bulk upsert into `rss_items` & request status update)*.
- 🟡 `app/workers/result_worker.py`: **Empty** *(needs Redis consumer loop for `connector:rss:results`)*.

#### `argus-connector`
- `app/core/config.py`: Stream configurations.
- `app/platform/mongodb.py`: **Empty / Not Needed** *(connectors must remain Redis-only!)*.
- 🟡 `app/platform/redis.py`: **Empty** *(needs async Redis client instance)*.
- 🟡 `app/schemas/rss.py`: **Empty** *(needs Pydantic models for parsed items and result payloads)*.
- 🟡 `app/connectors/rss/parser.py`: **Empty** *(needs HTTP fetch & feedparser extraction)*.
- 🟡 `app/connectors/rss/connector.py`: **Empty** *(needs execution coordinator)*.
- 🟡 `app/workers/rss_worker.py`: **Empty** *(needs Redis stream consumer loop)*.
- 🟡 `app/main.py`: **Empty** *(needs entrypoint to launch worker)*.

---

## 5. Step-by-Step Implementation Guide

### Phase 0: Start Redis on Windows
Redis must be running on port 6379. Choose one option:
1. **Memurai (Recommended for Windows)**: Download and install from [memurai.com](https://www.memurai.com/). It runs as a native Windows service automatically on port 6379.
2. **Docker Desktop**:
   ```bash
   docker run -d --name redis -p 6379:6379 redis:7-alpine
   ```
3. **WSL2 (Ubuntu)**:
   ```bash
   sudo apt-get install redis-server
   sudo service redis-server start
   ```

---

### Phase 1: Implement the RSS Parser in `argus-connector`

#### 1. Define Schemas (`argus-connector/app/schemas/rss.py`)
```python
from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel, Field

class RSSItem(BaseModel):
    item_hash: str = Field(..., description="Deterministic SHA256 of URL or title for deduplication")
    title: str
    link: str
    published_at: Optional[datetime] = None
    summary: Optional[str] = None
    author: Optional[str] = None

class RSSResult(BaseModel):
    request_id: str
    url: str
    platform: str = "rss"
    status: str  # "success" or "failed"
    items: List[RSSItem] = []
    error_message: Optional[str] = None
```

#### 2. Build the Parser (`argus-connector/app/connectors/rss/parser.py`)
```python
import hashlib
from datetime import datetime, timezone
import email.utils
from typing import List
import feedparser
import httpx
from app.schemas.rss import RSSItem

def _generate_hash(link: str, title: str) -> str:
    raw = f"{link.strip().lower()}|{title.strip().lower()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

def _parse_published_date(entry) -> datetime:
    if hasattr(entry, "published_parsed") and entry.published_parsed:
        return datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)
    if hasattr(entry, "updated_parsed") and entry.updated_parsed:
        return datetime(*entry.updated_parsed[:6], tzinfo=timezone.utc)
    return datetime.now(timezone.utc)

async def fetch_and_parse_rss(url: str) -> List[RSSItem]:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko)"
    }
    async with httpx.AsyncClient(timeout=20.0, follow_redirects=True, headers=headers) as client:
        response = await client.get(url)
        response.raise_for_status()
        xml_content = response.text

    feed = feedparser.parse(xml_content)
    items: List[RSSItem] = []

    for entry in feed.entries:
        title = entry.get("title", "").strip()
        link = entry.get("link", "").strip()
        if not link and not title:
            continue

        item_hash = _generate_hash(link, title)
        summary = entry.get("summary") or entry.get("description") or ""
        author = entry.get("author") or ""
        published_at = _parse_published_date(entry)

        items.append(RSSItem(
            item_hash=item_hash,
            title=title,
            link=link,
            published_at=published_at,
            summary=summary,
            author=author
        ))

    return items
```

---

### Phase 2: Build the Connector Worker in `argus-connector`

#### 1. Setup Redis Client (`argus-connector/app/platform/redis.py`)
```python
import redis.asyncio as redis
from app.core.config import settings

redis_client = redis.from_url(
    settings.redis_url,
    decode_responses=True
)
```

#### 2. Implement Worker (`argus-connector/app/workers/rss_worker.py`)
```python
import asyncio
import json
import logging
from app.core.config import settings
from app.platform.redis import redis_client
from app.connectors.rss.parser import fetch_and_parse_rss

logger = logging.getLogger(__name__)

async def init_consumer_group():
    try:
        await redis_client.xgroup_create(
            name=settings.connector_stream,
            groupname=settings.consumer_group,
            id="0",
            mkstream=True
        )
    except Exception as exc:
        if "BUSYGROUP" not in str(exc):
            logger.error(f"Error creating consumer group: {exc}")

async def run_rss_worker():
    await init_consumer_group()
    logger.info(f"RSS Worker started: listening on {settings.connector_stream}")

    while True:
        try:
            entries = await redis_client.xreadgroup(
                groupname=settings.consumer_group,
                consumername=settings.consumer_name,
                streams={settings.connector_stream: ">"},
                count=1,
                block=3000
            )

            if not entries:
                await asyncio.sleep(0.5)
                continue

            for stream_name, messages in entries:
                for msg_id, payload in messages:
                    request_id = payload["request_id"]
                    url = payload["url"]
                    logger.info(f"Processing RSS request: {request_id} ({url})")

                    try:
                        items = await fetch_and_parse_rss(url)
                        result_data = {
                            "request_id": request_id,
                            "url": url,
                            "platform": "rss",
                            "status": "success",
                            "items_count": len(items),
                            "items": json.dumps([item.model_dump(mode="json") for item in items]),
                            "error_message": ""
                        }
                    except Exception as parse_err:
                        logger.exception(f"Failed to fetch/parse {url}: {parse_err}")
                        result_data = {
                            "request_id": request_id,
                            "url": url,
                            "platform": "rss",
                            "status": "failed",
                            "items_count": 0,
                            "items": json.dumps([]),
                            "error_message": str(parse_err)
                        }

                    # Publish result back to orchestrator stream
                    await redis_client.xadd(settings.result_stream, result_data)

                    # Acknowledge task in connector stream
                    await redis_client.xack(settings.connector_stream, settings.consumer_group, msg_id)

        except asyncio.CancelledError:
            logger.info("RSS Worker shutting down.")
            break
        except Exception as exc:
            logger.exception(f"Unexpected worker loop error: {exc}")
            await asyncio.sleep(2)
```

---

### Phase 3: Orchestrator Result Ingestion

#### 1. Implement Result Service (`argus-orchestrator/app/services/result_service.py`)
```python
import json
import logging
from datetime import datetime, timezone
from pymongo import UpdateOne
from app.platform.mongodb import rss_requests, rss_items

logger = logging.getLogger(__name__)

async def process_rss_result(payload: dict):
    request_id = payload.get("request_id")
    status = payload.get("status", "failed")
    error_message = payload.get("error_message", "")
    items_raw = payload.get("items", "[]")

    try:
        items = json.loads(items_raw) if isinstance(items_raw, str) else items_raw
    except Exception:
        items = []

    if status == "success" and items:
        bulk_operations = []
        now = datetime.now(timezone.utc)
        for item in items:
            item_doc = {
                **item,
                "request_id": request_id,
                "updated_at": now
            }
            bulk_operations.append(
                UpdateOne(
                    {"item_hash": item["item_hash"]},
                    {
                        "$set": item_doc,
                        "$setOnInsert": {"created_at": now}
                    },
                    upsert=True
                )
            )

        if bulk_operations:
            write_res = await rss_items.bulk_write(bulk_operations, ordered=False)
            logger.info(
                f"Ingested {len(items)} items for request {request_id}: "
                f"upserted={write_res.upserted_count}, modified={write_res.modified_count}"
            )

    # Update the parent request document in rss_requests
    await rss_requests.update_one(
        {"request_id": request_id},
        {
            "$set": {
                "status": "completed" if status == "success" else "failed",
                "items_count": len(items),
                "error_message": error_message,
                "completed_at": datetime.now(timezone.utc),
                "updated_at": datetime.now(timezone.utc)
            }
        }
    )
```

#### 2. Implement Result Worker (`argus-orchestrator/app/workers/result_worker.py`)
```python
import asyncio
import logging
from app.core.config import settings
from app.platform.redis import redis_client
from app.services.result_service import process_rss_result

logger = logging.getLogger(__name__)

async def run_result_worker():
    try:
        await redis_client.xgroup_create(
            name=settings.result_stream,
            groupname=settings.consumer_group,
            id="0",
            mkstream=True
        )
    except Exception as exc:
        if "BUSYGROUP" not in str(exc):
            logger.error(f"Error creating result consumer group: {exc}")

    logger.info(f"Result Worker started: listening on {settings.result_stream}")

    while True:
        try:
            entries = await redis_client.xreadgroup(
                groupname=settings.consumer_group,
                consumername=settings.consumer_name,
                streams={settings.result_stream: ">"},
                count=10,
                block=3000
            )

            if not entries:
                await asyncio.sleep(0.5)
                continue

            for stream_name, messages in entries:
                for msg_id, payload in messages:
                    await process_rss_result(payload)
                    await redis_client.xack(settings.result_stream, settings.consumer_group, msg_id)

        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.exception(f"Error in result worker loop: {exc}")
            await asyncio.sleep(2)
```

---

### Phase 4: Request Worker & FastAPI Lifespan Integration

#### 1. Implement Periodic Request Dispatcher (`argus-orchestrator/app/workers/request_worker.py`)
```python
import asyncio
import logging
from app.services.request_service import dispatch_rss_request

logger = logging.getLogger(__name__)

async def run_request_worker(interval_seconds: int = 5):
    logger.info("Request Worker started.")
    while True:
        try:
            dispatched = await dispatch_rss_request()
            if not dispatched:
                await asyncio.sleep(interval_seconds)
            else:
                # If work was found, loop immediately to check for more
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.exception(f"Error in request worker loop: {exc}")
            await asyncio.sleep(interval_seconds)
```

#### 2. Connect Background Workers to FastAPI Lifespan (`argus-orchestrator/app/main.py`)
```python
import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.api.health import router as health_router
from app.core.logging import setup_logging
from app.workers.request_worker import run_request_worker
from app.workers.result_worker import run_result_worker

setup_logging()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: spawn background worker tasks
    tasks = [
        asyncio.create_task(run_request_worker()),
        asyncio.create_task(run_result_worker())
    ]
    yield
    # Shutdown: cancel background worker tasks
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

app = FastAPI(
    title="Argus Orchestrator",
    version="2.0",
    lifespan=lifespan
)

app.include_router(health_router)

@app.get("/")
async def root():
    return {"service": "argus-orchestrator", "status": "running"}
```

---

## 6. Testing & Verifying the Pipeline

Once the steps above are in place, run the end-to-end verification:

1. **Start Redis**:
   Ensure Redis is running on `localhost:6379`.
2. **Start the Orchestrator**:
   ```powershell
   cd "d:\Windows C\PyCharm\argus-2.0\Argus-2.0\argus-orchestrator"
   .\venv\Scripts\uvicorn app.main:app --reload --port 8000
   ```
3. **Start the Connector Worker**:
   ```powershell
   cd "d:\Windows C\PyCharm\argus-2.0\Argus-2.0\argus-connector"
   .\venv\Scripts\python -m app.main
   ```
4. **Seed a Request**:
   In another terminal:
   ```powershell
   cd "d:\Windows C\PyCharm\argus-2.0\Argus-2.0\argus-orchestrator"
   .\venv\Scripts\python scripts/add_rss_request.py
   ```
5. **Verify in MongoDB Compass or Mongo Shell**:
   - `argus.rss_requests`: Confirm the request transitioned from `"pending"` -> `"processing"` -> `"completed"`.
   - `argus.rss_items`: Confirm that articles from the RSS feed were inserted with unique `item_hash` identifiers.
