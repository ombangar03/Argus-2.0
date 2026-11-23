# Argus 2.0: Master Developer Log, Code Explanation & Task Roadmap

> **Document Purpose**: This is the living master guide and developer log for building **Argus 2.0** from scratch as a standalone project. It documents the exact architecture, line-by-line explanation of every component built so far, the engineering rationale behind every decision, and a structured checklist of all upcoming tasks.

---

## Table of Contents
1. [The Vision & Mental Model: Argus 1.0 vs Argus 2.0](#1-the-vision--mental-model-argus-10-vs-argus-20)
2. [The Complete Flow: The RSS Ingestion Vertical Slice](#2-the-complete-flow-the-rss-ingestion-vertical-slice)
3. [Deep-Dive Code Explanation: What We Have Built So Far](#3-deep-dive-code-explanation-what-we-have-built-so-far)
   - [3.1 Configuration & Settings (`app/core/config.py`)](#31-configuration--settings-appcoreconfigpy)
   - [3.2 The Data Contracts (`app/schemas/request.py`)](#32-the-data-contracts-appschemasrequestpy)
   - [3.3 The Database Platform Layer (`app/platform/mongodb.py` & `redis.py`)](#33-the-database-platform-layer-appplatformmongodbpy--redispy)
   - [3.4 The Health & Readiness Probes (`app/api/health.py`)](#34-the-health--readiness-probes-appapihealthpy)
   - [3.5 The Seeding Script (`scripts/add_rss_request.py`)](#35-the-seeding-script-scriptsadd_rss_requestpy)
   - [3.6 The Atomic Dispatcher (`app/services/request_service.py`)](#36-the-atomic-dispatcher-appservicesrequest_servicepy)
4. [Deep-Dive Explanation: What Needs to Be Built in `argus-connector`](#4-deep-dive-explanation-what-needs-to-be-built-in-argus-connector)
   - [4.1 Why RSS and How Feeds Work](#41-why-rss-and-how-feeds-work)
   - [4.2 The Critical Problem: Duplicate Articles](#42-the-critical-problem-duplicate-articles)
   - [4.3 The Deduplication Algorithm (SHA-256 Hashing)](#43-the-deduplication-algorithm-sha-256-hashing)
   - [4.4 The Asynchronous Fetcher & Parser (`app/connectors/rss/parser.py`)](#44-the-asynchronous-fetcher--parser-appconnectorsrssparserpy)
   - [4.5 The Redis Stream Consumer Worker (`app/workers/rss_worker.py`)](#45-the-redis-stream-consumer-worker-appworkersrss_workerpy)
5. [Deep-Dive Explanation: What Needs to Be Built in `argus-orchestrator` (Results & Automation)](#5-deep-dive-explanation-what-needs-to-be-built-in-argus-orchestrator-results--automation)
   - [5.1 The Idempotent Result Ingestion (`app/services/result_service.py`)](#51-the-idempotent-result-ingestion-appservicesresult_servicepy)
   - [5.2 The Result Consumer Worker (`app/workers/result_worker.py`)](#52-the-result-consumer-worker-appworkersresult_workerpy)
   - [5.3 The Continuous Request Dispatch Worker (`app/workers/request_worker.py`)](#53-the-continuous-request-dispatcher-appworkersrequest_workerpy)
   - [5.4 FastAPI Lifespan Integration (`app/main.py`)](#54-fastapi-lifespan-integration-appmainpy)
6. [Master Task Checklist & Next Steps](#6-master-task-checklist--next-steps)

---

## 1. The Vision & Mental Model: Argus 1.0 vs Argus 2.0

### What was Argus 1.0?
Argus 1.0 was a multi-repository platform for regulatory surveillance and financial intelligence (monitoring SEBI orders, MCX circulars, NSE/BSE stock movements, social media sentiment, and news). It was powerful, but complex:
- 4+ independent Git repositories (`argus-backend`, `argus-orchestrator`, `argus-connectors`, `argus-market-connectors`).
- Complex cross-dependencies, MongoDB Change Streams, and multi-tier priority queues.

### What is Argus 2.0?
Argus 2.0 has the exact same core goals, but is being built by you from the ground up as a clean, understandable, and modular system.
Instead of trying to build 20 different web scrapers and stock tickers on day one, you are building **one rock-solid vertical slice first**: **The RSS Ingestion Pipeline**.

Once this pipeline is complete:
1. You will have a working Orchestrator that manages schedules and state in MongoDB.
2. You will have a decoupled, stateless Connector that scrapes without touching the database.
3. You will have a Redis Stream bus connecting them reliably with acknowledgements and consumer groups.
4. **Adding any new scraper (Twitter, SEBI, Google News, NSE Prices) in the future will simply be copying this exact blueprint.**

---

## 2. The Complete Flow: The RSS Ingestion Vertical Slice

Here is the exact lifecycle of how a single RSS feed goes from a URL to stored, deduplicated articles in your database:

```
[1. SEED / TRIGGER]
MongoDB: rss_requests (status = "pending", url = "https://agmetalminer.com/feed/")
       │
       ▼
[2. ORCHESTRATOR DISPATCH] (app/services/request_service.py)
Orchestrator atomically claims request (status -> "processing")
Pushes task message to Redis Stream: "queue:connector:rss"
Records stream_message_id in MongoDB
       │
       ▼
[3. REDIS STREAM BUS]
Stream: queue:connector:rss
Consumer Group: "rss_connectors" (ensures load-balancing and no lost tasks)
       │
       ▼
[4. CONNECTOR CONSUMER] (argus-connector/app/workers/rss_worker.py)
Worker calls XREADGROUP and receives task: {request_id, url, platform: "rss"}
       │
       ▼
[5. HTTP FETCH & PARSE] (argus-connector/app/connectors/rss/parser.py)
httpx downloads the XML feed from the internet
feedparser extracts entries (title, link, published_date, summary)
A unique SHA-256 item_hash is computed for every article
       │
       ▼
[6. CONNECTOR RESULT EMISSION]
Worker publishes batch result to Redis Stream: "connector:rss:results"
Worker acknowledges task: XACK queue:connector:rss
       │
       ▼
[7. ORCHESTRATOR INGESTION] (argus-orchestrator/app/workers/result_worker.py)
Orchestrator reads result from "connector:rss:results"
Calls app/services/result_service.py:
  • Bulk upserts all articles into MongoDB collection: rss_items (matches on item_hash)
  • Updates parent document in rss_requests: status = "completed", items_count = N
Orchestrator acknowledges result: XACK connector:rss:results
```

---

## 3. Deep-Dive Code Explanation: What We Have Built So Far

### 3.1 Configuration & Settings (`app/core/config.py`)
```python
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    app_name: str = "argus-orchestrator"
    app_env: str = "development"
    mongo_url: str = "mongodb://localhost:27017"
    mongo_database: str = "argus"
    redis_url: str = "redis://localhost:6379/0"
    connector_stream: str = "queue:connector:rss"
    result_stream: str = "connector:rss:results"
    consumer_group: str = "orchestrator-results"
    consumer_name: str = "orchestrator-1"

    model_config = SettingsConfigDict(
        env_file=".env",
        case_sensitive=False,
        extra="ignore"
    )

settings = Settings()
```
**Why this matters**:
- By using `pydantic-settings`, environment variables from `.env` override these defaults automatically without crashing if extra keys exist (`extra="ignore"`).
- It establishes standard stream names:
  - `connector_stream` (`queue:connector:rss`): Orchestrator writes $\rightarrow$ Connector reads.
  - `result_stream` (`connector:rss:results`): Connector writes $\rightarrow$ Orchestrator reads.

---

### 3.2 The Data Contracts (`app/schemas/request.py`)
```python
from pydantic import BaseModel, Field 

class RSSRequests(BaseModel):
    request_id: str
    url: str
    platform: str = Field(default="rss")
```
**Why this matters**:
- This defines the **contract** between the Orchestrator and the Connector.
- When dispatching to Redis, we serialize this object. When the connector reads the message, it validates that these three fields exist.

---

### 3.3 The Database Platform Layer (`app/platform/mongodb.py` & `redis.py`)

#### MongoDB (`app/platform/mongodb.py`)
```python
mongo_client = AsyncIOMotorClient(settings.mongo_url)
database = mongo_client[settings.mongo_database]

rss_requests = database["rss_requests"]
rss_items = database["rss_items"]
```
- Uses **Motor** (`AsyncIOMotorClient`), the official asynchronous driver for MongoDB.
- Two collections are established:
  1. `rss_requests`: Stores the job configurations, schedule states, and audit tracking.
  2. `rss_items`: Stores the actual scraped articles.

#### Redis (`app/platform/redis.py`)
```python
redis_client = redis.from_url(
    settings.redis_url,
    decode_responses=True
)
```
- `decode_responses=True`: Ensures strings are returned from Redis rather than raw Python `bytes` (`b'...'`), saving us from having to manually call `.decode("utf-8")` on every key and value.

> [!TIP]
> **Graceful Redis Error Handling**:
> If Redis is not currently running locally, do not comment out the entire file (which causes `ImportError` in files that import `check_redis`). Instead, handle the connection failure inside `check_redis()` with a try/except returning `False`.

---

### 3.4 The Health & Readiness Probes (`app/api/health.py`)

```python
@router.get("/health")
async def health_check():
    return {"status": "ok"}

@router.get("/ready")
async def ready_check():
    mongodb_status = await check_mongodb()
    redis_status = await check_redis()
    if mongodb_status and redis_status:
        return {"status": "Ready", "mongodb": True, "redis": True}
    return JSONResponse(status_code=503, content={"status": "not_ready", ...})
```
**Why we separate `/health` and `/ready`**:
- `/health` (Liveness): Asks *"Is the FastAPI server running and answering HTTP requests?"*
- `/ready` (Readiness): Asks *"Are the external dependencies (MongoDB and Redis) reachable so this service can actually do work?"*

---

### 3.5 The Seeding Script (`scripts/add_rss_request.py`)
```python
async def seed_request():
    request_doc = {
        "request_id": f"req_{uuid.uuid4().hex[:12]}",
        "url": "https://agmetalminer.com/feed/",
        "platform": "rss",
        "status": "pending",
        "priority": "HIGH",
        "created_at": datetime.now(timezone.utc),
        "updated_at": datetime.now(timezone.utc),
    }
    result = await rss_requests.insert_one(request_doc)
```
**Why this matters**:
- Generates a unique, readable identifier (`req_a1b2c3d4e5f6`).
- Marks the initial state as `"pending"`. This is the trigger condition for the orchestrator to pick it up.

---

### 3.6 The Atomic Dispatcher (`app/services/request_service.py`)

This is one of the most critical functions in the entire platform. Let's look at why every line is written the way it is:

```python
claimed_doc = await rss_requests.find_one_and_update(
    {"status": "pending"},
    {
        "$set": {
            "status": "processing",
            "claimed_at": datetime.now(timezone.utc),
            "updated_at": datetime.now(timezone.utc)
        }
    },
    return_document=ReturnDocument.AFTER
)
```
1. **Why `find_one_and_update` instead of `find_one` then `update_one`?**
   - If two workers or two async tasks run simultaneously, a simple `find_one` followed by `update_one` causes a **race condition** where both workers find the same pending document and dispatch it twice.
   - `find_one_and_update` is executed **atomically** on the MongoDB engine. Only one worker can claim the document; the other gets `None` or the next document.

2. **Publishing to the Redis Stream**:
   ```python
   stream_message_id = await redis_client.xadd(
       settings.connector_stream,
       request_obj.model_dump()
   )
   ```
   - Pushes the dictionary `{request_id: "...", url: "...", platform: "rss"}` onto the stream `queue:connector:rss`.
   - Redis generates an ID like `1725732100000-0` (timestamp in ms + sequence number).

3. **Recording Stream Message ID for Auditing**:
   ```python
   await rss_requests.update_one(
       {"_id": claimed_doc["_id"]},
       {"$set": {"stream_message_id": stream_message_id, "updated_at": datetime.now(timezone.utc)}}
   )
   ```
   - If a message gets stuck in Redis, an engineer can look at `stream_message_id` in MongoDB and immediately find the exact entry in Redis.

4. **Error Handling & State Rollback**:
   - If a **ValidationError** occurs (e.g., bad URL), the document is marked as `"failed"` so it doesn't loop infinitely.
   - If a transient network error occurs (e.g. Redis is temporarily offline), the document status rolls back to `"pending"` so it can be re-tried when Redis returns.

---

## 4. Deep-Dive Explanation: What Needs to Be Built in `argus-connector`

### 4.1 Why RSS and How Feeds Work
RSS (Really Simple Syndication) and Atom feeds are XML-formatted web pages that publishers (news outlets, financial blogs, regulatory bodies) publish to broadcast their latest articles.
A standard feed contains:
- `<channel>` / `<feed>`: Metadata about the site.
- `<item>` / `<entry>`: Each article containing:
  - `<title>`
  - `<link>`
  - `<pubDate>` or `<updated>`
  - `<description>` or `<content>`
  - `<dc:creator>` or `<author>`

### 4.2 The Critical Problem: Duplicate Articles
Every time you fetch `https://agmetalminer.com/feed/`, the server returns the **same latest 20–50 articles**.
If your system checks this feed every 15 minutes, after 24 hours you will have downloaded the same articles 96 times!
Without deduplication, your database would be flooded with millions of identical articles.

### 4.3 The Deduplication Algorithm (SHA-256 Hashing)
To prevent duplicates permanently, we generate a deterministic SHA-256 signature for every article before it is stored:

$$\text{item\_hash} = \text{SHA256}(\text{normalized\_link} + \text{"|"} + \text{normalized\_title})$$

```python
import hashlib

def generate_item_hash(link: str, title: str) -> str:
    raw = f"{link.strip().lower()}|{title.strip().lower()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()
```
- Because URLs and titles are unique per article, the hash will always be identical.
- In MongoDB, we create a **Unique Index** on `item_hash`. This guarantees that even if a connector scrapes an article 100 times, it will only exist **once** in the database.

---

### 4.4 The Asynchronous Fetcher & Parser (`app/connectors/rss/parser.py`)

Using `httpx` (for modern async HTTP) and `feedparser`:

```python
import hashlib
from datetime import datetime, timezone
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
        "User-Agent": "ArgusSurveillanceBot/2.0 (+http://argus.internal)"
    }
    async with httpx.AsyncClient(timeout=20.0, follow_redirects=True, headers=headers) as client:
        response = await client.get(url)
        response.raise_for_status()
        content = response.text

    # feedparser reads the XML string and handles RSS 1.0, 2.0, Atom, etc.
    feed = feedparser.parse(content)
    parsed_items: List[RSSItem] = []

    for entry in feed.entries:
        title = entry.get("title", "").strip()
        link = entry.get("link", "").strip()
        if not title and not link:
            continue

        item_hash = _generate_hash(link, title)
        summary = entry.get("summary") or entry.get("description") or ""
        author = entry.get("author") or ""
        published_at = _parse_published_date(entry)

        parsed_items.append(
            RSSItem(
                item_hash=item_hash,
                title=title,
                link=link,
                published_at=published_at,
                summary=summary,
                author=author
            )
        )

    return parsed_items
```

---

### 4.5 The Redis Stream Consumer Worker (`app/workers/rss_worker.py`)

This worker continuously listens for incoming scraping tasks:

```python
import asyncio
import json
import logging
from app.core.config import settings
from app.platform.redis import redis_client
from app.connectors.rss.parser import fetch_and_parse_rss

logger = logging.getLogger(__name__)

async def run_rss_worker():
    # 1. Ensure consumer group exists
    try:
        await redis_client.xgroup_create(
            name=settings.connector_stream,
            groupname=settings.consumer_group,
            id="0",
            mkstream=True
        )
    except Exception as exc:
        if "BUSYGROUP" not in str(exc):
            logger.error(f"Consumer group error: {exc}")

    logger.info(f"RSS Worker ready and listening on {settings.connector_stream}")

    while True:
        try:
            # 2. Block until a message arrives (up to 3 seconds)
            response = await redis_client.xreadgroup(
                groupname=settings.consumer_group,
                consumername=settings.consumer_name,
                streams={settings.connector_stream: ">"},
                count=1,
                block=3000
            )

            if not response:
                await asyncio.sleep(0.5)
                continue

            for stream, messages in response:
                for msg_id, data in messages:
                    request_id = data["request_id"]
                    url = data["url"]
                    logger.info(f"Received RSS scrape job: {request_id} -> {url}")

                    try:
                        items = await fetch_and_parse_rss(url)
                        result_payload = {
                            "request_id": request_id,
                            "url": url,
                            "platform": "rss",
                            "status": "success",
                            "items_count": len(items),
                            "items": json.dumps([item.model_dump(mode="json") for item in items]),
                            "error_message": ""
                        }
                    except Exception as err:
                        logger.exception(f"Failed parsing {url}: {err}")
                        result_payload = {
                            "request_id": request_id,
                            "url": url,
                            "platform": "rss",
                            "status": "failed",
                            "items_count": 0,
                            "items": json.dumps([]),
                            "error_message": str(err)
                        }

                    # 3. Publish results back to Orchestrator's stream
                    await redis_client.xadd(settings.result_stream, result_payload)

                    # 4. Acknowledge the job was processed
                    await redis_client.xack(settings.connector_stream, settings.consumer_group, msg_id)

        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.exception(f"Worker loop exception: {exc}")
            await asyncio.sleep(2)
```

---

## 5. Deep-Dive Explanation: What Needs to Be Built in `argus-orchestrator`

### 5.1 The Idempotent Result Ingestion (`app/services/result_service.py`)

When the Orchestrator receives the batch of articles from Redis, it must store them without creating duplicates:

```python
import json
import logging
from datetime import datetime, timezone
from pymongo import UpdateOne
from app.platform.mongodb import rss_items, rss_requests

logger = logging.getLogger(__name__)

async def process_rss_result(payload: dict):
    request_id = payload.get("request_id")
    status = payload.get("status", "failed")
    error_message = payload.get("error_message", "")
    items_raw = payload.get("items", "[]")

    items = json.loads(items_raw) if isinstance(items_raw, str) else items_raw

    if status == "success" and items:
        bulk_ops = []
        now = datetime.now(timezone.utc)

        for item in items:
            item_doc = {
                **item,
                "request_id": request_id,
                "updated_at": now
            }
            # UpdateOne with upsert=True:
            # If item_hash exists, update it. If not, insert it!
            bulk_ops.append(
                UpdateOne(
                    {"item_hash": item["item_hash"]},
                    {
                        "$set": item_doc,
                        "$setOnInsert": {"created_at": now}
                    },
                    upsert=True
                )
            )

        if bulk_ops:
            write_result = await rss_items.bulk_write(bulk_ops, ordered=False)
            logger.info(
                f"Ingested {len(items)} items for {request_id}: "
                f"upserted={write_result.upserted_count}, modified={write_result.modified_count}"
            )

    # Update request state in rss_requests collection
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

---

### 5.2 The Result Consumer Worker (`app/workers/result_worker.py`)
Listens to `connector:rss:results`, processes each message with `process_rss_result`, and ACKs the message.

---

### 5.3 The Continuous Request Dispatcher (`app/workers/request_worker.py`)
```python
import asyncio
import logging
from app.services.request_service import dispatch_rss_request

logger = logging.getLogger(__name__)

async def run_request_worker(interval_seconds: int = 5):
    logger.info("Request Dispatch Worker started.")
    while True:
        try:
            dispatched = await dispatch_rss_request()
            if not dispatched:
                await asyncio.sleep(interval_seconds)
            else:
                # If a request was dispatched, check immediately for more pending work
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.exception(f"Request worker loop error: {exc}")
            await asyncio.sleep(interval_seconds)
```

---

### 5.4 FastAPI Lifespan Integration (`app/main.py`)
Instead of needing to run 3 separate terminal commands for the Orchestrator, FastAPI's `@asynccontextmanager` `lifespan` automatically spawns the background workers when FastAPI starts, and stops them gracefully when FastAPI shuts down:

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
    # Startup: start background workers
    tasks = [
        asyncio.create_task(run_request_worker()),
        asyncio.create_task(run_result_worker())
    ]
    yield
    # Shutdown: cancel background workers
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

## 6. Master Task Checklist & Next Steps

Follow these numbered tasks in order:

- [x] **Task 1**: Python 3.11 virtual environments created for Orchestrator & Connector.
- [x] **Task 2**: MongoDB connection verified and collections initialized (`rss_requests`, `rss_items`).
- [x] **Task 3**: Request schema and atomic dispatcher function (`dispatch_rss_request`) implemented.
- [x] **Task 4**: Seed script created (`add_rss_request.py`).
- [ ] **Task 5 (IMMEDIATE)**: Fix `app/platform/redis.py` in `argus-orchestrator` to gracefully catch connection errors instead of commenting out the file.
- [ ] **Task 6 (IMMEDIATE)**: Ensure Redis is running on port 6379 (via Memurai, Docker, or WSL).
- [ ] **Task 7**: Implement `app/schemas/rss.py` and `app/connectors/rss/parser.py` in `argus-connector`.
- [ ] **Task 8**: Implement `app/platform/redis.py` and `app/workers/rss_worker.py` in `argus-connector`.
- [ ] **Task 9**: Implement `app/schemas/result.py` and `app/services/result_service.py` in `argus-orchestrator`.
- [ ] **Task 10**: Implement `app/workers/result_worker.py` and `app/workers/request_worker.py` in `argus-orchestrator`.
- [ ] **Task 11**: Wire workers into `app/main.py` via FastAPI `lifespan`.
- [ ] **Task 12**: Run end-to-end verification: Seed a request, watch it flow through the connector, and verify stored articles in MongoDB `rss_items`.
