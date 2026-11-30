"""
Seed pending SEBI Circulars and SEBI Orders crawl requests into MongoDB `rss_requests`.

Usage (from argus-orchestrator directory):
    python -m scripts.seed_sebi_requests
    python -m scripts.seed_sebi_requests --limit 5
    python -m scripts.seed_sebi_requests --limit 0   # fetch all items on Page 1
"""
import argparse
import asyncio
import logging
import uuid
from datetime import datetime, timezone
from typing import Optional

from pymongo.errors import DuplicateKeyError

from app.core.logging import setup_logging
from app.platform.mongodb import rss_requests
from app.services.result_service import ensure_indexes

logger = logging.getLogger(__name__)

SEBI_TARGETS = [
    {
        "source": "sebi",
        "source_type": "sebi_circulars",
        "url": "https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=1&ssid=7&smid=0",
        "priority": "HIGH",
    },
    {
        "source": "sebi",
        "source_type": "sebi_orders",
        "url": "https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=2&ssid=9&smid=0",
        "priority": "HIGH",
    },
]


async def seed_sebi_requests(limit: Optional[int] = 3) -> dict:
    """
    Insert pending `sebi_circulars` and `sebi_orders` requests into `rss_requests`.

    Uses `active_query_key` + MongoDB partial unique index so re-running never
    queues duplicate active (`pending` or `processing`) requests.
    """
    await ensure_indexes()

    created_count = 0
    skipped_count = 0
    metadata = {"limit": limit} if limit and limit > 0 else {}

    for target in SEBI_TARGETS:
        source = target["source"]
        source_type = target["source_type"]
        active_query_key = f"{source}:{source_type}"

        existing = await rss_requests.find_one(
            {
                "active_query_key": active_query_key,
                "status": {"$in": ["pending", "processing"]},
            }
        )
        if existing:
            logger.info(
                "Skipping '%s' — active request '%s' already exists (%s).",
                active_query_key,
                existing.get("request_id"),
                existing.get("status"),
            )
            skipped_count += 1
            continue

        now = datetime.now(timezone.utc)
        request_doc = {
            "request_id": f"req_{uuid.uuid4().hex[:12]}",
            "source": source,
            "source_type": source_type,
            "active_query_key": active_query_key,
            "url": target["url"],
            "metadata": metadata,
            "status": "pending",
            "priority": target["priority"],
            "created_at": now,
            "claimed_at": None,
            "dispatched_at": None,
            "completed_at": None,
            "updated_at": now,
            "stream_message_id": None,
            "items_count": 0,
            "new_items_count": 0,
            "error_message": None,
        }

        try:
            await rss_requests.insert_one(request_doc)
            created_count += 1
            logger.info(
                "Seeded pending SEBI request %s (%s, limit=%s)",
                request_doc["request_id"],
                source_type,
                limit if limit and limit > 0 else "all",
            )
        except DuplicateKeyError:
            skipped_count += 1
            logger.info(
                "Skipping '%s' — concurrent active request already exists.",
                active_query_key,
            )

    return {"created": created_count, "skipped": skipped_count}


if __name__ == "__main__":
    setup_logging()
    parser = argparse.ArgumentParser(description="Seed SEBI crawl requests into MongoDB.")
    parser.add_argument(
        "--limit",
        type=int,
        default=3,
        help="Max items per SEBI listing page (default: 3; use 0 for all Page 1 items).",
    )
    args = parser.parse_args()

    summary = asyncio.run(seed_sebi_requests(limit=args.limit))
    print(f"SEBI seed complete: {summary}")
