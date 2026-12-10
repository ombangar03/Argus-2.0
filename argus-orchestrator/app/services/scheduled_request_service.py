
# import logging
# from datetime import datetime, timezone
# from typing import Any

# from pymongo.errors import DuplicateKeyError

# from app.platform.mongodb import rss_requests
# from app.services.bing_service import build_bing_rss_url

# logger = logging.getLogger(__name__)


# async def create_scheduled_rss_request(
#     unit_id: str,
#     term: str,
#     scheduled_for: float,
#     priority: str,
#     org_id: str = "",
#     search_options: dict[str, Any] | None = None,
#     source: str = "bing",
#     source_type: str = "rss",
#     source_url: str | None = None,
# ) -> dict[str, Any]:
#     """
#     Create an idempotent connector request for one scheduled occurrence.

#     The request is stored in MongoDB. The existing RequestWorker
#     will later publish it to the connector's Redis stream.
#     """
#     if not unit_id.strip():
#         raise ValueError("unit_id must not be empty")

#     if not term.strip():
#         raise ValueError("term must not be empty")

#     if not priority.strip():
#         raise ValueError("priority must not be empty")

#     # A stable timestamp representation gives retries the same request ID.
#     scheduled_timestamp = float(scheduled_for)
#     request_id = (
#         f"scheduled:{unit_id}:{scheduled_timestamp:.6f}"
#     )

#     now = datetime.now(timezone.utc)
#     options = search_options or {}
#     resolved_source = source.strip() if source and source.strip() else "bing"
#     resolved_source_type = (
#         options.get("source_type")
#         or (source_type.strip() if source_type and source_type.strip() else "rss")
#     )
#     resolved_url = source_url or options.get("url") or build_bing_rss_url(term)

#     metadata: dict[str, Any] = {
#         "query": term,
#         "topic": None,
#         "unit_id": unit_id,
#         "org_id": org_id,
#         "search_options": options,
#         "scheduled_for": scheduled_timestamp,
#     }
#     for passthrough_key in ("limit", "from_date", "to_date"):
#         if passthrough_key in options:
#             metadata[passthrough_key] = options[passthrough_key]

#     request_doc = {
#         "request_id": request_id,
#         "source": resolved_source,
#         "source_type": resolved_source_type,
#         "url": resolved_url,
#         "metadata": metadata,
#         "status": "pending",
#         "priority": priority.upper(),
#         "created_at": now,
#         "claimed_at": None,
#         "dispatched_at": None,
#         "completed_at": None,
#         "updated_at": now,
#         "stream_message_id": None,
#         "items_count": 0,
#         "new_items_count": 0,
#         "error_message": None,
#     }

#     try:
#         await rss_requests.insert_one(request_doc)

#         logger.info(
#             "Created scheduled request %s for unit %s",
#             request_id,
#             unit_id,
#         )

#         return {
#             "request_id": request_id,
#             "created": True,
#         }

#     except DuplicateKeyError:
#         # A retry may encounter a request created by an earlier attempt.
#         existing = await rss_requests.find_one(
#             {"request_id": request_id},
#             {"_id": 1, "request_id": 1},
#         )

#         if existing is None:
#             # The duplicate came from another constraint, not this request ID.
#             raise

#         logger.info(
#             "Scheduled request %s already exists; treating as a retry",
#             request_id,
#         )

#         return {
#             "request_id": request_id,
#             "created": False,
#         }
