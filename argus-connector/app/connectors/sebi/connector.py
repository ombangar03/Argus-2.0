import asyncio
import logging
from typing import Any, Dict, List, Optional, Tuple

from app.connectors.base import BaseConnector
from app.connectors.rss.model import CrawlResult, RSSItem
from app.connectors.sebi.client import SEBIClient
from app.connectors.sebi.models import RawListingItem
from app.connectors.sebi.parser import (
    SEBI_BASE_URL,
    extract_pdf_url_and_metadata,
    parse_listing_page,
)
from app.schemas.connector import ConnectorRequest

logger = logging.getLogger(__name__)

SEBI_CIRCULARS_DEFAULT_URL = (
    f"{SEBI_BASE_URL}/sebiweb/home/HomeAction.do?doListing=yes&sid=1&ssid=7&smid=0"
)
SEBI_ORDERS_DEFAULT_URL = (
    f"{SEBI_BASE_URL}/sebiweb/home/HomeAction.do?doListing=yes&sid=2&ssid=9&smid=0"
)

# Complete category mapping for all 11 SEBI Order categories
SEBI_ORDER_CATEGORIES: Dict[str, Tuple[str, str]] = {
    "sebi_orders": ("0", "All Enforcement Orders"),
    "sebi_order_sat": ("1", "Orders of SAT"),
    "sebi_order_chairperson": ("2", "Orders of Chairperson/Members"),
    "sebi_order_settlement_board": ("3", "Settlement Orders passed by the Board"),
    "sebi_order_settlement_court": ("146", "Settlement Orders passed by Tribunal or Court"),
    "sebi_order_rti": ("4", "Orders of AA under the RTI Act"),
    "sebi_order_corporatisation": ("5", "Orders of Corporatisation / Demutualisation Scheme"),
    "sebi_order_ao": ("6", "Orders of AO"),
    "sebi_order_courts": ("7", "Orders of Courts"),
    "sebi_order_special_courts": ("77", "Orders of Special Courts"),
    "sebi_order_ed_cgm": ("133", "Orders of ED / CGM (Quasi-Judicial Authorities)"),
    "sebi_order_reg30a": ("138", "Orders under Regulation 30A"),
}


class SEBIConnector(BaseConnector):
    """
    Connector for scraping SEBI Circulars and all 11 SEBI Order categories.
    Performs a two-step crawl:
    1. Scrapes listing page table (table#sample_1).
    2. Resolves each item's detail page asynchronously to extract canonical PDF URLs.
    """

    def __init__(self, client: Optional[SEBIClient] = None, concurrency: int = 5):
        self.client = client or SEBIClient()
        self.semaphore = asyncio.Semaphore(concurrency)

    def _build_listing_url(self, request: ConnectorRequest) -> str:
        if request.source_url:
            return request.source_url

        if request.source_type in ("sebi_circular", "sebi_circulars"):
            return SEBI_CIRCULARS_DEFAULT_URL

        order_meta = SEBI_ORDER_CATEGORIES.get(request.source_type)
        if order_meta:
            smid, _ = order_meta
            return f"{SEBI_BASE_URL}/sebiweb/home/HomeAction.do?doListing=yes&sid=2&ssid=9&smid={smid}"

        return SEBI_ORDERS_DEFAULT_URL

    async def _resolve_pdf(self, detail_url: str) -> Dict[str, Any]:
        async with self.semaphore:
            try:
                html = await self.client.fetch_html(detail_url)
                return extract_pdf_url_and_metadata(html, detail_url)
            except Exception as exc:
                logger.warning("Detail page resolution failed for '%s': %s", detail_url, exc)
                return {"pdf_url": None, "detail_url": detail_url, "error": str(exc)}

    async def fetch(self, request: ConnectorRequest) -> CrawlResult:
        target_url = self._build_listing_url(request)
        limit = None
        if request.metadata and "limit" in request.metadata:
            try:
                limit = int(request.metadata["limit"])
            except (ValueError, TypeError):
                limit = None

        logger.info(
            "Starting SEBI crawl [request_id=%s, type=%s, url=%s, limit=%s]",
            request.request_id,
            request.source_type,
            target_url,
            limit,
        )

        try:
            listing_html = await self.client.fetch_html(target_url)
            raw_items: List[RawListingItem] = parse_listing_page(listing_html, target_url)
        except Exception as exc:
            logger.error("Failed to fetch/parse SEBI listing page '%s': %s", target_url, exc)
            return CrawlResult(
                request_id=request.request_id,
                source=request.source,
                source_type=request.source_type,
                items=[],
                status="failed",
                error_message=f"Listing page crawl failed: {exc}",
                item_count=0,
            )

        if limit and limit > 0:
            raw_items = raw_items[:limit]

        # Resolve detail pages concurrently
        tasks = [self._resolve_pdf(item.detail_url) for item in raw_items]
        resolved_details = await asyncio.gather(*tasks)

        items: List[RSSItem] = []
        for raw_item, detail_meta in zip(raw_items, resolved_details):
            pdf_url = detail_meta.get("pdf_url")
            final_link = pdf_url if pdf_url else raw_item.detail_url

            merged_meta = (request.metadata or {}).copy()
            merged_meta.update(detail_meta)
            merged_meta["raw_date"] = raw_item.date_str

            order_info = SEBI_ORDER_CATEGORIES.get(request.source_type)
            if order_info:
                merged_meta["category_name"] = order_info[1]

            rss_item = RSSItem(
                request_id=request.request_id,
                source=request.source,
                source_type=request.source_type or "sebi_circulars",
                title=raw_item.title,
                link=final_link,
                description=raw_item.title,
                subject=raw_item.title,
                published_at=raw_item.published_at,
                metadata=merged_meta,
            )
            items.append(rss_item)

        logger.info(
            "SEBI crawl completed [request_id=%s, items_extracted=%d]",
            request.request_id,
            len(items),
        )

        return CrawlResult(
            request_id=request.request_id,
            source=request.source,
            source_type=request.source_type,
            status="success",
            item_count=len(items),
            items=items,
        )
