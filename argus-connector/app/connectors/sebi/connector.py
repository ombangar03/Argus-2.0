import logging
import asyncio
from typing import List, Optional, Dict
from app.connectors.base import BaseConnector
from app.schemas.connector import ConnectorRequest
from app.connectors.rss.model import CrawlResult, RSSItem
from app.connectors.sebi.client import SEBIClient
from app.connectors.sebi.parser import (
    parse_listing_page,
    extract_pdf_url_and_metadata,
    parse_sebi_date,
    SEBI_BASE_URL,
)

logger = logging.getLogger(__name__)

# Category mapping for SEBI Orders: source_type -> (smid, category_name)
SEBI_ORDER_CATEGORIES: Dict[str, tuple[str, str]] = {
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
    def __init__(self, client: Optional[SEBIClient] = None, concurrency: int = 5):
        self.client = client or SEBIClient()
        self.semaphore = asyncio.Semaphore(concurrency)

    def _build_listing_url(self, source_type: str) -> str:
        if source_type in ("sebi_circular", "sebi_circulars"):
            return f"{SEBI_BASE_URL}/sebiweb/home/HomeAction.do?doListing=yes&sid=1&ssid=7&smid=0"
        
        order_meta = SEBI_ORDER_CATEGORIES.get(source_type)
        if order_meta:
            smid, _ = order_meta
            return f"{SEBI_BASE_URL}/sebiweb/home/HomeAction.do?doListing=yes&sid=2&ssid=9&smid={smid}"
        
        # Default fallback to orders
        return f"{SEBI_BASE_URL}/sebiweb/home/HomeAction.do?doListing=yes&sid=2&ssid=9&smid=0"

    async def _resolve_pdf(self, detail_url: str) -> tuple[Optional[str], dict]:
        async with self.semaphore:
            try:
                html = await self.client.get(detail_url)
                return extract_pdf_url_and_metadata(html, detail_url)
            except Exception as e:
                logger.warning(f"Failed to resolve PDF from detail URL {detail_url}: {e}")
                return None, {"detail_url": detail_url, "error": str(e)}

    async def fetch(self, request: ConnectorRequest) -> CrawlResult:
        logger.info(f"Fetching SEBI records for request_id={request.request_id}, source_type={request.source_type}")
        
        listing_url = self._build_listing_url(request.source_type)
        
        # Check if limit is requested in metadata (e.g. for smoke tests)
        limit = None
        if request.metadata and "limit" in request.metadata:
            try:
                limit = int(request.metadata["limit"])
            except (ValueError, TypeError):
                limit = None

        try:
            listing_html = await self.client.get(listing_url)
            raw_items = parse_listing_page(listing_html)
        except Exception as e:
            logger.error(f"Failed to fetch or parse SEBI listing page {listing_url}: {e}")
            return CrawlResult(
                request_id=request.request_id,
                source=request.source,
                source_type=request.source_type,
                items=[],
                status="FAILED",
                error_message=str(e),
                item_count=0
            )

        if limit and limit > 0:
            raw_items = raw_items[:limit]

        # Resolve detail pages in parallel
        tasks = [self._resolve_pdf(item.detail_url) for item in raw_items]
        resolved_results = await asyncio.gather(*tasks)

        items: List[RSSItem] = []
        for raw_item, (pdf_url, meta) in zip(raw_items, resolved_results):
            # Fall back to detail_url if no PDF could be extracted
            final_link = pdf_url if pdf_url else raw_item.detail_url
            pub_date = parse_sebi_date(raw_item.date_str)
            
            merged_meta = (request.metadata or {}).copy()
            merged_meta.update(meta)
            merged_meta["raw_date"] = raw_item.date_str
            if pdf_url:
                merged_meta["pdf_url"] = pdf_url

            order_info = SEBI_ORDER_CATEGORIES.get(request.source_type)
            if order_info:
                merged_meta["category_name"] = order_info[1]

            item = RSSItem(
                request_id=request.request_id,
                source=request.source,
                source_type=request.source_type,
                title=raw_item.title,
                link=final_link,
                published_at=pub_date,
                metadata=merged_meta
            )
            items.append(item)

        logger.info(f"Successfully processed {len(items)} items for request_id={request.request_id}")
        return CrawlResult(
            request_id=request.request_id,
            source=request.source,
            source_type=request.source_type,
            items=items,
            status="SUCCESS",
            error_message=None,
            item_count=len(items)
        )
