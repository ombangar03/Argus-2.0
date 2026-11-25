import logging
from typing import List, Optional

import httpx

from app.connectors.base import BaseConnector
from app.connectors.rss.model import CrawlResult, RSSItem
from app.connectors.sebi.client import SEBIClient
from app.connectors.sebi.models import RawListingItem
from app.connectors.sebi.parser import (
    extract_pdf_url_and_metadata,
    parse_listing_page,
)
from app.schemas.connector import ConnectorRequest

logger = logging.getLogger(__name__)

SEBI_CIRCULARS_DEFAULT_URL = (
    "https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=1&ssid=7&smid=0"
)
SEBI_ORDERS_DEFAULT_URL = (
    "https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=2&ssid=9&smid=0"
)


class SEBIConnector(BaseConnector):
    """
    Connector for scraping SEBI Circulars and SEBI Orders.
    Performs a two-step crawl:
    1. Scrapes the listing page table (table#sample_1).
    2. Resolves each item's detail page to extract the direct PDF URL from embedded iframes.
    """

    async def fetch(self, request: ConnectorRequest) -> CrawlResult:
        """
        Execute scraping for SEBI Circulars or Orders.
        """
        if request.source_type == "sebi_circulars":
            target_url = request.source_url or SEBI_CIRCULARS_DEFAULT_URL
            return await self._crawl_sebi(request, target_url)

        if request.source_type == "sebi_orders":
            target_url = request.source_url or SEBI_ORDERS_DEFAULT_URL
            return await self._crawl_sebi(request, target_url)

        raise ValueError(f"Unsupported SEBI source_type: '{request.source_type}'")

    async def _crawl_sebi(self, request: ConnectorRequest, url: str) -> CrawlResult:
        limit: Optional[int] = request.metadata.get("limit")
        logger.info(
            "Starting SEBI crawl [request_id=%s, type=%s, url=%s, limit=%s]",
            request.request_id,
            request.source_type,
            url,
            limit,
        )

        try:
            async with SEBIClient() as client:
                # 1. Fetch listing page
                try:
                    listing_html = await client.fetch_html(url)
                except Exception as exc:
                    logger.error("Failed to fetch SEBI listing page '%s': %s", url, exc)
                    return CrawlResult(
                        request_id=request.request_id,
                        status="failed",
                        error_message=f"Listing page fetch failed: {exc}",
                    )

                # 2. Parse listing table
                try:
                    raw_items: List[RawListingItem] = parse_listing_page(listing_html, url)
                except Exception as exc:
                    logger.error("Failed to parse SEBI listing table from '%s': %s", url, exc)
                    return CrawlResult(
                        request_id=request.request_id,
                        status="failed",
                        error_message=f"Listing page parse failed: {exc}",
                    )

                if limit and limit > 0:
                    raw_items = raw_items[:limit]

                logger.info(
                    "Found %d items on SEBI listing page (processing %d)",
                    len(raw_items),
                    len(raw_items),
                )

                items: List[RSSItem] = []

                # 3. Resolve detail pages to extract PDF URLs
                for raw_item in raw_items:
                    item_metadata = {
                        "detail_url": raw_item.detail_url,
                        "date_str": raw_item.date_str,
                    }
                    resolved_link = raw_item.detail_url

                    try:
                        detail_html = await client.fetch_html(raw_item.detail_url)
                        extracted = extract_pdf_url_and_metadata(
                            detail_html, raw_item.detail_url
                        )

                        if extracted.get("pdf_url"):
                            resolved_link = extracted["pdf_url"]
                            item_metadata["pdf_url"] = extracted["pdf_url"]

                        if extracted.get("circular_number"):
                            item_metadata["circular_number"] = extracted["circular_number"]
                        if extracted.get("order_number"):
                            item_metadata["order_number"] = extracted["order_number"]
                        if extracted.get("department"):
                            item_metadata["department"] = extracted["department"]

                    except Exception as exc:
                        # Individual detail-page failures must NOT drop successfully scraped items
                        logger.warning(
                            "Detail page resolution failed for '%s': %s. Falling back to detail URL.",
                            raw_item.detail_url,
                            exc,
                        )
                        item_metadata["detail_fetch_error"] = str(exc)

                    # Construct RSSItem
                    rss_item = RSSItem(
                        request_id=request.request_id,
                        source=request.source,
                        source_type=request.source_type or "sebi_circulars",
                        title=raw_item.title,
                        link=resolved_link,
                        description=raw_item.title,
                        subject=raw_item.title,
                        published_at=raw_item.published_at,
                        metadata=item_metadata,
                    )
                    items.append(rss_item)

                logger.info(
                    "SEBI crawl completed [request_id=%s, items_extracted=%d]",
                    request.request_id,
                    len(items),
                )

                return CrawlResult(
                    request_id=request.request_id,
                    status="success",
                    item_count=len(items),
                    items=items,
                )

        except Exception as exc:
            logger.exception("Unexpected error during SEBI crawl: %s", exc)
            return CrawlResult(
                request_id=request.request_id,
                status="failed",
                error_message=f"Unexpected crawl failure: {exc}",
            )
