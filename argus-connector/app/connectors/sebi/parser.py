from datetime import datetime, timezone
import logging
import re
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urljoin, urlsplit

from bs4 import BeautifulSoup

from app.connectors.sebi.models import RawListingItem

logger = logging.getLogger(__name__)

SEBI_BASE_URL = "https://www.sebi.gov.in"

MONTH_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12
}


def parse_sebi_date(date_str: str) -> Optional[datetime]:
    """Parse dates commonly found on SEBI pages into timezone-aware UTC datetime."""
    if not date_str:
        return None

    clean_str = re.sub(r"\s+", " ", date_str).strip()
    formats = [
        "%b %d, %Y",       # e.g., 'Nov 17, 2026'
        "%B %d, %Y",       # e.g., 'November 17, 2026'
        "%d-%m-%Y",        # e.g., '17-11-2026'
        "%d/%m/%Y",        # e.g., '17/11/2026'
        "%Y-%m-%d",        # e.g., '2026-11-17'
        "%b %d %Y",        # e.g., 'Nov 17 2026'
    ]

    for fmt in formats:
        try:
            return datetime.strptime(clean_str, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue

    # Regex fallback
    m = re.match(r"([A-Za-z]{3})\s+(\d{1,2}),?\s+(\d{4})", clean_str)
    if m:
        month_str, day_str, year_str = m.groups()
        month = MONTH_MAP.get(month_str.lower())
        if month:
            return datetime(int(year_str), month, int(day_str), tzinfo=timezone.utc)

    logger.warning("Could not parse SEBI date string: '%s'", date_str)
    return None


def is_valid_pdf_url(url: Optional[str]) -> bool:
    """Validate that a string is a non-empty HTTP/HTTPS URL resolving to a PDF document."""
    if not url or not isinstance(url, str):
        return False
    try:
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.netloc:
            return False
        path_lower = parts.path.lower()
        query_lower = parts.query.lower()
        return path_lower.endswith(".pdf") or ".pdf" in path_lower or ".pdf" in query_lower
    except Exception:
        return False


def parse_listing_page(html: str, base_url: str = SEBI_BASE_URL) -> List[RawListingItem]:
    """
    Parses table#sample_1 from SEBI listing pages (Circulars or Orders).
    Returns a list of RawListingItem objects with resolved detail URLs.

    Raises:
        ValueError: If table#sample_1 is missing or HTML is empty.
    """
    if not html or not html.strip():
        raise ValueError("Listing HTML content is empty")

    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", id="sample_1")
    if not table:
        table = soup.find("table")

    if not table:
        raise ValueError("Could not find required listing table with id 'sample_1'")

    items: List[RawListingItem] = []
    rows = table.find_all("tr")

    for row in rows:
        tds = row.find_all("td")
        if len(tds) < 2:
            continue

        date_str = tds[0].get_text(strip=True)
        a_tag = tds[1].find("a")
        if not a_tag or not a_tag.get("href"):
            continue

        raw_href = a_tag["href"].strip()
        if not raw_href or raw_href.startswith("javascript:"):
            continue

        title = a_tag.get_text(strip=True) or a_tag.get("title", "").strip()
        detail_url = urljoin(base_url, raw_href)
        published_at = parse_sebi_date(date_str)

        items.append(
            RawListingItem(
                date_str=date_str,
                title=title,
                detail_url=detail_url,
                published_at=published_at,
            )
        )

    return items


def extract_pdf_url_and_metadata(detail_html: str, detail_page_url: str) -> Dict[str, Any]:
    """
    Parses a SEBI detail page HTML to locate the embedded PDF URL and metadata.

    Looks for:
    1. <iframe> with src pointing to PDF viewer and 'file=' parameter.
    2. Direct <embed> or <object> tags.
    3. Direct <a href="...pdf"> anchor links.
    4. Circular number, order number, or issuing department text.

    Returns:
        dict: {
            "pdf_url": str | None,
            "circular_number": str | None,
            "order_number": str | None,
            "department": str | None,
            "detail_url": str,
        }
    """
    result: Dict[str, Any] = {
        "pdf_url": None,
        "circular_number": None,
        "order_number": None,
        "department": None,
        "detail_url": detail_page_url,
    }

    if not detail_html or not detail_html.strip():
        return result

    soup = BeautifulSoup(detail_html, "html.parser")

    # 1. Search for <iframe>
    pdf_candidate: Optional[str] = None
    for iframe in soup.find_all("iframe"):
        if iframe.get("src"):
            raw_src = iframe["src"].strip()
            iframe_resolved = urljoin(detail_page_url, raw_src)

            # Check for query param ?file=...
            parts = urlsplit(iframe_resolved)
            qs = parse_qs(parts.query)

            if "file" in qs and qs["file"]:
                file_param = qs["file"][0].strip()
                candidate = urljoin(iframe_resolved, file_param)
                if is_valid_pdf_url(candidate):
                    pdf_candidate = candidate
                    break
            elif is_valid_pdf_url(iframe_resolved):
                pdf_candidate = iframe_resolved
                break

    # 2. Fallback: Search for <embed> or <object>
    if not pdf_candidate:
        for tag in soup.find_all(["embed", "object"]):
            src = tag.get("src") or tag.get("data")
            if src:
                candidate = urljoin(detail_page_url, src.strip())
                if is_valid_pdf_url(candidate):
                    pdf_candidate = candidate
                    break

    # 3. Fallback: Search for anchor tags with .pdf href
    if not pdf_candidate:
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            candidate = urljoin(detail_page_url, href)
            if is_valid_pdf_url(candidate):
                pdf_candidate = candidate
                break

    # 4. Fallback: Regex scan in page text/scripts
    if not pdf_candidate:
        match = re.search(r'https?://[^\s"\'<>]+?\.pdf', detail_html, re.I)
        if match:
            candidate = match.group(0)
            if is_valid_pdf_url(candidate):
                pdf_candidate = candidate

    # Validate candidate
    if pdf_candidate and is_valid_pdf_url(pdf_candidate):
        result["pdf_url"] = pdf_candidate

    # Extract circular number or order number from page text
    text_content = soup.get_text()

    cir_match = re.search(r"\b(SEBI/[A-Z0-9_\-\/]+)\b", text_content)
    if cir_match:
        result["circular_number"] = cir_match.group(1).strip()

    ord_match = re.search(r"\b((?:WTM|CO|ORDER)[A-Z0-9_\-\/]+)\b", text_content)
    if ord_match:
        result["order_number"] = ord_match.group(1).strip()

    return result
