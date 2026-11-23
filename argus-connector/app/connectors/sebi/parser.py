import re
from datetime import datetime
from typing import List, Optional, Tuple, Dict, Any
from urllib.parse import urlparse, parse_qs, urljoin
from bs4 import BeautifulSoup
from app.connectors.sebi.models import RawListingItem

SEBI_BASE_URL = "https://www.sebi.gov.in"

MONTH_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12
}


def parse_sebi_date(date_str: str) -> Optional[datetime]:
    if not date_str:
        return None
    cleaned = date_str.strip()
    # Format e.g. "Nov 17, 2026" or "Nov 17 2026"
    m = re.match(r"([A-Za-z]{3})\s+(\d{1,2}),?\s+(\d{4})", cleaned)
    if m:
        month_str, day_str, year_str = m.groups()
        month = MONTH_MAP.get(month_str.lower())
        if month:
            return datetime(int(year_str), month, int(day_str))
    
    # Format e.g. "17-11-2026" or "17/11/2026"
    m2 = re.match(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})", cleaned)
    if m2:
        day_str, month_str, year_str = m2.groups()
        return datetime(int(year_str), int(month_str), int(day_str))
    
    return None


def is_valid_pdf_url(url: str) -> bool:
    if not url:
        return False
    parsed = urlparse(url)
    if not (parsed.scheme in ("http", "https") and parsed.netloc):
        return False
    # Check if path ends with .pdf or has .pdf before query params
    path_lower = parsed.path.lower()
    return path_lower.endswith(".pdf") or ".pdf" in path_lower


def parse_listing_page(html_content: str) -> List[RawListingItem]:
    if not html_content or not html_content.strip():
        raise ValueError("Empty HTML content received")
    
    soup = BeautifulSoup(html_content, "html.parser")
    table = soup.find("table", id="sample_1")
    if not table:
        table = soup.find("table")
    
    if not table:
        raise ValueError("No table found in SEBI listing HTML")
    
    items: List[RawListingItem] = []
    tbody = table.find("tbody")
    rows = tbody.find_all("tr") if tbody else table.find_all("tr")
    
    for row in rows:
        cells = row.find_all("td")
        if len(cells) < 2:
            continue
        
        date_str = cells[0].get_text(strip=True)
        title_cell = cells[1]
        link_tag = title_cell.find("a")
        
        if not link_tag:
            continue
        
        title = link_tag.get_text(strip=True)
        href = link_tag.get("href", "").strip()
        
        if not href:
            continue
        
        detail_url = urljoin(SEBI_BASE_URL, href)
        items.append(RawListingItem(date_str=date_str, title=title, detail_url=detail_url))
    
    return items


def extract_pdf_url_and_metadata(detail_html: str, detail_url: str) -> Tuple[Optional[str], Dict[str, Any]]:
    if not detail_html or not detail_html.strip():
        return None, {}
    
    soup = BeautifulSoup(detail_html, "html.parser")
    metadata: Dict[str, Any] = {"detail_url": detail_url}
    
    # 1. Search iframes
    for iframe in soup.find_all("iframe"):
        src = iframe.get("src", "").strip()
        if not src:
            continue
        
        # Pattern 1: iframe src is https://www.sebi.gov.in/web/?file=https://...pdf
        parsed_src = urlparse(src)
        query_params = parse_qs(parsed_src.query)
        if "file" in query_params and query_params["file"]:
            file_param = query_params["file"][0]
            candidate_pdf = urljoin(SEBI_BASE_URL, file_param)
            if is_valid_pdf_url(candidate_pdf):
                return candidate_pdf, metadata
        
        # Pattern 2: iframe src points directly to .pdf
        candidate_direct = urljoin(SEBI_BASE_URL, src)
        if is_valid_pdf_url(candidate_direct):
            return candidate_direct, metadata
    
    # 2. Search embed / object tags
    for tag in soup.find_all(["embed", "object"]):
        src = tag.get("src", "") or tag.get("data", "")
        if src:
            candidate = urljoin(SEBI_BASE_URL, src)
            if is_valid_pdf_url(candidate):
                return candidate, metadata
    
    # 3. Anchor fallback: <a href="...pdf">
    for a in soup.find_all("a", href=True):
        href = a.get("href", "").strip()
        candidate = urljoin(SEBI_BASE_URL, href)
        if is_valid_pdf_url(candidate):
            return candidate, metadata
    
    # 4. Regex fallback in page text/scripts
    match = re.search(r'https?://[^\s"\'<>]+?\.pdf', detail_html, re.I)
    if match:
        candidate = match.group(0)
        if is_valid_pdf_url(candidate):
            return candidate, metadata
    
    return None, metadata
