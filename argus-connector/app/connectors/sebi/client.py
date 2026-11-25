import logging
from typing import Optional, Dict

import certifi
import httpx

logger = logging.getLogger(__name__)

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.sebi.gov.in/",
}


class SEBIClient:
    """
    Async HTTP client for SEBI portal interactions.
    Can be used directly or as an async context manager.
    Configured with certifi CA bundle and browser headers.
    """

    def __init__(self, timeout: float = 25.0):
        self.timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None

    async def __aenter__(self):
        self._client = httpx.AsyncClient(
            verify=certifi.where(),
            headers=DEFAULT_HEADERS,
            timeout=self.timeout,
            follow_redirects=True,
        )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._client:
            await self._client.aclose()
            self._client = None

    async def fetch_html(self, url: str) -> str:
        """Fetch HTML from target SEBI URL using internal client or standalone request."""
        if self._client:
            response = await self._client.get(url)
            response.raise_for_status()
            return response.text

        async with httpx.AsyncClient(
            verify=certifi.where(),
            headers=DEFAULT_HEADERS,
            timeout=self.timeout,
            follow_redirects=True,
        ) as client:
            response = await client.get(url)
            response.raise_for_status()
            return response.text

    # Alias get() to fetch_html() for backwards compatibility
    async def get(self, url: str, headers: Optional[dict] = None) -> str:
        req_headers = DEFAULT_HEADERS.copy()
        if headers:
            req_headers.update(headers)

        if self._client:
            response = await self._client.get(url, headers=req_headers)
            response.raise_for_status()
            return response.text

        async with httpx.AsyncClient(
            verify=certifi.where(),
            headers=req_headers,
            timeout=self.timeout,
            follow_redirects=True,
        ) as client:
            response = await client.get(url)
            response.raise_for_status()
            return response.text

    async def post(self, url: str, data: dict, headers: Optional[dict] = None) -> str:
        req_headers = DEFAULT_HEADERS.copy()
        req_headers["Content-Type"] = "application/x-www-form-urlencoded; charset=UTF-8"
        req_headers["X-Requested-With"] = "XMLHttpRequest"
        if headers:
            req_headers.update(headers)

        if self._client:
            response = await self._client.post(url, data=data, headers=req_headers)
            response.raise_for_status()
            return response.text

        async with httpx.AsyncClient(
            verify=certifi.where(),
            headers=req_headers,
            timeout=self.timeout,
            follow_redirects=True,
        ) as client:
            response = await client.post(url, data=data)
            response.raise_for_status()
            return response.text
