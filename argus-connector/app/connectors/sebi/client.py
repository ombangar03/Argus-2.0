import logging
from typing import Optional

import certifi
import httpx

logger = logging.getLogger(__name__)

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Connection": "keep-alive",
}


class SEBIClient:
    """
    Async HTTP client for SEBI portal interactions.
    Configured with certifi CA bundle and standard browser headers.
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

    async def fetch_html(self, url: str) -> str:
        """
        Fetch HTML from target SEBI URL asynchronously.
        Raises:
            httpx.HTTPStatusError: On 4xx/5xx responses.
            httpx.RequestError: On connection/network failures.
        """
        if not self._client:
            raise RuntimeError("SEBIClient must be used as an async context manager ('async with')")

        logger.info("Fetching SEBI page: %s", url)
        response = await self._client.get(url)
        response.raise_for_status()
        return response.text
