import httpx
import certifi
import logging

logger = logging.getLogger(__name__)

DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.sebi.gov.in/",
}


class SEBIClient:
    def __init__(self, timeout: float = 20.0):
        self.timeout = timeout

    async def get(self, url: str, headers: dict = None) -> str:
        req_headers = DEFAULT_HEADERS.copy()
        if headers:
            req_headers.update(headers)

        async with httpx.AsyncClient(verify=certifi.where(), timeout=self.timeout, follow_redirects=True) as client:
            resp = await client.get(url, headers=req_headers)
            resp.raise_for_status()
            return resp.text

    async def post(self, url: str, data: dict, headers: dict = None) -> str:
        req_headers = DEFAULT_HEADERS.copy()
        req_headers["Content-Type"] = "application/x-www-form-urlencoded; charset=UTF-8"
        req_headers["X-Requested-With"] = "XMLHttpRequest"
        if headers:
            req_headers.update(headers)

        async with httpx.AsyncClient(verify=certifi.where(), timeout=self.timeout, follow_redirects=True) as client:
            resp = await client.post(url, data=data, headers=req_headers)
            resp.raise_for_status()
            return resp.text
