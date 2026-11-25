"""
SEBI Connector tests.

Registry tests (sync) run via: python -m unittest app.test.test_sebi_connector
Async fetch tests run via:    python app/test/test_sebi_connector.py --async
"""
import sys
import asyncio
import unittest
import traceback
from unittest.mock import AsyncMock, patch

import httpx

from app.connectors.nse.connector import NSEConnector
from app.connectors.registry import CONNECTORS, get_connector
from app.connectors.rss.connector import RSSConnector
from app.connectors.sebi.connector import SEBIConnector
from app.schemas.connector import ConnectorRequest

MOCK_LISTING_HTML = (
    "<html><body>"
    '<table id="sample_1">'
    "<tr><th>Date</th><th>Title</th></tr>"
    '<tr><td>Nov 17, 2026</td><td><a href="/detail1.html">Circular 1</a></td></tr>'
    '<tr><td>Nov 11, 2026</td><td><a href="/detail2.html">Circular 2</a></td></tr>'
    '<tr><td>Nov 05, 2026</td><td><a href="/detail3.html">Circular 3</a></td></tr>'
    '<tr><td>Nov 01, 2026</td><td><a href="/detail4.html">Circular 4</a></td></tr>'
    "</table>"
    "</body></html>"
)

MOCK_DETAIL_HTML_1 = (
    "<html><body>"
    "<span>SEBI/HO/MRD/2026/01</span>"
    '<iframe src="/web/?file=https://www.sebi.gov.in/docs/circular1.pdf"></iframe>'
    "</body></html>"
)

MOCK_DETAIL_HTML_3 = (
    "<html><body>"
    "<span>SEBI/HO/MIRSD/2026/03</span>"
    '<iframe src="/web/?file=https://www.sebi.gov.in/docs/circular3.pdf"></iframe>'
    "</body></html>"
)


# ---------------------------------------------------------------------------
# Sync registry tests — always run via unittest
# ---------------------------------------------------------------------------


class TestSEBIRegistry(unittest.TestCase):

    def test_registry_resolution_sebi(self):
        """sebi_circulars and sebi_orders must resolve to SEBIConnector."""
        self.assertIsInstance(get_connector("sebi_circulars"), SEBIConnector)
        self.assertIsInstance(get_connector("sebi_orders"), SEBIConnector)

    def test_registry_resolution_existing_unaffected(self):
        """Existing RSS and NSE connector mappings must remain unchanged."""
        self.assertIsInstance(get_connector("rss"), RSSConnector)
        self.assertIsInstance(get_connector("nse_announcements"), NSEConnector)
        self.assertIsInstance(get_connector("nse_circular"), NSEConnector)

        expected_keys = {"rss", "nse_announcements", "nse_circular", "sebi_circulars", "sebi_orders"}
        self.assertTrue(expected_keys.issubset(set(CONNECTORS.keys())))

    def test_unknown_source_type_raises(self):
        with self.assertRaises(ValueError):
            get_connector("unknown_source_type")


# ---------------------------------------------------------------------------
# Async fetch tests — run via `python app/test/test_sebi_connector.py --async`
# (IsolatedAsyncioTestCase hangs inside the Windows sandbox; asyncio.run works)
# ---------------------------------------------------------------------------


async def _run_async_tests():
    passed = 0
    failed = 0

    # --- test 1: fetch circulars with limit=3 ---
    print("\n[1/3] test_fetch_circulars_with_limit")
    try:
        with patch("app.connectors.sebi.connector.SEBIClient") as mock_cls:
            mock_inst = AsyncMock()
            mock_inst.__aenter__.return_value = mock_inst
            mock_inst.__aexit__.return_value = None
            mock_cls.return_value = mock_inst

            async def _html_1(url):
                if "HomeAction.do" in url:
                    return MOCK_LISTING_HTML
                if "detail1.html" in url:
                    return MOCK_DETAIL_HTML_1
                if "detail2.html" in url:
                    return MOCK_DETAIL_HTML_1
                if "detail3.html" in url:
                    return MOCK_DETAIL_HTML_3
                return "<html><body></body></html>"

            mock_inst.fetch_html = AsyncMock(side_effect=_html_1)

            result = await SEBIConnector().fetch(
                ConnectorRequest(
                    request_id="t1",
                    source="sebi",
                    source_type="sebi_circulars",
                    source_url="https://www.sebi.gov.in/sebiweb/home/HomeAction.do",
                    metadata={"limit": 3},
                )
            )

        assert result.status == "success", f"Expected success, got {result.status}"
        assert result.item_count == 3, f"Expected 3, got {result.item_count}"
        item1 = result.items[0]
        assert item1.title == "Circular 1", f"Title mismatch: {item1.title}"
        assert item1.source == "sebi"
        assert item1.source_type == "sebi_circulars"
        assert item1.link == "https://www.sebi.gov.in/docs/circular1.pdf", f"Link: {item1.link}"
        assert item1.item_hash is not None
        assert item1.metadata.get("circular_number") == "SEBI/HO/MRD/2026/01", (
            f"circular_number: {item1.metadata.get('circular_number')}"
        )
        print("   PASSED")
        passed += 1
    except Exception:
        traceback.print_exc()
        print("   FAILED")
        failed += 1

    # --- test 2: individual detail page failure preserves other items ---
    print("\n[2/3] test_individual_detail_failure_preserves_other_items")
    try:
        with patch("app.connectors.sebi.connector.SEBIClient") as mock_cls:
            mock_inst = AsyncMock()
            mock_inst.__aenter__.return_value = mock_inst
            mock_inst.__aexit__.return_value = None
            mock_cls.return_value = mock_inst

            async def _html_2(url):
                if "HomeAction.do" in url:
                    return MOCK_LISTING_HTML
                if "detail1.html" in url:
                    return MOCK_DETAIL_HTML_1
                if "detail2.html" in url:
                    raise httpx.ConnectTimeout("timeout")
                if "detail3.html" in url:
                    return MOCK_DETAIL_HTML_3
                return "<html><body></body></html>"

            mock_inst.fetch_html = AsyncMock(side_effect=_html_2)

            result = await SEBIConnector().fetch(
                ConnectorRequest(
                    request_id="t2",
                    source="sebi",
                    source_type="sebi_circulars",
                    metadata={"limit": 3},
                )
            )

        assert result.status == "success", f"Expected success, got {result.status}"
        assert result.item_count == 3, f"Expected 3, got {result.item_count}"
        assert result.items[0].link == "https://www.sebi.gov.in/docs/circular1.pdf"
        assert result.items[1].link.endswith("/detail2.html"), f"item2 link: {result.items[1].link}"
        assert "detail_fetch_error" in result.items[1].metadata
        assert result.items[2].link == "https://www.sebi.gov.in/docs/circular3.pdf"
        print("   PASSED")
        passed += 1
    except Exception:
        traceback.print_exc()
        print("   FAILED")
        failed += 1

    # --- test 3: listing page failure returns status=failed ---
    print("\n[3/3] test_listing_page_failure_returns_failed_result")
    try:
        with patch("app.connectors.sebi.connector.SEBIClient") as mock_cls:
            mock_inst = AsyncMock()
            mock_inst.__aenter__.return_value = mock_inst
            mock_inst.__aexit__.return_value = None
            mock_cls.return_value = mock_inst
            mock_inst.fetch_html = AsyncMock(
                side_effect=httpx.HTTPStatusError(
                    "500 Internal Server Error",
                    request=None,
                    response=httpx.Response(500),
                )
            )

            result = await SEBIConnector().fetch(
                ConnectorRequest(
                    request_id="t3",
                    source="sebi",
                    source_type="sebi_circulars",
                )
            )

        assert result.status == "failed", f"Expected failed, got {result.status}"
        assert result.item_count == 0
        assert "Listing page fetch failed" in result.error_message, (
            f"error_message: {result.error_message}"
        )
        print("   PASSED")
        passed += 1
    except Exception:
        traceback.print_exc()
        print("   FAILED")
        failed += 1

    print(f"\n{'='*50}")
    print(f"Async tests: {passed} passed, {failed} failed")
    return failed


if __name__ == "__main__":
    if "--async" in sys.argv:
        exit_code = asyncio.run(_run_async_tests())
        sys.exit(exit_code)
    else:
        unittest.main()

