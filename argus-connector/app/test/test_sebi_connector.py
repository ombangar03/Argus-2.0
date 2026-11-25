import sys
import unittest
from unittest.mock import AsyncMock

from app.connectors.registry import CONNECTORS, get_connector
from app.connectors.sebi.connector import SEBI_ORDER_CATEGORIES, SEBIConnector
from app.schemas.connector import ConnectorRequest

SAMPLE_LISTING_HTML = """
<html><body>
<table id="sample_1" class="table">
    <tbody>
        <tr>
            <td>Nov 17, 2026</td>
            <td><a href="/legal/circulars/nov-2026/sample_101.html">Sample Circular Item</a></td>
        </tr>
    </tbody>
</table>
</body></html>
"""

SAMPLE_DETAIL_HTML = """
<html><body>
<iframe src="https://www.sebi.gov.in/web/?file=https://www.sebi.gov.in/sebi_data/attachdocs/sample_101.pdf"></iframe>
<p>Circular No: SEBI/HO/TEST/2026/1</p>
</body></html>
"""


class TestSEBIRegistry(unittest.TestCase):

    def test_registry_resolution_existing_unaffected(self):
        self.assertIsNotNone(get_connector("rss"))
        self.assertIsNotNone(get_connector("nse_announcements"))
        self.assertIsNotNone(get_connector("nse_circular"))

    def test_registry_resolution_sebi(self):
        sebi_conn = get_connector("sebi_circulars")
        self.assertIsInstance(sebi_conn, SEBIConnector)
        self.assertIs(get_connector("sebi_circular"), sebi_conn)
        self.assertIs(get_connector("sebi_orders"), sebi_conn)

        # Verify all 11 order categories resolve properly
        for cat_key in SEBI_ORDER_CATEGORIES.keys():
            self.assertIs(get_connector(cat_key), sebi_conn)

    def test_unknown_source_type_raises(self):
        with self.assertRaises(ValueError):
            get_connector("unknown_connector_type")


class TestSEBIAsyncFetch(unittest.IsolatedAsyncioTestCase):

    async def test_fetch_success(self):
        mock_client = AsyncMock()
        mock_client.fetch_html.side_effect = [
            SAMPLE_LISTING_HTML,
            SAMPLE_DETAIL_HTML,
        ]

        connector = SEBIConnector(client=mock_client)
        req = ConnectorRequest(
            request_id="test_req_01",
            source="sebi",
            source_type="sebi_circulars",
            metadata={"limit": 1},
        )

        result = await connector.fetch(req)
        self.assertEqual(result.status, "success")
        self.assertEqual(result.item_count, 1)
        self.assertEqual(len(result.items), 1)

        item = result.items[0]
        self.assertEqual(item.title, "Sample Circular Item")
        self.assertEqual(item.link, "https://www.sebi.gov.in/sebi_data/attachdocs/sample_101.pdf")
        self.assertIsNotNone(item.item_hash)
        self.assertEqual(item.published_at.year, 2026)
        self.assertEqual(item.metadata.get("circular_number"), "SEBI/HO/TEST/2026/1")

    async def test_fetch_orders_category_metadata(self):
        mock_client = AsyncMock()
        mock_client.fetch_html.side_effect = [
            SAMPLE_LISTING_HTML,
            SAMPLE_DETAIL_HTML,
        ]

        connector = SEBIConnector(client=mock_client)
        req = ConnectorRequest(
            request_id="test_req_02",
            source="sebi",
            source_type="sebi_order_chairperson",
            metadata={"limit": 1},
        )

        result = await connector.fetch(req)
        self.assertEqual(result.status, "success")
        item = result.items[0]
        self.assertEqual(item.metadata.get("category_name"), "Orders of Chairperson/Members")


if __name__ == "__main__":
    if "--async" in sys.argv:
        sys.argv.remove("--async")
        suite = unittest.TestLoader().loadTestsFromTestCase(TestSEBIAsyncFetch)
        unittest.TextTestRunner(verbosity=2).run(suite)
    else:
        unittest.main()
