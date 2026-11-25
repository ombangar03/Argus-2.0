import os
import unittest
from datetime import datetime, timezone

from app.connectors.sebi.parser import (
    extract_pdf_url_and_metadata,
    is_valid_pdf_url,
    parse_listing_page,
    parse_sebi_date,
)

SAMPLE_CIRCULAR_LISTING_HTML = """
<!DOCTYPE html>
<html>
<body>
<div class="table-responsive">
    <table class="table" id="sample_1">
        <thead>
            <tr>
                <th style="width:18%">Date</th>
                <th>Title</th>
            </tr>
        </thead>
        <tbody>
            <tr>
                <td>Nov 17, 2026</td>
                <td><a href="/legal/circulars/nov-2026/test-circular-1_105799.html" class="points">Review of Margin Framework</a></td>
            </tr>
            <tr>
                <td>Nov 11, 2026</td>
                <td><a href="https://www.sebi.gov.in/legal/circulars/nov-2026/test-circular-2_105652.html">Master Circular on Surveillance</a></td>
            </tr>
            <tr>
                <td>Nov 05, 2026</td>
                <td><a href="/legal/circulars/nov-2026/test-circular-3_105524.html">Relaxation from certain provisions</a></td>
            </tr>
        </tbody>
    </table>
</div>
</body>
</html>
"""

SAMPLE_ORDER_LISTING_HTML = """
<!DOCTYPE html>
<html>
<body>
    <table id="sample_1">
        <thead>
            <tr><th>Date</th><th>Title</th></tr>
        </thead>
        <tbody>
            <tr>
                <td>Nov 19, 2026</td>
                <td><a href="/enforcement/orders/nov-2026/order-1_105879.html">Adjudication Order in matter of XYZ Ltd</a></td>
            </tr>
            <tr>
                <td>Nov 18, 2026</td>
                <td><a href="/enforcement/orders/nov-2026/order-2_105845.html">Settlement Order in matter of ABC Ltd</a></td>
            </tr>
        </tbody>
    </table>
</body>
</html>
"""

SAMPLE_DETAIL_IFRAME_HTML = """
<!DOCTYPE html>
<html>
<body>
    <section class="content">
        <div class="header">
            <span>SEBI/HO/MRD/MRD-POD1/I/25885/2026</span>
        </div>
        <div class="cover">
            <iframe src="../../../web/?file=https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/1794917100786.PDF" width="100%"></iframe>
        </div>
    </section>
</body>
</html>
"""

SAMPLE_DETAIL_RELATIVE_IFRAME_HTML = """
<!DOCTYPE html>
<html>
<body>
    <iframe src="/web/?file=../../sebi_data/attachdocs/nov-2026/ORDER_123.pdf"></iframe>
</body>
</html>
"""

SAMPLE_DETAIL_DIRECT_PDF_IFRAME_HTML = """
<!DOCTYPE html>
<html>
<body>
    <iframe src="/sebi_data/attachdocs/nov-2026/direct_doc.pdf"></iframe>
</body>
</html>
"""

SAMPLE_DETAIL_ANCHOR_FALLBACK_HTML = """
<!DOCTYPE html>
<html>
<body>
    <div class="content">
        <p>No iframe embedded.</p>
        <a href="/sebi_data/attachdocs/nov-2026/fallback.pdf">Download Circular PDF</a>
    </div>
</body>
</html>
"""


class TestSEBIParser(unittest.TestCase):

    def test_parse_circulars_listing(self):
        items = parse_listing_page(
            SAMPLE_CIRCULAR_LISTING_HTML,
            base_url="https://www.sebi.gov.in/sebiweb/home/HomeAction.do",
        )
        self.assertEqual(len(items), 3)

        # First item checks
        self.assertEqual(items[0].date_str, "Nov 17, 2026")
        self.assertEqual(items[0].title, "Review of Margin Framework")
        self.assertEqual(
            items[0].detail_url,
            "https://www.sebi.gov.in/legal/circulars/nov-2026/test-circular-1_105799.html",
        )
        self.assertEqual(
            items[0].published_at,
            datetime(2026, 11, 17, tzinfo=timezone.utc),
        )

        # Second item (absolute href in source)
        self.assertEqual(
            items[1].detail_url,
            "https://www.sebi.gov.in/legal/circulars/nov-2026/test-circular-2_105652.html",
        )

    def test_parse_orders_listing(self):
        items = parse_listing_page(
            SAMPLE_ORDER_LISTING_HTML,
            base_url="https://www.sebi.gov.in/sebiweb/home/HomeAction.do",
        )
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0].date_str, "Nov 19, 2026")
        self.assertEqual(items[0].title, "Adjudication Order in matter of XYZ Ltd")
        self.assertEqual(
            items[0].detail_url,
            "https://www.sebi.gov.in/enforcement/orders/nov-2026/order-1_105879.html",
        )
        self.assertEqual(
            items[0].published_at,
            datetime(2026, 11, 19, tzinfo=timezone.utc),
        )

    def test_extract_pdf_url_from_iframe_file_parameter(self):
        detail_url = "https://www.sebi.gov.in/legal/circulars/nov-2026/test_105799.html"
        extracted = extract_pdf_url_and_metadata(SAMPLE_DETAIL_IFRAME_HTML, detail_url)

        self.assertEqual(
            extracted["pdf_url"],
            "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/1794917100786.PDF",
        )
        self.assertEqual(
            extracted["circular_number"],
            "SEBI/HO/MRD/MRD-POD1/I/25885/2026",
        )

    def test_extract_pdf_url_relative_file_parameter(self):
        detail_url = "https://www.sebi.gov.in/enforcement/orders/nov-2026/order_100.html"
        extracted = extract_pdf_url_and_metadata(
            SAMPLE_DETAIL_RELATIVE_IFRAME_HTML, detail_url
        )
        self.assertTrue(extracted["pdf_url"].endswith("ORDER_123.pdf"))
        self.assertTrue(extracted["pdf_url"].startswith("https://www.sebi.gov.in/"))

    def test_extract_pdf_url_direct_iframe_src(self):
        detail_url = "https://www.sebi.gov.in/legal/circulars/page.html"
        extracted = extract_pdf_url_and_metadata(
            SAMPLE_DETAIL_DIRECT_PDF_IFRAME_HTML, detail_url
        )
        self.assertEqual(
            extracted["pdf_url"],
            "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/direct_doc.pdf",
        )

    def test_extract_pdf_url_anchor_fallback(self):
        detail_url = "https://www.sebi.gov.in/legal/circulars/page.html"
        extracted = extract_pdf_url_and_metadata(
            SAMPLE_DETAIL_ANCHOR_FALLBACK_HTML, detail_url
        )
        self.assertEqual(
            extracted["pdf_url"],
            "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/fallback.pdf",
        )

    def test_missing_iframe_returns_none(self):
        html_without_pdf = "<html><body><div><p>No documents here.</p></div></body></html>"
        extracted = extract_pdf_url_and_metadata(
            html_without_pdf, "https://www.sebi.gov.in/test.html"
        )
        self.assertIsNone(extracted["pdf_url"])
        self.assertIsNone(extracted["circular_number"])

    def test_iframe_pointing_to_html_rejected(self):
        html_with_non_pdf_iframe = """
        <html><body><iframe src="https://www.sebi.gov.in/other_page.html"></iframe></body></html>
        """
        extracted = extract_pdf_url_and_metadata(
            html_with_non_pdf_iframe, "https://www.sebi.gov.in/test.html"
        )
        self.assertIsNone(extracted["pdf_url"])

    def test_missing_table_raises_value_error(self):
        html_without_table = "<html><body><div><p>No table</p></div></body></html>"
        with self.assertRaisesRegex(ValueError, "id 'sample_1'"):
            parse_listing_page(
                html_without_table,
                "https://www.sebi.gov.in/home.do",
            )

    def test_empty_html_raises_value_error(self):
        with self.assertRaisesRegex(ValueError, "empty"):
            parse_listing_page("", "https://www.sebi.gov.in")

    def test_is_valid_pdf_url(self):
        self.assertTrue(is_valid_pdf_url("https://www.sebi.gov.in/doc.pdf"))
        self.assertTrue(is_valid_pdf_url("https://www.sebi.gov.in/doc.PDF"))
        self.assertTrue(is_valid_pdf_url("https://www.sebi.gov.in/download?file=test.pdf"))
        self.assertFalse(is_valid_pdf_url("https://www.sebi.gov.in/doc.html"))
        self.assertFalse(is_valid_pdf_url("javascript:void(0)"))
        self.assertFalse(is_valid_pdf_url(""))
        self.assertFalse(is_valid_pdf_url(None))

    def test_parse_against_saved_artifact_samples(self):
        """Test against actual saved SEBI response artifacts if present."""
        artifact_dir = r"C:\Users\OmBangar\.gemini\antigravity\brain\578a0a2f-9e3e-4731-8e54-cc707d89b807"
        circ_path = os.path.join(artifact_dir, "sebi_circulars_sample.html")
        ord_path = os.path.join(artifact_dir, "sebi_orders_sample.html")

        if os.path.exists(circ_path):
            with open(circ_path, "r", encoding="utf-8") as f:
                circ_html = f.read()
            items = parse_listing_page(
                circ_html,
                "https://www.sebi.gov.in/sebiweb/home/HomeAction.do",
            )
            self.assertEqual(len(items), 25)
            self.assertTrue(items[0].detail_url.startswith("https://www.sebi.gov.in/"))

        if os.path.exists(ord_path):
            with open(ord_path, "r", encoding="utf-8") as f:
                ord_html = f.read()
            items = parse_listing_page(
                ord_html,
                "https://www.sebi.gov.in/sebiweb/home/HomeAction.do",
            )
            self.assertEqual(len(items), 25)
            self.assertTrue(items[0].detail_url.startswith("https://www.sebi.gov.in/"))


if __name__ == "__main__":
    unittest.main()
