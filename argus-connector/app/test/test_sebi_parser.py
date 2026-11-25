import os
import unittest
from datetime import datetime, timezone
from app.connectors.sebi.parser import (
    parse_listing_page,
    extract_pdf_url_and_metadata,
    is_valid_pdf_url,
    parse_sebi_date,
)

SAMPLE_CIRCULARS_HTML = """
<html><body>
<table id="sample_1" class="table">
    <tbody>
        <tr>
            <td>Nov 17, 2026</td>
            <td><a href="/legal/circulars/nov-2026/review-of-margin-framework_105799.html">Review of Margin Framework</a></td>
        </tr>
        <tr>
            <td>Nov 11, 2026</td>
            <td><a href="/legal/circulars/nov-2026/fatca-reporting_105705.html">Reporting requirement under FATCA</a></td>
        </tr>
    </tbody>
</table>
</body></html>
"""

SAMPLE_ORDERS_HTML = """
<html><body>
<table id="sample_1" class="table">
    <tbody>
        <tr>
            <td>Nov 19, 2026</td>
            <td><a href="/enforcement/orders/nov-2026/order-105879.html">Adjudication Order in matter of XYZ</a></td>
        </tr>
    </tbody>
</table>
</body></html>
"""

SAMPLE_DETAIL_IFRAME_FILE_PARAM = """
<html><body>
<div class="content">
    <iframe src="https://www.sebi.gov.in/web/?file=https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/1794917100786.PDF"></iframe>
    <p>Circular No: SEBI/HO/MRD/MRD-POD1/I/25885/2026</p>
</div>
</body></html>
"""

SAMPLE_DETAIL_RELATIVE_IFRAME_HTML = """
<html><body>
<iframe src="/web/?file=/sebi_data/attachdocs/nov-2026/ORDER_123.pdf"></iframe>
<p>Order No. WTM/AB/123/2026</p>
</body></html>
"""

SAMPLE_DETAIL_DIRECT_PDF_IFRAME_HTML = """
<html><body>
<iframe src="https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/direct_doc.pdf"></iframe>
</body></html>
"""

SAMPLE_DETAIL_ANCHOR_FALLBACK_HTML = """
<html><body>
<a href="/sebi_data/attachdocs/nov-2026/fallback.pdf">Download File</a>
</body></html>
"""


class TestSEBIParser(unittest.TestCase):

    def test_parse_circulars_listing(self):
        items = parse_listing_page(SAMPLE_CIRCULARS_HTML, "https://www.sebi.gov.in")
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0].date_str, "Nov 17, 2026")
        self.assertEqual(items[0].title, "Review of Margin Framework")
        self.assertEqual(
            items[0].detail_url,
            "https://www.sebi.gov.in/legal/circulars/nov-2026/review-of-margin-framework_105799.html",
        )
        self.assertIsNotNone(items[0].published_at)

    def test_parse_orders_listing(self):
        items = parse_listing_page(SAMPLE_ORDERS_HTML, "https://www.sebi.gov.in")
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].date_str, "Nov 19, 2026")
        self.assertEqual(
            items[0].detail_url,
            "https://www.sebi.gov.in/enforcement/orders/nov-2026/order-105879.html",
        )

    def test_extract_pdf_url_from_iframe_file_parameter(self):
        extracted = extract_pdf_url_and_metadata(
            SAMPLE_DETAIL_IFRAME_FILE_PARAM,
            "https://www.sebi.gov.in/legal/circulars/page.html",
        )
        self.assertEqual(
            extracted["pdf_url"],
            "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/1794917100786.PDF",
        )
        self.assertEqual(
            extracted["circular_number"],
            "SEBI/HO/MRD/MRD-POD1/I/25885/2026",
        )

    def test_extract_pdf_url_relative_file_parameter(self):
        extracted = extract_pdf_url_and_metadata(
            SAMPLE_DETAIL_RELATIVE_IFRAME_HTML,
            "https://www.sebi.gov.in/enforcement/orders/page.html",
        )
        self.assertTrue(extracted["pdf_url"].endswith("ORDER_123.pdf"))
        self.assertTrue(extracted["pdf_url"].startswith("https://www.sebi.gov.in/"))
        self.assertEqual(extracted["order_number"], "WTM/AB/123/2026")

    def test_extract_pdf_url_direct_iframe_src(self):
        extracted = extract_pdf_url_and_metadata(
            SAMPLE_DETAIL_DIRECT_PDF_IFRAME_HTML,
            "https://www.sebi.gov.in/page.html",
        )
        self.assertEqual(
            extracted["pdf_url"],
            "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/direct_doc.pdf",
        )

    def test_extract_pdf_url_anchor_fallback(self):
        extracted = extract_pdf_url_and_metadata(
            SAMPLE_DETAIL_ANCHOR_FALLBACK_HTML,
            "https://www.sebi.gov.in/page.html",
        )
        self.assertEqual(
            extracted["pdf_url"],
            "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/fallback.pdf",
        )

    def test_missing_iframe_returns_none(self):
        extracted = extract_pdf_url_and_metadata(
            "<html><body>No pdfs</body></html>",
            "https://www.sebi.gov.in/page.html",
        )
        self.assertIsNone(extracted["pdf_url"])

    def test_iframe_pointing_to_html_rejected(self):
        extracted = extract_pdf_url_and_metadata(
            '<html><body><iframe src="https://www.sebi.gov.in/page.html"></iframe></body></html>',
            "https://www.sebi.gov.in/page.html",
        )
        self.assertIsNone(extracted["pdf_url"])

    def test_missing_table_raises_value_error(self):
        with self.assertRaises(ValueError):
            parse_listing_page("<html><body>No tables</body></html>")

    def test_empty_html_raises_value_error(self):
        with self.assertRaises(ValueError):
            parse_listing_page("")

    def test_is_valid_pdf_url(self):
        self.assertTrue(is_valid_pdf_url("https://www.sebi.gov.in/file.pdf"))
        self.assertTrue(is_valid_pdf_url("https://www.sebi.gov.in/file.PDF"))
        self.assertTrue(is_valid_pdf_url("http://example.com/docs/file.pdf?download=true"))
        self.assertFalse(is_valid_pdf_url("https://www.sebi.gov.in/file.html"))
        self.assertFalse(is_valid_pdf_url(""))
        self.assertFalse(is_valid_pdf_url(None))

    def test_parse_sebi_date(self):
        d1 = parse_sebi_date("Nov 17, 2026")
        self.assertEqual(d1, datetime(2026, 11, 17, tzinfo=timezone.utc))
        d2 = parse_sebi_date("19-11-2026")
        self.assertEqual(d2, datetime(2026, 11, 19, tzinfo=timezone.utc))
        self.assertIsNone(parse_sebi_date("invalid_date"))

    def test_parse_against_saved_artifact_samples(self):
        artifact_dir = r"C:\Users\OmBangar\.gemini\antigravity\brain\578a0a2f-9e3e-4731-8e54-cc707d89b807"
        circ_path = os.path.join(artifact_dir, "sebi_circulars_sample.html")
        if os.path.exists(circ_path):
            with open(circ_path, "r", encoding="utf-8") as f:
                items = parse_listing_page(f.read())
            self.assertEqual(len(items), 25)


if __name__ == "__main__":
    unittest.main()
