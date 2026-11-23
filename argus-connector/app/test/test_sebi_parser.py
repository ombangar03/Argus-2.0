import unittest
from datetime import datetime
from app.connectors.sebi.parser import (
    parse_listing_page,
    extract_pdf_url_and_metadata,
    is_valid_pdf_url,
    parse_sebi_date,
)

SAMPLE_LISTING_HTML = """
<html>
<body>
    <table id="sample_1" class="table">
        <thead>
            <tr><th>Date</th><th>Title</th></tr>
        </thead>
        <tbody>
            <tr>
                <td>Nov 17, 2026</td>
                <td><a href="/legal/circulars/nov-2026/sample-circular_123.html">Sample Circular Title</a></td>
            </tr>
            <tr>
                <td>Nov 19, 2026</td>
                <td><a href="https://www.sebi.gov.in/enforcement/orders/nov-2026/sample-order_456.html">Sample Order Title</a></td>
            </tr>
        </tbody>
    </table>
</body>
</html>
"""

SAMPLE_DETAIL_IFRAME_FILE_PARAM = """
<html>
<body>
    <div class="content">
        <iframe src="https://www.sebi.gov.in/web/?file=https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/ORDER_12345.pdf"></iframe>
    </div>
</body>
</html>
"""

SAMPLE_DETAIL_RELATIVE_FILE_PARAM = """
<html>
<body>
    <iframe src="/web/?file=/sebi_data/attachdocs/nov-2026/CIRCULAR_6789.pdf"></iframe>
</body>
</html>
"""

SAMPLE_DETAIL_DIRECT_IFRAME = """
<html>
<body>
    <iframe src="https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/DIRECT_FILE.pdf"></iframe>
</body>
</html>
"""

SAMPLE_DETAIL_ANCHOR_FALLBACK = """
<html>
<body>
    <p>Please download the order:</p>
    <a href="/sebi_data/attachdocs/nov-2026/FALLBACK.pdf">Download Order PDF</a>
</body>
</html>
"""

SAMPLE_DETAIL_IFRAME_HTML_REJECTED = """
<html>
<body>
    <iframe src="https://www.sebi.gov.in/other/page.html"></iframe>
</body>
</html>
"""


class TestSEBIParser(unittest.TestCase):

    def test_parse_listing_page(self):
        items = parse_listing_page(SAMPLE_LISTING_HTML)
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0].date_str, "Nov 17, 2026")
        self.assertEqual(items[0].title, "Sample Circular Title")
        self.assertEqual(items[0].detail_url, "https://www.sebi.gov.in/legal/circulars/nov-2026/sample-circular_123.html")
        self.assertEqual(items[1].title, "Sample Order Title")
        self.assertEqual(items[1].detail_url, "https://www.sebi.gov.in/enforcement/orders/nov-2026/sample-order_456.html")

    def test_empty_html_raises_value_error(self):
        with self.assertRaises(ValueError):
            parse_listing_page("")

    def test_missing_table_raises_value_error(self):
        with self.assertRaises(ValueError):
            parse_listing_page("<html><body><div>No tables here</div></body></html>")

    def test_extract_pdf_url_from_iframe_file_parameter(self):
        pdf_url, meta = extract_pdf_url_and_metadata(SAMPLE_DETAIL_IFRAME_FILE_PARAM, "https://www.sebi.gov.in/detail")
        self.assertEqual(pdf_url, "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/ORDER_12345.pdf")
        self.assertEqual(meta["detail_url"], "https://www.sebi.gov.in/detail")

    def test_extract_pdf_url_relative_file_parameter(self):
        pdf_url, _ = extract_pdf_url_and_metadata(SAMPLE_DETAIL_RELATIVE_FILE_PARAM, "https://www.sebi.gov.in/detail")
        self.assertEqual(pdf_url, "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/CIRCULAR_6789.pdf")

    def test_extract_pdf_url_direct_iframe_src(self):
        pdf_url, _ = extract_pdf_url_and_metadata(SAMPLE_DETAIL_DIRECT_IFRAME, "https://www.sebi.gov.in/detail")
        self.assertEqual(pdf_url, "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/DIRECT_FILE.pdf")

    def test_extract_pdf_url_anchor_fallback(self):
        pdf_url, _ = extract_pdf_url_and_metadata(SAMPLE_DETAIL_ANCHOR_FALLBACK, "https://www.sebi.gov.in/detail")
        self.assertEqual(pdf_url, "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/FALLBACK.pdf")

    def test_iframe_pointing_to_html_rejected(self):
        pdf_url, _ = extract_pdf_url_and_metadata(SAMPLE_DETAIL_IFRAME_HTML_REJECTED, "https://www.sebi.gov.in/detail")
        self.assertIsNone(pdf_url)

    def test_missing_iframe_returns_none(self):
        pdf_url, _ = extract_pdf_url_and_metadata("<html><body>No links</body></html>", "https://www.sebi.gov.in/detail")
        self.assertIsNone(pdf_url)

    def test_is_valid_pdf_url(self):
        self.assertTrue(is_valid_pdf_url("https://www.sebi.gov.in/file.pdf"))
        self.assertTrue(is_valid_pdf_url("http://example.com/docs/file.pdf?download=true"))
        self.assertFalse(is_valid_pdf_url("https://www.sebi.gov.in/file.html"))
        self.assertFalse(is_valid_pdf_url(""))
        self.assertFalse(is_valid_pdf_url("not_a_url"))

    def test_parse_sebi_date(self):
        d1 = parse_sebi_date("Nov 17, 2026")
        self.assertEqual(d1, datetime(2026, 11, 17))
        d2 = parse_sebi_date("19-11-2026")
        self.assertEqual(d2, datetime(2026, 11, 19))
        self.assertIsNone(parse_sebi_date("invalid_date"))


if __name__ == "__main__":
    unittest.main()
