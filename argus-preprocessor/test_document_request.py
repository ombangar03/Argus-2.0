
from app.schemas.document_request import DocumentRequest

sample_data = {
    "document_id": "doc_test123",
    "request_id": "req_6bda711bd356",
    "item_hash": "ea24518056042697ee96444c3ba4727c7b75d7202dc9f6d81358a1866daaf62a",
    "source": "sebi",
    "source_type": "sebi_orders",
    "title": "Appeal No. 7168 of 2026 filed by Ravi",
    "pdf_url": "https://www.sebi.gov.in/sebi_data/attachdocs/nov-2026/1795777814839.pdf",
    "detail_url": "https://www.sebi.gov.in/enforcement/orders/nov-2026/appeal-no-7168-of-2026-filed-by-ravi_105979.html",
    "published_at": "2026-11-27T00:00:00Z",
    "metadata": {
        "date_str": "Nov 27, 2026"
    }
}

document = DocumentRequest(**sample_data)

print(document)
print("\nSchema validation successful!")
print("\nPDF URL:", document.pdf_url)
print("Document ID:", document.document_id)
