
import asyncio

from app.services.download_service import download_pdf
from app.extractors.pdf_extractor import PDFExtractor


async def main():

    pdf_url = "http://127.0.0.1:8000/sample.pdf"

    # Step 1: Download PDF
    file_bytes = await download_pdf(pdf_url)

    print("PDF downloaded successfully.")
    print("Downloaded size:", len(file_bytes))

    # Step 2: Extract PDF text
    extractor = PDFExtractor()
    result = extractor.extract(file_bytes)

    print("\n---------- EXTRACTION RESULT ----------")
    print("Extractor:", result.extractor_name)
    print("Page count:", result.page_count)
    print("Character count:", result.char_count)
    print("Is scanned:", result.is_scanned)
    print("First 300 characters:")
    print(result.full_text[:300])


if __name__ == "__main__":
    asyncio.run(main())
