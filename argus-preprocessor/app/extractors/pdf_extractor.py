from io import BytesIO
import logging

from pypdf.errors import PdfStreamError
from pypdf import PdfReader

from app.extractors.base import PageText, ExtractionOutput, BaseExtractor
from app.core.logging import setup_logging



logger = logging.getLogger(__name__)

class PDFExtractor(BaseExtractor):

    def extract(self, file_bytes: bytes) -> ExtractionOutput:

        #validate input
        if not file_bytes:
            logger.error("PDF extraction failed: Empty PDF input.")
            raise ValueError("PDF file is empty.")

        logger.info("PDF extraction started.")
        
        # create pdf reader
        file_stream = BytesIO(file_bytes)
        try:
            reader = PdfReader(file_stream)

        except PdfStreamError as error:
            logger.exception("Unable to parse PDF.")
            raise ValueError("Invalid or corrupted PDF file.") from error

        # handle encrypted pdfs
        if reader.is_encrypted:

            logger.warning("PDF is encrypted.")

            decrypt_status = reader.decrypt("")

            if decrypt_status == 0:
                logger.error("Unable to decrypt PDF.")
                raise ValueError("Unable to decrypt PDF.")

            logger.info("PDF decrypted successfully.")

        pages = []
        page_texts = []

        for index, page in enumerate(reader.pages, start=1):

            text = page.extract_text() or ""
            char_count = len(text)

            page_data = PageText(
                page_number=index,
                text=text,
                char_count=char_count,
            )
            
            pages.append(page_data)

            if text.strip():
                page_texts.append(text)


        full_text = "\n\n".join(page_texts)

        #calculate document level information
        page_count = len(pages)
        char_count = len(full_text)

        #check wehther the pdf may be scanned
        is_scanned = (
            page_count > 0
            and char_count / page_count < 30
        )

        if is_scanned:
            logger.warning("PDF maybe scanned. OCR processing might be required.")

        result = ExtractionOutput(
            extractor_name="pypdf",
            page_count=len(pages),
            char_count=len(full_text),
            is_scanned=is_scanned,
            full_text=full_text,
            pages=pages 
        )

        logger.info(
            "PDF extraction completed. Pages: %s, characters: %s",
            page_count,
            char_count
        )

        return result

if __name__ == "__main__":
    
    setup_logging()
    
    with open("sample.pdf", "rb") as pdf_file:
        file_bytes = pdf_file.read()
    
    extractor = PDFExtractor()
    result = extractor.extract(file_bytes)

    print("Extractor:", result.extractor_name)
    print("Page count:", result.page_count)
    print("Character count:", result.char_count)
    print("Is scanned:", result.is_scanned)
    
    # try:
    #     result = extractor.extract(file_bytes)

    # except Exception as error:
    #     print("Exception type:", type(error).__name__)
    #     print("Exception message:", error)
    

    # else:
    #     print(result.extractor_name)

