from abc import ABC, abstractmethod

from pydantic import BaseModel

class PageText(BaseModel):
    """Represents the extracted text from a single page"""

    page_number: int
    text: str
    char_count: int


class ExtractionOutput(BaseModel):
    """Represents the complete result of document extraction"""

    extractor_name: str
    page_count: int
    char_count: int
    is_scanned: bool
    full_text: str
    pages: list[PageText]  #nested models.

class BaseExtractor(ABC):

    @abstractmethod
    def extract(self, file_bytes: bytes) -> ExtractionOutput:

        raise NotImplementedError