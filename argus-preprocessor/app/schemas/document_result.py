
from datetime import datetime, timezone

from pydantic import BaseModel, Field


class DocumentResult(BaseModel):
    document_id: str
    request_id: str
    item_hash: str

    status: str

    extractor_name: str | None = None
    page_count: int = 0
    char_count: int = 0
    is_scanned: bool = False

    full_text: str | None = None
    error_message: str | None = None

    processed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
