from datetime import datetime 

from typing import Any

from pydantic import BaseModel, Field

class DocumentRequest(BaseModel):
    document_id: str
    request_id: str
    item_hash: str

    source: str
    source_type: str

    title: str
    pdf_url: str
    detail_url: str | None = None

    published_at: datetime | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)