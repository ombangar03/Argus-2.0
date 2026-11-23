from datetime import datetime
from typing import Optional, Dict, Any
from pydantic import BaseModel, Field


class RawListingItem(BaseModel):
    date_str: str
    title: str
    detail_url: str


class SEBICircular(BaseModel):
    title: str
    pdf_url: str
    published_at: Optional[datetime] = None
    detail_url: str
    department: Optional[str] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)


class SEBIOrder(BaseModel):
    title: str
    pdf_url: str
    published_at: Optional[datetime] = None
    detail_url: str
    category_name: str
    metadata: Dict[str, Any] = Field(default_factory=dict)
