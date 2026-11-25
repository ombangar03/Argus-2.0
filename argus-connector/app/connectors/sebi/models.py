from datetime import datetime
from typing import Any, Dict, Optional
from pydantic import BaseModel, Field


class RawListingItem(BaseModel):
    """Represents a row parsed from a SEBI listing table (Circulars or Orders)."""
    date_str: str
    title: str
    detail_url: str
    published_at: Optional[datetime] = None


class SEBICircular(BaseModel):
    """Pydantic model for parsed SEBI Circular with metadata."""
    title: str
    pdf_url: str
    detail_url: str
    circular_number: Optional[str] = None
    department: Optional[str] = None
    published_at: Optional[datetime] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)


class SEBIOrder(BaseModel):
    """Pydantic model for parsed SEBI Order with metadata."""
    title: str
    pdf_url: str
    detail_url: str
    order_number: Optional[str] = None
    category_name: Optional[str] = None
    department: Optional[str] = None
    published_at: Optional[datetime] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)
