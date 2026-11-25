from datetime import datetime, timezone
from typing import Any, Dict, Optional
from pydantic import BaseModel, Field


class RawListingItem(BaseModel):
    """Represents a row parsed from the SEBI listing table before detail resolution."""
    date_str: str
    title: str
    detail_url: str
    published_at: Optional[datetime] = None


class SEBICircular(BaseModel):
    """Domain model for a parsed SEBI circular."""
    request_id: str
    source: str = "sebi"
    source_type: str = "sebi_circulars"

    title: str
    published_at: Optional[datetime] = None
    published_display_date: Optional[str] = None
    detail_url: str
    pdf_url: Optional[str] = None

    circular_number: Optional[str] = None
    department: Optional[str] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)

    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )


class SEBIOrder(BaseModel):
    """Domain model for a parsed SEBI order."""
    request_id: str
    source: str = "sebi"
    source_type: str = "sebi_orders"

    title: str
    published_at: Optional[datetime] = None
    published_display_date: Optional[str] = None
    detail_url: str
    pdf_url: Optional[str] = None

    order_number: Optional[str] = None
    authority: Optional[str] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)

    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
