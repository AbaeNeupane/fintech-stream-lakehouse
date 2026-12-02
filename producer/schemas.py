"""Data contract for payment events (pydantic v2)."""
from datetime import datetime, timezone
from enum import Enum
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


class TransactionStatus(str, Enum):
    APPROVED = "APPROVED"
    DECLINED = "DECLINED"
    PENDING = "PENDING"


class PaymentEvent(BaseModel):
    event_id: UUID = Field(default_factory=uuid4)
    account_id: str = Field(..., pattern=r"^ACC-\d{5}$")
    merchant_category: str
    amount: float = Field(..., gt=0, le=100000.0)
    currency: str = Field(default="USD", min_length=3, max_length=3)
    status: TransactionStatus
    event_timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
