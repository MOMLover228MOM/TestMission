from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl

from app.core.constants import Currency, PaymentStatus


class PaymentCreateRequest(BaseModel):
    """Body for POST /api/v1/payments."""

    amount: Decimal = Field(..., gt=0, description="Payment amount, must be positive")
    currency: Currency
    description: str | None = Field(default=None, max_length=1024)
    metadata: dict = Field(default_factory=dict)
    webhook_url: HttpUrl | None = Field(
        default=None, description="URL notified with the processing result"
    )


class PaymentCreateResponse(BaseModel):
    """202 Accepted response for payment creation."""

    payment_id: UUID
    status: PaymentStatus
    created_at: datetime


class PaymentResponse(BaseModel):
    """Detailed payment representation for GET /api/v1/payments/{id}."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    amount: Decimal
    currency: str
    description: str | None
    metadata: dict = Field(validation_alias="payment_metadata")
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str | None
    created_at: datetime
    processed_at: datetime | None
