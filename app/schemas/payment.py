from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl

from app.core.constants import Currency, PaymentStatus


class PaymentCreateRequest(BaseModel):
    # max_digits/decimal_places должны совпадать с колонкой Numeric(20, 2),
    # иначе лишняя точность молча округлится в БД — для денег недопустимо.
    amount: Decimal = Field(..., gt=0, max_digits=20, decimal_places=2)
    currency: Currency
    description: str | None = Field(default=None, max_length=1024)
    metadata: dict = Field(default_factory=dict)
    webhook_url: HttpUrl | None = None


class PaymentCreateResponse(BaseModel):
    payment_id: UUID
    status: PaymentStatus
    created_at: datetime


class PaymentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    amount: Decimal
    currency: str
    description: str | None
    # В модели поле называется payment_metadata (metadata занято SQLAlchemy),
    # наружу отдаём как metadata.
    metadata: dict = Field(validation_alias="payment_metadata")
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str | None
    created_at: datetime
    processed_at: datetime | None
