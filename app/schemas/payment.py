from datetime import datetime
from decimal import Decimal
from uuid import UUID
from pydantic import AnyHttpUrl, BaseModel, ConfigDict, Field

from app.models.payment import PaymentCurrency, PaymentStatus


class PaymentAccepted(BaseModel):
    payment_id: UUID
    status: PaymentStatus
    created_at: datetime


class PaymentCreate(BaseModel):
    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=2)
    currency: PaymentCurrency
    description: str | None = Field(default=None, max_length=1000)
    metadata: dict = Field(default_factory=dict)
    webhook_url: AnyHttpUrl


class PaymentRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    amount: Decimal
    currency: PaymentCurrency
    description: str | None
    metadata: dict = Field(
        validation_alias="payment_metadata",
        serialization_alias="metadata",
    )
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None
