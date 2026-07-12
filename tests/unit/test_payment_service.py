from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy.exc import IntegrityError

from app.models.outbox import OutboxMessage
from app.models.payment import Payment, PaymentCurrency, PaymentStatus
from app.schemas.payment import PaymentCreate
from app.services import payments as payment_service


class FakeSession:
    def __init__(self, flush_error: Exception | None = None) -> None:
        self.objects = []
        self.committed = False
        self.rolled_back = False
        self.refreshed = []
        self.flush_error = flush_error

    def add(self, obj) -> None:
        self.objects.append(obj)

    async def flush(self) -> None:
        if self.flush_error is not None:
            raise self.flush_error
        for obj in self.objects:
            if getattr(obj, "id", None) is None:
                obj.id = uuid4()
            if isinstance(obj, Payment) and obj.status is None:
                obj.status = PaymentStatus.pending

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True

    async def refresh(self, obj) -> None:
        self.refreshed.append(obj)


def payment_payload() -> PaymentCreate:
    return PaymentCreate(
        amount=Decimal("100.50"),
        currency=PaymentCurrency.RUB,
        description="Test payment",
        metadata={"order_id": "order-1"},
        webhook_url="https://example.com/webhook",
    )


@pytest.mark.asyncio
async def test_create_payment_creates_payment_and_outbox(monkeypatch):
    async def no_existing(session, idempotency_key):
        return None

    monkeypatch.setattr(
        payment_service,
        "get_payment_by_idempotency_key",
        no_existing,
    )
    session = FakeSession()

    payment = await payment_service.create_payment(
        payment_payload(),
        session,
        "key-1",
    )

    assert payment.status == PaymentStatus.pending
    assert session.committed is True
    assert session.refreshed == [payment]
    assert any(isinstance(obj, Payment) for obj in session.objects)
    outbox = next(obj for obj in session.objects if isinstance(obj, OutboxMessage))
    assert outbox.event_type == "payment.created"
    assert outbox.aggregate_id == payment.id
    assert outbox.payload == {"payment_id": str(payment.id)}


@pytest.mark.asyncio
async def test_create_payment_returns_existing_payment(monkeypatch):
    existing = Payment(
        id=uuid4(),
        amount=Decimal("10.00"),
        currency=PaymentCurrency.USD,
        description=None,
        payment_metadata={},
        idempotency_key="same-key",
        webhook_url="https://example.com/webhook",
    )

    async def get_existing(session, idempotency_key):
        return existing

    monkeypatch.setattr(
        payment_service,
        "get_payment_by_idempotency_key",
        get_existing,
    )
    session = FakeSession()

    payment = await payment_service.create_payment(
        payment_payload(),
        session,
        "same-key",
    )

    assert payment is existing
    assert session.objects == []
    assert session.committed is False


@pytest.mark.asyncio
async def test_create_payment_handles_integrity_error_from_flush(monkeypatch):
    existing = SimpleNamespace(id=uuid4())
    calls = 0

    async def get_existing(session, idempotency_key):
        nonlocal calls
        calls += 1
        return None if calls == 1 else existing

    monkeypatch.setattr(
        payment_service,
        "get_payment_by_idempotency_key",
        get_existing,
    )
    session = FakeSession(
        flush_error=IntegrityError("insert payments", {}, Exception("duplicate")),
    )

    payment = await payment_service.create_payment(
        payment_payload(),
        session,
        "same-key",
    )

    assert payment is existing
    assert session.rolled_back is True
    assert session.committed is False
