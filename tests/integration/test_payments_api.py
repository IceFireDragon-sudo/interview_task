from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest

from app.api import payments as payments_api
from app.db.session import get_session
from app.main import app
from app.models.payment import PaymentCurrency, PaymentStatus


async def fake_session():
    yield SimpleNamespace()


@pytest.fixture(autouse=True)
def override_session_dependency():
    app.dependency_overrides[get_session] = fake_session
    yield
    app.dependency_overrides.clear()


@pytest.mark.asyncio
async def test_create_payment_endpoint_returns_accepted(monkeypatch):
    payment_id = uuid4()
    created_at = datetime.now(UTC)

    async def fake_create_payment(payment_in, session, idempotency_key):
        assert idempotency_key == "payment-key"
        assert payment_in.amount == Decimal("1200.50")
        return SimpleNamespace(
            id=payment_id,
            status=PaymentStatus.pending,
            created_at=created_at,
        )

    monkeypatch.setattr(payments_api, "create_payment", fake_create_payment)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
    ) as client:
        response = await client.post(
            "/api/v1/payments",
            headers={
                "X-API-Key": "secret-api-key",
                "Idempotency-Key": " payment-key ",
            },
            json={
                "amount": "1200.50",
                "currency": "RUB",
                "description": "Test payment",
                "metadata": {"order_id": "order-1"},
                "webhook_url": "https://example.com/webhook",
            },
        )

    assert response.status_code == 202
    assert response.headers["location"] == f"/api/v1/payments/{payment_id}"
    assert response.json() == {
        "payment_id": str(payment_id),
        "status": "pending",
        "created_at": created_at.isoformat().replace("+00:00", "Z"),
    }


@pytest.mark.asyncio
async def test_create_payment_endpoint_rejects_invalid_api_key():
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
    ) as client:
        response = await client.post(
            "/api/v1/payments",
            headers={
                "X-API-Key": "wrong",
                "Idempotency-Key": "payment-key",
            },
            json={
                "amount": "1200.50",
                "currency": "RUB",
                "description": "Test payment",
                "metadata": {},
                "webhook_url": "https://example.com/webhook",
            },
        )

    assert response.status_code == 401
    assert response.json() == {"detail": "Invalid API key"}


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/", "/docs", "/redoc", "/openapi.json"])
async def test_service_routes_require_api_key(path):
    transport = httpx.ASGITransport(app=app)
    headers = {"X-API-Key": "secret-api-key"}
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        assert (await client.get(path)).status_code == 401
        assert (await client.get(path, headers=headers)).status_code == 200


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [{"amount": "10000000000000000.00"}, {"webhook_url": "ftp://example.com"}],
)
async def test_create_payment_endpoint_rejects_unusable_input(overrides, monkeypatch):
    create_payment = AsyncMock(
        return_value=SimpleNamespace(
            id=uuid4(), status=PaymentStatus.pending, created_at=datetime.now(UTC)
        )
    )
    monkeypatch.setattr(payments_api, "create_payment", create_payment)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": "secret-api-key", "Idempotency-Key": "validation"},
            json={
                "amount": "9999999999999999.99",
                "currency": "RUB",
                "webhook_url": "https://example.com",
                **overrides,
            },
        )

    assert response.status_code == 422
    create_payment.assert_not_awaited()


@pytest.mark.asyncio
async def test_create_payment_rejects_idempotency_key_longer_than_database_column(monkeypatch):
    create_payment = AsyncMock(
        return_value=SimpleNamespace(
            id=uuid4(), status=PaymentStatus.pending, created_at=datetime.now(UTC)
        )
    )
    monkeypatch.setattr(payments_api, "create_payment", create_payment)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": "secret-api-key", "Idempotency-Key": "x" * 256},
            json={"amount": "1.00", "currency": "RUB", "webhook_url": "https://example.com"},
        )

    assert response.status_code == 422
    create_payment.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_payment_endpoint_returns_payment(monkeypatch):
    payment_id = uuid4()
    created_at = datetime.now(UTC)

    async def fake_get_payment_by_id(session, requested_id):
        assert requested_id == payment_id
        return SimpleNamespace(
            id=payment_id,
            amount=Decimal("55.10"),
            currency=PaymentCurrency.EUR,
            description="Invoice",
            payment_metadata={"invoice_id": "inv-1"},
            status=PaymentStatus.succeeded,
            idempotency_key="key-1",
            webhook_url="https://example.com/webhook",
            created_at=created_at,
            processed_at=created_at,
        )

    monkeypatch.setattr(payments_api, "get_payment_by_id", fake_get_payment_by_id)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
    ) as client:
        response = await client.get(
            f"/api/v1/payments/{payment_id}",
            headers={"X-API-Key": "secret-api-key"},
        )

    assert response.status_code == 200
    assert response.json()["id"] == str(payment_id)
    assert response.json()["metadata"] == {"invoice_id": "inv-1"}
    assert response.json()["status"] == "succeeded"
