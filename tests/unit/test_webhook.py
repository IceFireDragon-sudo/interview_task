from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest

from app.models.payment import PaymentStatus
from app.services import webhook


class FakeResponse:
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise httpx.HTTPStatusError(
                "bad response",
                request=httpx.Request("POST", "https://example.com/webhook"),
                response=httpx.Response(self.status_code),
            )


class FakeAsyncClient:
    calls = 0

    def __init__(self, timeout: int) -> None:
        self.timeout = timeout

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return None

    async def post(self, url, json):
        FakeAsyncClient.calls += 1
        if FakeAsyncClient.calls < 3:
            return FakeResponse(500)
        return FakeResponse(200)


@pytest.mark.asyncio
async def test_send_payment_webhook_retries_until_success(monkeypatch):
    sleeps = []
    FakeAsyncClient.calls = 0
    monkeypatch.setattr(webhook.httpx, "AsyncClient", FakeAsyncClient)

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(webhook.asyncio, "sleep", fake_sleep)

    await webhook.send_payment_webhook(
        webhook_url="https://example.com/webhook",
        payment_id=uuid4(),
        status=PaymentStatus.succeeded,
        processed_at=datetime.now(UTC),
    )

    assert FakeAsyncClient.calls == 3
    assert sleeps == [1, 2]
