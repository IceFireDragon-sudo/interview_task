import asyncio
import socket
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio
from app.models.payment import Payment, PaymentStatus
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

    def __init__(self, timeout: int, *, trust_env: bool = True) -> None:
        self.timeout = timeout
        self.trust_env = trust_env

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return None

    async def post(self, url, json, **kwargs):
        FakeAsyncClient.calls += 1
        if FakeAsyncClient.calls < 3:
            return FakeResponse(500)
        return FakeResponse(200)


@pytest_asyncio.fixture
async def webhook_payment(monkeypatch):
    payment = Payment(
        id=uuid4(),
        webhook_url="https://example.com/webhook",
        status=PaymentStatus.succeeded,
        processed_at=datetime.now(UTC),
    )
    monkeypatch.setattr(
        asyncio.get_running_loop(), "getaddrinfo",
        AsyncMock(return_value=[(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("1.1.1.1", 443))]),
    )
    payment.webhook_attempts = 0
    payment.webhook_delivered = False
    session = MagicMock(commit=AsyncMock())
    return payment, session


@pytest.mark.asyncio
async def test_exhausted_webhook_is_not_sent_again(monkeypatch, webhook_payment):
    payment, session = webhook_payment
    monkeypatch.setattr(webhook.asyncio, "sleep", AsyncMock())
    http = AsyncMock(return_value=FakeResponse(500))
    client = FakeAsyncClient(5)
    client.post = http
    monkeypatch.setattr(webhook.httpx, "AsyncClient", lambda **_: client)
    for _ in range(2):
        with pytest.raises(webhook.WebhookDeliveryError, match="attempts exhausted"):
            await webhook.send_payment_webhook(session, payment)

    assert http.await_count == 3
    assert payment.webhook_attempts == 3
    assert session.commit.await_count == 3


@pytest.mark.asyncio
async def test_send_payment_webhook_retries_until_success(monkeypatch, webhook_payment):
    payment, session = webhook_payment
    sleeps = []
    FakeAsyncClient.calls = 0
    monkeypatch.setattr(webhook.httpx, "AsyncClient", FakeAsyncClient)

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(webhook.asyncio, "sleep", fake_sleep)

    await webhook.send_payment_webhook(session, payment)
    await webhook.send_payment_webhook(session, payment)

    assert FakeAsyncClient.calls == 3
    assert sleeps == [1, 2]
    assert payment.webhook_delivered is True


@pytest.mark.asyncio
async def test_interrupted_final_webhook_attempt_is_retried(monkeypatch, webhook_payment):
    payment, session = webhook_payment
    payment.webhook_attempts = 2
    monkeypatch.setattr(webhook.asyncio, "sleep", AsyncMock())
    client = FakeAsyncClient(5)
    client.post = AsyncMock(side_effect=[asyncio.CancelledError(), FakeResponse(200)])
    monkeypatch.setattr(webhook.httpx, "AsyncClient", lambda **_: client)

    with pytest.raises(asyncio.CancelledError):
        await webhook.send_payment_webhook(session, payment)
    assert payment.webhook_attempts == 2
    session.commit.assert_not_awaited()

    await webhook.send_payment_webhook(session, payment)
    assert payment.webhook_delivered
    assert payment.webhook_attempts == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("address", ["127.0.0.1", "10.0.0.1", "::1", "::ffff:192.168.0.1", "224.0.0.1"])
async def test_webhook_rejects_nonpublic_dns_answers(monkeypatch, webhook_payment, address):
    payment, session = webhook_payment
    family = socket.AF_INET6 if ":" in address else socket.AF_INET
    sockaddr = (address, 443, 0, 0) if family == socket.AF_INET6 else (address, 443)
    asyncio.get_running_loop().getaddrinfo.return_value = [
        (family, socket.SOCK_STREAM, 6, "", sockaddr),
    ]
    client = FakeAsyncClient(5)
    client.post = AsyncMock(return_value=FakeResponse(200))
    monkeypatch.setattr(webhook.httpx, "AsyncClient", lambda **_: client)

    with pytest.raises(webhook.WebhookDeliveryError, match="public"):
        await webhook.send_payment_webhook(session, payment)

    client.post.assert_not_awaited()
    assert not payment.webhook_delivered


@pytest.mark.asyncio
async def test_webhook_connects_to_validated_ip_with_original_host_and_tls(monkeypatch, webhook_payment):
    payment, session = webhook_payment
    payment.webhook_url = "https://example.com:8443/callback?event=payment"
    client = FakeAsyncClient(5)
    client.post = AsyncMock(return_value=FakeResponse(200))
    client_factory = MagicMock(return_value=client)
    monkeypatch.setattr(webhook.httpx, "AsyncClient", client_factory)

    await webhook.send_payment_webhook(session, payment)

    _, kwargs = client.post.await_args
    url = client.post.await_args.args[0]
    assert str(url) == "https://1.1.1.1:8443/callback?event=payment"
    assert kwargs["headers"] == {"Host": "example.com:8443"}
    assert kwargs["extensions"] == {"sni_hostname": "example.com"}
    assert client_factory.call_args.kwargs["trust_env"] is False
