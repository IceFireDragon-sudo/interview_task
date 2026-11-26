from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from faststream.exceptions import NackMessage
from faststream.rabbit import TestRabbitBroker
from sqlalchemy.exc import DBAPIError

from app.broker import consumer
from app.broker.rabbit import dlq_queue, dlx_exchange, payments_exchange, payments_queue
from app.models.payment import PaymentStatus


class FakeBroker:
    def __init__(self) -> None:
        self.published = []

    async def publish(self, message, **kwargs):
        self.published.append((message, kwargs))


@pytest.fixture
def stored_payment(monkeypatch):
    payment = SimpleNamespace(
        id=uuid4(),
        status=PaymentStatus.pending,
        processed_at=None,
        processing_failures=0,
        processing_error=None,
        webhook_delivered=False,
    )
    stored = vars(payment).copy()
    session = SimpleNamespace(
        get=AsyncMock(return_value=payment),
        get_one=AsyncMock(return_value=payment),
        rollback=AsyncMock(side_effect=lambda: vars(payment).update(stored)),
        commit=AsyncMock(side_effect=lambda: stored.update(vars(payment))),
    )

    @asynccontextmanager
    async def locked_session(payment_id):
        assert payment_id == payment.id
        vars(payment).update(stored)
        yield session

    monkeypatch.setattr(consumer, "locked_payment_session", locked_session)
    return payment, session


@pytest.mark.asyncio
async def test_publish_to_dlq_persists_error_message(monkeypatch):
    broker = FakeBroker()
    monkeypatch.setattr(consumer, "broker", broker)

    await consumer.publish_to_dlq({"payment_id": "p-1"}, "webhook failed")

    assert broker.published == [
        (
            {"payment_id": "p-1", "error": "webhook failed"},
            {"queue": dlq_queue, "exchange": dlx_exchange, "persist": True},
        )
    ]


@pytest.mark.asyncio
async def test_database_unavailable_retries_then_dead_letters(monkeypatch, stored_payment):
    payment, session = stored_payment
    session.get.side_effect = OSError("database unavailable")
    broker = FakeBroker()
    monkeypatch.setattr(consumer, "broker", broker)
    sleep = AsyncMock()
    monkeypatch.setattr(consumer.asyncio, "sleep", sleep)

    payload = {"payment_id": str(payment.id)}
    await consumer.handle_message(payload)
    await consumer.handle_message(broker.published[0][0])
    await consumer.handle_message(broker.published[1][0])

    retry_options = {"queue": payments_queue, "exchange": payments_exchange, "persist": True}
    assert broker.published == [
        ({**payload, "retry_count": 1}, retry_options),
        ({**payload, "retry_count": 2}, retry_options),
        (
            {**payload, "retry_count": 2, "error": "database unavailable"},
            {"queue": dlq_queue, "exchange": dlx_exchange, "persist": True},
        ),
    ]
    assert session.get.await_count == 3
    assert [call.args for call in sleep.await_args_list] == [(2,), (4,)]


@pytest.mark.asyncio
@pytest.mark.parametrize("recorded_failures", [1, 2])
async def test_mixed_failures_share_attempt_budget(monkeypatch, stored_payment, recorded_failures):
    payment, _ = stored_payment
    disconnected = DBAPIError(None, None, OSError("database unavailable"), connection_invalidated=True)
    process = AsyncMock(
        side_effect=[OSError("processing failed")] * recorded_failures
        + [disconnected, OSError("processing failed")]
    )
    monkeypatch.setattr(consumer, "process_payment", process)
    broker = FakeBroker()
    monkeypatch.setattr(consumer, "broker", broker)
    sleep = AsyncMock()
    monkeypatch.setattr(consumer.asyncio, "sleep", sleep)

    await consumer.handle_message({"payment_id": str(payment.id)})
    first_payload, first_options = broker.published[0]
    if recorded_failures == 1:
        assert first_options["queue"] is payments_queue
        assert first_payload["retry_count"] == 2
        await consumer.handle_message(first_payload)
    else:
        assert first_options["queue"] is dlq_queue

    assert process.await_count == 3
    assert [call.args for call in sleep.await_args_list] == [(2,), (4,)]
    assert broker.published[-1][1]["queue"] is dlq_queue


@pytest.mark.asyncio
async def test_dlq_publish_failure_after_disconnect_cannot_start_fourth_attempt(
    monkeypatch, stored_payment
):
    payment, _ = stored_payment
    disconnected = DBAPIError(None, None, OSError("database unavailable"), connection_invalidated=True)
    process = AsyncMock(side_effect=[OSError("processing failed")] * 2 + [disconnected])
    monkeypatch.setattr(consumer, "process_payment", process)
    monkeypatch.setattr(consumer.asyncio, "sleep", AsyncMock())
    publish = AsyncMock(side_effect=[OSError("broker unavailable"), None])
    monkeypatch.setattr(consumer.broker, "publish", publish)
    payload = {"payment_id": str(payment.id)}

    with pytest.raises(NackMessage):
        await consumer.handle_message(payload)
    await consumer.handle_message(payload)

    assert process.await_count == 3
    assert publish.await_count == 2
    assert all(call.kwargs["queue"] is dlq_queue for call in publish.await_args_list)


@pytest.mark.asyncio
async def test_retry_publish_failure_requeues_original(monkeypatch, stored_payment):
    payment, session = stored_payment
    session.get.side_effect = OSError("database unavailable")
    publish = AsyncMock(side_effect=OSError("broker unavailable"))
    monkeypatch.setattr(consumer.broker, "publish", publish)
    monkeypatch.setattr(consumer.asyncio, "sleep", AsyncMock())

    with pytest.raises(NackMessage) as exc:
        await consumer.handle_message({"payment_id": str(payment.id)})

    assert exc.value.extra_options == {"requeue": True}
    publish.assert_awaited_once_with(
        {"payment_id": str(payment.id), "retry_count": 1},
        queue=payments_queue,
        exchange=payments_exchange,
        persist=True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [b'{"payment_id":', b'[]'])
async def test_malformed_message_is_published_to_dlq(monkeypatch, body):
    publish_to_dlq = AsyncMock()
    monkeypatch.setattr(consumer, "publish_to_dlq", publish_to_dlq)

    async with TestRabbitBroker(consumer.broker) as broker:
        await broker.publish(body, queue=payments_queue, exchange=payments_exchange)

    publish_to_dlq.assert_awaited_once()


@pytest.mark.asyncio
async def test_webhook_state_write_failure_retries_then_moves_to_dlq(monkeypatch, stored_payment):
    payment, _ = stored_payment
    async with consumer.locked_payment_session(payment.id) as session:
        payment.status = PaymentStatus.succeeded
        payment.processed_at = datetime.now(UTC)
        await session.commit()
    send_webhook = AsyncMock(side_effect=OSError("webhook state write failed"))
    monkeypatch.setattr(consumer, "send_payment_webhook", send_webhook)
    sleep = AsyncMock()
    monkeypatch.setattr(consumer.asyncio, "sleep", sleep)
    broker = FakeBroker()
    monkeypatch.setattr(consumer, "broker", broker)

    payload = {"payment_id": str(payment.id), "retry_count": 0}
    await consumer.handle_message(payload)
    [(failed_payload, publish_options)] = broker.published
    assert failed_payload == {**payload, "error": "webhook state write failed"}
    assert publish_options["queue"] is dlq_queue
    assert send_webhook.await_count == 3
    assert [call.args for call in sleep.await_args_list] == [(2,), (4,)]
    assert payment.processing_failures == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy_retry_count", [0, 2])
async def test_dlq_publish_failure_does_not_retry_processing(
    monkeypatch, stored_payment, legacy_retry_count
):
    payment, _ = stored_payment
    process = AsyncMock(side_effect=OSError("processing failed"))
    monkeypatch.setattr(consumer, "process_payment", process)
    monkeypatch.setattr(consumer.asyncio, "sleep", AsyncMock())
    publish = AsyncMock(side_effect=[OSError("broker unavailable"), None])
    monkeypatch.setattr(consumer.broker, "publish", publish)
    payload = {"payment_id": str(payment.id), "retry_count": legacy_retry_count}

    with pytest.raises(NackMessage):
        await consumer.handle_message(payload)
    await consumer.handle_message(payload)

    assert process.await_count == 3 - legacy_retry_count
    assert publish.await_count == 2
    assert payment.processing_failures == 3
    assert all(call.kwargs["queue"] is dlq_queue for call in publish.await_args_list)


@pytest.mark.asyncio
async def test_successful_redelivery_skips_payment_and_webhook(monkeypatch, stored_payment):
    payment, _ = stored_payment
    sleep = AsyncMock()
    monkeypatch.setattr(consumer.asyncio, "sleep", sleep)
    monkeypatch.setattr(consumer.random, "randint", lambda *_: 3)
    monkeypatch.setattr(consumer.random, "random", lambda: 0.5)

    async def send_webhook(session, payment):
        assert payment.processed_at is not None
        payment.webhook_delivered = True
        await session.commit()

    webhook = AsyncMock(side_effect=send_webhook)
    monkeypatch.setattr(consumer, "send_payment_webhook", webhook)
    payload = {"payment_id": str(payment.id)}
    await consumer.handle_message(payload)
    await consumer.handle_message(payload)

    assert payment.status == PaymentStatus.succeeded
    sleep.assert_awaited_once_with(3)
    webhook.assert_awaited_once()
