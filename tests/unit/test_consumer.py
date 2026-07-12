import pytest

from app.broker import consumer
from app.broker.rabbit import dlq_queue, dlx_exchange, retry_exchange, retry_queue


class FakeBroker:
    def __init__(self) -> None:
        self.published = []

    async def publish(self, message, **kwargs):
        self.published.append((message, kwargs))


@pytest.mark.asyncio
async def test_republish_for_retry_increments_retry_count_and_persists(monkeypatch):
    broker = FakeBroker()
    monkeypatch.setattr(consumer, "broker", broker)

    await consumer.republish_for_retry({"payment_id": "p-1", "retry_count": 1}, 1)

    assert broker.published == [
        (
            {"payment_id": "p-1", "retry_count": 2},
            {"queue": retry_queue, "exchange": retry_exchange, "persist": True},
        )
    ]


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
