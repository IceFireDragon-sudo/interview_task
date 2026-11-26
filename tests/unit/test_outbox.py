from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from app.models.outbox import OutboxMessage, OutboxStatus
from app.workers import outbox


@pytest.mark.asyncio
@pytest.mark.parametrize("initial_status", [OutboxStatus.pending, OutboxStatus.failed])
async def test_outbox_recovers_after_multiple_publish_failures(monkeypatch, initial_status):
    payment_id = uuid4()
    message = OutboxMessage(
        id=uuid4(),
        aggregate_id=payment_id,
        payload={"payment_id": str(payment_id)},
        status=initial_status,
        attempts=0,
        created_at=datetime.now(UTC),
    )
    broker_context = MagicMock()
    broker = broker_context.__aenter__.return_value
    broker.publish = AsyncMock(side_effect=[OSError("unavailable")] * 4 + [None])
    monkeypatch.setattr(outbox, "create_broker", lambda: broker_context)
    monkeypatch.setattr(outbox, "declare_payment_topology", AsyncMock())

    session_context = MagicMock()
    session = session_context.__aenter__.return_value
    session.execute = AsyncMock(return_value=MagicMock())
    session.execute.return_value.scalars.return_value = [message]
    monkeypatch.setattr(outbox, "SessionLocal", lambda: session_context)
    statuses = []

    async def stop_after_five_batches(_):
        statuses.append(message.status)
        if len(statuses) == 5:
            raise StopAsyncIteration

    monkeypatch.setattr(outbox.asyncio, "sleep", stop_after_five_batches)
    with pytest.raises(StopAsyncIteration):
        await outbox.publish_pending_outbox()

    assert statuses == [OutboxStatus.pending] * 4 + [OutboxStatus.published]
    query = session.execute.await_args.args[0]
    assert [OutboxStatus.pending, OutboxStatus.failed] in query.compile().params.values()
    assert message.attempts == 4
    assert message.published_at is not None
    assert message.last_error is None
