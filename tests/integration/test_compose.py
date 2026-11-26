import asyncio
import json
import os
from uuid import UUID, uuid4

import aio_pika
import asyncpg
import httpx
import pytest
import pytest_asyncio


pytestmark = pytest.mark.skipif(os.getenv("PAYMENTS_COMPOSE_TEST") != "1", reason="Requires local Compose")


@pytest_asyncio.fixture
async def compose_payment(request):
    reject_processing = request.param
    key = uuid4().hex
    constraint = f"test_processing_{key}"
    database = await asyncpg.connect("postgresql://postgres:postgres@localhost:5432/payments")
    try:
        if reject_processing:
            # Reject status changes only for this test payment. Retry writes still succeed.
            await database.execute(
                f"ALTER TABLE payments ADD CONSTRAINT {constraint} "
                f"CHECK (idempotency_key <> '{key}' OR status = 'pending') NOT VALID"
            )
        try:
            yield database, key, constraint, reject_processing
        finally:
            if reject_processing:
                await database.execute(f"ALTER TABLE payments DROP CONSTRAINT {constraint}")
    finally:
        await database.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "compose_payment", [False, True], indirect=True, ids=["blocked-webhook", "three-failures"]
)
async def test_concurrent_payment_requests_publish_one_outbox_event_and_reach_dlq(compose_payment):
    database, key, constraint, reject_processing = compose_payment
    connection = await aio_pika.connect("amqp://guest:guest@localhost:5672/", timeout=5)
    async with connection:
        channel = await connection.channel()
        dlx = await channel.get_exchange("payments.dlx")
        probe = await channel.declare_queue(exclusive=True, auto_delete=True)
        await probe.bind(dlx, routing_key="payments.dlq")

        async with httpx.AsyncClient(
            base_url="http://localhost:8000",
            headers={"X-API-Key": "secret-api-key", "Idempotency-Key": key},
        ) as client:
            body = {
                "amount": "100.00",
                "currency": "RUB",
                "description": "Compose integration test",
                "metadata": {},
                "webhook_url": "http://127.0.0.1/webhook",
            }
            responses = await asyncio.gather(
                *(client.post("/api/v1/payments", json=body) for _ in range(4))
            )
            assert all(response.status_code == 202 for response in responses)
            payment_id = UUID(responses[0].json()["payment_id"])
            assert {response.json()["payment_id"] for response in responses} == {str(payment_id)}

            async with asyncio.timeout(30), probe.iterator() as messages:
                async for message in messages:
                    async with message.process():
                        event = json.loads(message.body)
                        if event.get("payment_id") == str(payment_id):
                            expected_error = constraint if reject_processing else "public IP address"
                            assert expected_error in event["error"]
                            break
                else:
                    pytest.fail("DLQ probe closed before receiving the payment event")

            result = await client.get(f"/api/v1/payments/{payment_id}")
            assert result.status_code == 200
            if reject_processing:
                assert result.json()["status"] == "pending"
                assert result.json()["processed_at"] is None
            else:
                assert result.json()["status"] in {"succeeded", "failed"}
                assert result.json()["processed_at"] is not None

        payments = await database.fetch(
            "SELECT id, processing_failures FROM payments WHERE idempotency_key = $1", key
        )
        assert [tuple(payment) for payment in payments] == [
            (payment_id, 3 if reject_processing else 1)
        ]
        async with asyncio.timeout(5):
            while True:
                statuses = await database.fetch(
                    "SELECT status FROM outbox WHERE aggregate_id = $1", payment_id
                )
                assert len(statuses) == 1
                if statuses[0]["status"] == "published":
                    break
                await asyncio.sleep(0.1)
