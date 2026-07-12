import asyncio
import logging
import random
from datetime import UTC, datetime
from uuid import UUID

from faststream import FastStream

from app.broker.rabbit import (
    PAYMENTS_DLQ_NAME,
    create_broker,
    declare_payment_topology,
    dlq_queue,
    dlx_exchange,
    payments_exchange,
    payments_queue,
    retry_exchange,
    retry_queue,
)
from app.db.session import SessionLocal
from app.models.payment import Payment, PaymentStatus
from app.services.webhook import send_payment_webhook


logger = logging.getLogger(__name__)
MAX_PROCESSING_ATTEMPTS = 3

broker = create_broker()
app = FastStream(broker)


@app.after_startup
async def setup_rabbit() -> None:
    await declare_payment_topology(broker)


async def process_payment(payment_id: UUID) -> Payment | None:
    async with SessionLocal() as session:
        payment = await session.get(Payment, payment_id, with_for_update=True)
        if payment is None:
            return None
        if payment.status != PaymentStatus.pending:
            return payment

        await asyncio.sleep(random.randint(2, 5))
        payment.status = (
            PaymentStatus.succeeded if random.random() < 0.9 else PaymentStatus.failed
        )
        payment.processed_at = datetime.now(UTC)

        await session.commit()
        await session.refresh(payment)
        return payment


async def republish_for_retry(payload: dict, retry_count: int) -> None:
    await broker.publish(
        {**payload, "retry_count": retry_count + 1},
        queue=retry_queue,
        exchange=retry_exchange,
        persist=True,
    )


async def publish_to_dlq(payload: dict, reason: str) -> None:
    await broker.publish(
        {**payload, "error": reason[:1000]},
        queue=dlq_queue,
        exchange=dlx_exchange,
        persist=True,
    )


@broker.subscriber(payments_queue, payments_exchange)
async def handle_message(payload: dict) -> None:
    retry_count = int(payload.get("retry_count", 0))

    try:
        payment_id = UUID(payload["payment_id"])
        payment = await process_payment(payment_id)
        if payment is None:
            logger.warning(
                "Payment %s was not found, message is acknowledged",
                payment_id,
            )
            return

        if payment.processed_at is not None:
            try:
                await send_payment_webhook(
                    webhook_url=payment.webhook_url,
                    payment_id=payment.id,
                    status=payment.status,
                    processed_at=payment.processed_at,
                )
            except Exception as exc:
                logger.exception("Payment webhook failed after retries")
                await publish_to_dlq(payload, str(exc))
    except Exception as exc:
        logger.exception("Payment message failed")
        if retry_count + 1 >= MAX_PROCESSING_ATTEMPTS:
            await publish_to_dlq(payload, str(exc))
        else:
            await republish_for_retry(payload, retry_count)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    logger.info(
        "FastStream consumer started. Queue=%s DLQ=%s",
        payments_queue.name,
        PAYMENTS_DLQ_NAME,
    )
    asyncio.run(app.run())


if __name__ == "__main__":
    main()
